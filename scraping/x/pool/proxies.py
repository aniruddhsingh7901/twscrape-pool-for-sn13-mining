"""Residential proxy pool with health probing and sticky per-account binding.

Design goals:
  - Accounts must use the SAME proxy across their lifetime (X flags IP drift as
    a bot signal) — so we maintain a sticky {account_username -> proxy_idx} map.
  - Proxies die (auth error, blocked by X, provider rotation). A background
    task probes all proxies every N seconds; unhealthy ones get their accounts
    reassigned to the next healthy unused proxy.
  - Webshare residential line format: `host:port:user:pass`
    (sticky sessions: user has session tag built in, e.g. `user-session-abc`)
  - Zero allocations in hot path: `get(username)` is O(1) dict lookup.

Not goals:
  - Load balancing (sticky-by-design precludes it).
  - Per-proxy request counting (we don't need it; account-level metrics suffice).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path

import httpx

from .config import settings
from .metrics import M, log


@dataclass
class ProxyInfo:
    host: str
    port: int
    user: str
    password: str
    healthy: bool = True
    last_probe_ok: bool = True
    fail_streak: int = 0

    @property
    def url(self) -> str:
        """httpx-compatible proxy URL."""
        return f"http://{self.user}:{self.password}@{self.host}:{self.port}"

    @property
    def identity(self) -> str:
        """Stable key for logs; hides password."""
        return f"{self.host}:{self.port}:{self.user}"


def _parse_line(line: str) -> ProxyInfo | None:
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    parts = line.split(":")
    if len(parts) != 4:
        log.warning(f"skipping malformed proxy line (want host:port:user:pass): {line!r}")
        return None
    host, port_str, user, password = parts
    try:
        port = int(port_str)
    except ValueError:
        log.warning(f"skipping proxy line with non-integer port: {line!r}")
        return None
    return ProxyInfo(host=host, port=port, user=user, password=password)


def load_proxies_from_file(path: Path) -> list[ProxyInfo]:
    if not path.exists():
        log.warning(f"proxies file not found: {path} — pool will be empty")
        return []
    proxies: list[ProxyInfo] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        p = _parse_line(raw)
        if p is not None:
            proxies.append(p)
    log.info(f"loaded {len(proxies)} proxies from {path}")
    return proxies


class ProxyPool:
    """Sticky-binding proxy pool with background health probing."""

    def __init__(self, proxies: list[ProxyInfo] | None = None) -> None:
        self._proxies: list[ProxyInfo] = proxies if proxies is not None else []
        self._binding: dict[str, int] = {}          # account_username -> proxy index
        self._lock = asyncio.Lock()
        self._probe_task: asyncio.Task | None = None
        self._shutdown = asyncio.Event()
        self._refresh_gauges()

    @classmethod
    def from_file(cls, path: Path | None = None) -> "ProxyPool":
        path = path or settings.proxies_file_abs
        return cls(load_proxies_from_file(path))

    # ---- hot path -----------------------------------------------------------

    def size(self) -> int:
        return len(self._proxies)

    def healthy_count(self) -> int:
        return sum(1 for p in self._proxies if p.healthy)

    async def get(self, account_username: str) -> str | None:
        """Return an httpx proxy URL bound to this account, or None if no healthy
        proxy is available. Sticky: subsequent calls for the same account get the
        same proxy unless it went unhealthy."""
        async with self._lock:
            idx = self._binding.get(account_username)
            if idx is not None and self._proxies[idx].healthy:
                return self._proxies[idx].url

            new_idx = self._pick_unused_healthy_locked()
            if new_idx is None:
                log.warning(f"no healthy proxy available for account={account_username}")
                return None
            self._binding[account_username] = new_idx
            log.info(
                f"bound account={account_username} to proxy={self._proxies[new_idx].identity}"
            )
            return self._proxies[new_idx].url

    def _pick_unused_healthy_locked(self) -> int | None:
        """Prefer a healthy proxy not yet bound to any account. Fall back to
        a healthy proxy that's already bound (over-subscribe)."""
        used = set(self._binding.values())
        unused_healthy = [
            i for i, p in enumerate(self._proxies) if p.healthy and i not in used
        ]
        if unused_healthy:
            return unused_healthy[0]
        healthy = [i for i, p in enumerate(self._proxies) if p.healthy]
        return healthy[0] if healthy else None

    # ---- health probing -----------------------------------------------------

    async def start_health_loop(self) -> None:
        if self._probe_task is not None:
            return
        if not self._proxies:
            log.warning("no proxies loaded; skipping health loop")
            return
        # prime: run one pass synchronously so callers see real health state
        await self._probe_all()
        self._probe_task = asyncio.create_task(self._health_loop(), name="proxy_health_loop")
        log.info(
            f"proxy health loop started (interval={settings.proxy_health_check_interval_s}s, "
            f"url={settings.proxy_health_check_url})"
        )

    async def shutdown(self) -> None:
        self._shutdown.set()
        if self._probe_task is not None:
            self._probe_task.cancel()
            try:
                await self._probe_task
            except (asyncio.CancelledError, Exception):
                pass
            self._probe_task = None

    async def _health_loop(self) -> None:
        try:
            while not self._shutdown.is_set():
                try:
                    await asyncio.wait_for(
                        self._shutdown.wait(),
                        timeout=settings.proxy_health_check_interval_s,
                    )
                    return  # shutdown was signalled
                except asyncio.TimeoutError:
                    pass
                await self._probe_all()
        except asyncio.CancelledError:
            return

    async def _probe_all(self) -> None:
        if not self._proxies:
            return
        log.debug(f"probing {len(self._proxies)} proxies")
        results = await asyncio.gather(
            *(self._probe_one(p) for p in self._proxies), return_exceptions=True
        )
        # gather doesn't raise but we still handle defensively
        for p, ok in zip(self._proxies, results):
            if isinstance(ok, BaseException):
                ok = False
            self._mark(p, bool(ok))
        self._refresh_gauges()

    async def _probe_one(self, p: ProxyInfo) -> bool:
        try:
            async with httpx.AsyncClient(
                proxy=p.url, timeout=settings.proxy_health_timeout_s
            ) as clt:
                r = await clt.get(settings.proxy_health_check_url)
                return r.status_code == 200
        except Exception as e:
            log.trace(f"proxy probe failed {p.identity}: {type(e).__name__}: {e}")
            return False

    def _mark(self, p: ProxyInfo, ok: bool) -> None:
        if ok:
            p.fail_streak = 0
            if not p.healthy:
                log.info(f"proxy recovered: {p.identity}")
            p.healthy = True
            p.last_probe_ok = True
        else:
            p.fail_streak += 1
            p.last_probe_ok = False
            # Mark unhealthy after 2 consecutive failures (avoids flapping)
            if p.fail_streak >= 2 and p.healthy:
                log.warning(f"proxy unhealthy: {p.identity} (streak={p.fail_streak})")
                p.healthy = False
                self._evict_bindings(p)

    def _evict_bindings(self, dead: ProxyInfo) -> None:
        dead_idx = self._proxies.index(dead)
        evicted = [u for u, i in self._binding.items() if i == dead_idx]
        for u in evicted:
            del self._binding[u]
        if evicted:
            log.info(
                f"evicted {len(evicted)} account bindings from dead proxy {dead.identity}; "
                "they'll be rebound on next get()"
            )

    def _refresh_gauges(self) -> None:
        healthy = self.healthy_count()
        M.proxies_healthy.set(healthy)
        M.proxies_unhealthy.set(len(self._proxies) - healthy)
