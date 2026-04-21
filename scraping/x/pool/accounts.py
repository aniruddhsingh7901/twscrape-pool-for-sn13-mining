"""Account pool: in-memory state + WAL SQLite persistence + LRU selection.

This module replaces twscrape's AccountsPool with one tuned for high-throughput:

  - **In-memory state is authoritative** on the hot path. No DB round-trip
    per request. SQLite is for durability only.
  - **LRU selection** (ORDER BY last_used ASC) replaces twscrape's alphabetical
    ORDER BY username — fair distribution avoids ban concentration.
  - **WAL mode + long-lived connection** (vs twscrape's per-call `connect()`).
  - **Batched flush** via background task: in-memory dirty rows pushed to
    SQLite every TWSCRAPE_DB_FLUSH_INTERVAL_S. Only hard state transitions
    (`mark_inactive`) write through immediately.

The returned account object is a real `twscrape.Account` so this pool is
duck-compatible with twscrape's `QueueClient` / `API` (they call
`get_for_queue_or_wait`, `unlock`, `lock_until`, `mark_inactive`).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import aiosqlite

from twscrape import Account  # noqa: E402 -- import shim lives in pool/__init__.py
from twscrape.accounts_pool import AccountsPool as _TwscrapeAccountsPool

from .config import settings
from .metrics import M, log

EPOCH = datetime.fromtimestamp(0, tz=timezone.utc)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS pool_accounts (
    username       TEXT PRIMARY KEY NOT NULL COLLATE NOCASE,
    password       TEXT NOT NULL,
    email          TEXT NOT NULL,
    email_password TEXT NOT NULL,
    auth_token     TEXT NOT NULL,
    ct0            TEXT NOT NULL,
    user_agent     TEXT NOT NULL,
    active         INTEGER NOT NULL DEFAULT 1,
    last_used      TEXT,
    error_msg      TEXT,
    total_requests INTEGER NOT NULL DEFAULT 0,
    created_at     TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.1 Safari/605.1.15"
)


@dataclass
class AccountState:
    """Live per-account state. Fields marked `# persisted` go to SQLite."""

    username: str           # persisted
    password: str           # persisted
    email: str              # persisted
    email_password: str     # persisted
    auth_token: str         # persisted
    ct0: str                # persisted
    user_agent: str         # persisted

    active: bool = True                                 # persisted
    last_used: datetime | None = None                   # persisted
    error_msg: str | None = None                        # persisted
    total_requests: int = 0                             # persisted

    # in-memory only: per-queue unlock-at-timestamps. Populated on 429 response.
    locks: dict[str, datetime] = field(default_factory=dict)
    # in-memory only: per-queue request counter (accumulated before flush)
    stats: dict[str, int] = field(default_factory=dict)
    # in-memory only: true while a worker is actively holding this account.
    held_by: str | None = None
    held_at: datetime | None = None
    # mark dirty so flush knows what to write
    _dirty: bool = False


# ---------------------------------------------------------------------------
# File loading (username:password:email:email_password:auth_token:ct0)
# ---------------------------------------------------------------------------

def _parse_line(line: str) -> AccountState | None:
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    parts = line.split(":")
    if len(parts) < 6:
        log.warning(f"skipping malformed account line (need 6 fields): {line[:80]!r}")
        return None
    u, pw, em, em_pw, auth, ct0 = parts[:6]
    return AccountState(
        username=u, password=pw, email=em, email_password=em_pw,
        auth_token=auth, ct0=ct0, user_agent=DEFAULT_USER_AGENT,
        _dirty=True,
    )


def load_accounts_from_file(path: Path) -> list[AccountState]:
    if not path.exists():
        log.warning(f"accounts file not found: {path} — pool will be empty")
        return []
    accts = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        a = _parse_line(raw)
        if a is not None:
            accts.append(a)
    log.info(f"loaded {len(accts)} accounts from {path}")
    return accts


# ---------------------------------------------------------------------------
# AccountsPool
# ---------------------------------------------------------------------------

class AccountsPool(_TwscrapeAccountsPool):
    """In-memory state + WAL SQLite. Inherits from twscrape.AccountsPool so
    twscrape.API's `isinstance(pool, AccountsPool)` check passes — but every
    method that touches state is overridden below. The parent's `accounts.db`
    is never used (we pass an unused path)."""

    def __init__(self) -> None:
        # Call parent init with a placeholder path we never touch; needed only
        # so isinstance() checks in twscrape pass.
        super().__init__(db_file=":memory:")

        self._state: dict[str, AccountState] = {}        # username -> state
        self._state_lock = asyncio.Lock()                # guards _state mutations
        self._db: aiosqlite.Connection | None = None
        self._db_lock = asyncio.Lock()                   # guards single-connection writes
        self._flush_task: asyncio.Task | None = None
        self._shutdown = asyncio.Event()
        self._hold_timeout_s = 300  # worker held account for > 5min -> assume crash

        # Optional deps injected by Dispatcher/TwscrapeScraper.
        # When set, get_for_queue_or_wait also:
        #   - binds the sticky proxy for the picked account (via proxy_pool.get)
        #   - pre-acquires a rate-limit token (blocks until allowed)
        # This lets us pass our pool directly to twscrape.API without a
        # separate pre-checkout step in the dispatcher (avoids deadlock).
        self._proxy_pool = None
        self._rate_limiter = None

    def attach(self, proxy_pool=None, rate_limiter=None) -> None:
        """Wire in proxy + rate-limit hooks used during checkout."""
        self._proxy_pool = proxy_pool
        self._rate_limiter = rate_limiter

    # ---------- lifecycle ----------

    async def init(self) -> None:
        db_path = settings.accounts_db_abs
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(db_path)
        self._db.row_factory = aiosqlite.Row
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.execute("PRAGMA busy_timeout=5000")
        await self._db.execute(SCHEMA_SQL)
        await self._db.commit()
        await self._load_state_from_db()
        self._flush_task = asyncio.create_task(self._flush_loop(), name="accounts_flush")
        self._refresh_gauges()
        log.info(f"accounts pool initialized ({len(self._state)} accounts from {db_path})")

    async def shutdown(self) -> None:
        self._shutdown.set()
        if self._flush_task is not None:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except (asyncio.CancelledError, Exception):
                pass
            self._flush_task = None
        await self._flush_once(force=True)
        if self._db is not None:
            await self._db.close()
            self._db = None

    async def load_from_file(self, path: Path | None = None) -> int:
        path = path or settings.accounts_file_abs
        new_accts = load_accounts_from_file(path)
        added, updated = 0, 0
        async with self._state_lock:
            for a in new_accts:
                if a.username in self._state:
                    existing = self._state[a.username]
                    # only update rotating-secret fields; preserve runtime state
                    existing.auth_token = a.auth_token
                    existing.ct0 = a.ct0
                    existing.password = a.password
                    existing.email_password = a.email_password
                    existing._dirty = True
                    updated += 1
                else:
                    self._state[a.username] = a
                    added += 1
        log.info(f"load_from_file: added={added} updated={updated}")
        await self._flush_once(force=True)
        self._refresh_gauges()
        return added + updated

    # ---------- twscrape-compatible surface ----------

    async def get_for_queue_or_wait(self, queue: str) -> Account | None:
        """Return an LRU-selected active, queue-unlocked account.

        Blocks (sleeps + retries) if nothing is available. Returns None only
        if the pool is empty of ever-usable accounts.

        If attach() wired in a proxy pool + rate limiter, this method also:
          - resolves (or creates) the sticky proxy for this account
          - pre-acquires a rate-limit token (blocks until allowed)
          - sets account.proxy so twscrape.Account.make_client() picks it up
        """
        logged_wait = False
        while not self._shutdown.is_set():
            picked = await self._checkout(queue)
            if picked is not None:
                if logged_wait:
                    log.info(f"got account={picked.username} for queue={queue}")
                tw_account = self._to_twscrape_account(picked)
                if self._proxy_pool is not None:
                    proxy_url = await self._proxy_pool.get(picked.username)
                    tw_account.proxy = proxy_url
                if self._rate_limiter is not None:
                    await self._rate_limiter.acquire(picked.username, queue)
                return tw_account
            if not self._has_any_usable():
                log.warning("no active accounts available at all")
                return None
            if not logged_wait:
                log.info(f"all accounts locked for queue={queue}, waiting...")
                logged_wait = True
            await asyncio.sleep(1.0)
        return None

    async def unlock(self, username: str, queue: str, req_count: int = 0) -> None:
        async with self._state_lock:
            st = self._state.get(username)
            if st is None:
                return
            st.locks.pop(queue, None)
            if req_count > 0:
                st.stats[queue] = st.stats.get(queue, 0) + req_count
                st.total_requests += req_count
            st.last_used = datetime.now(timezone.utc)
            st.held_by = None
            st.held_at = None
            st._dirty = True

    async def lock_until(self, username: str, queue: str, unlock_at: int, req_count: int = 0) -> None:
        async with self._state_lock:
            st = self._state.get(username)
            if st is None:
                return
            st.locks[queue] = datetime.fromtimestamp(unlock_at, tz=timezone.utc)
            if req_count > 0:
                st.stats[queue] = st.stats.get(queue, 0) + req_count
                st.total_requests += req_count
            st.last_used = datetime.now(timezone.utc)
            st.held_by = None
            st.held_at = None
            st._dirty = True
        # Layer 1 (authoritative): twscrape calls this when X's response headers
        # indicate remaining=0 + reset=<ts>. Propagate to the rate limiter so
        # its bucket also honours the hard block, not just our pool.
        if self._rate_limiter is not None:
            self._rate_limiter.on_429(username, queue, reset_at_wall=unlock_at)

    async def mark_inactive(self, username: str, error_msg: str | None) -> None:
        """Permanent-ban path. Writes through to SQLite immediately."""
        async with self._state_lock:
            st = self._state.get(username)
            if st is None:
                return
            if not st.active:
                return  # already inactive
            st.active = False
            st.error_msg = error_msg
            st.held_by = None
            st.held_at = None
            st._dirty = True
        await self._write_state_rows([username])
        reason = _classify_ban_reason(error_msg)
        M.accounts_banned_total.labels(reason=reason).inc()
        self._refresh_gauges()
        log.warning(f"account banned: {username} reason={reason} msg={error_msg!r}")

    # ---------- introspection ----------

    def stats_snapshot(self) -> dict[str, int]:
        total = len(self._state)
        active = sum(1 for s in self._state.values() if s.active)
        held = sum(1 for s in self._state.values() if s.held_by is not None)
        return {
            "total": total,
            "active": active,
            "inactive": total - active,
            "held": held,
            "total_requests": sum(s.total_requests for s in self._state.values()),
        }

    # ---------- checkout / selection ----------

    async def _checkout(self, queue: str) -> AccountState | None:
        now = datetime.now(timezone.utc)
        async with self._state_lock:
            # garbage-collect stale holds (worker crashed without releasing)
            for st in self._state.values():
                if st.held_at is not None and (now - st.held_at).total_seconds() > self._hold_timeout_s:
                    log.warning(
                        f"reclaiming stale hold on {st.username} "
                        f"(held by {st.held_by} for {(now - st.held_at).total_seconds():.0f}s)"
                    )
                    st.held_by = None
                    st.held_at = None

            # LRU candidate list: active, not held, queue-unlocked, sorted by last_used ASC
            candidates = [
                st for st in self._state.values()
                if st.active
                and st.held_by is None
                and (st.locks.get(queue, EPOCH) <= now)
            ]
            if not candidates:
                return None
            candidates.sort(key=lambda s: s.last_used or EPOCH)
            picked = candidates[0]
            picked.held_by = f"{queue}:{id(asyncio.current_task())}"
            picked.held_at = now
            return picked

    def _has_any_usable(self) -> bool:
        return any(s.active for s in self._state.values())

    def _to_twscrape_account(self, st: AccountState) -> Account:
        """Build a twscrape.Account from our AccountState, without persisting."""
        return Account(
            username=st.username,
            password=st.password,
            email=st.email,
            email_password=st.email_password,
            user_agent=st.user_agent,
            active=st.active,
            locks={},                           # twscrape doesn't need these
            stats={},
            headers={},                         # make_client() will set
            cookies={"auth_token": st.auth_token, "ct0": st.ct0},
            proxy=None,                         # dispatcher supplies proxy per-call
            error_msg=st.error_msg,
            last_used=st.last_used,
        )

    # ---------- persistence ----------

    async def _load_state_from_db(self) -> None:
        assert self._db is not None
        async with self._db.execute("SELECT * FROM pool_accounts") as cur:
            rows = await cur.fetchall()
        count = 0
        for r in rows:
            last = _parse_iso(r["last_used"]) if r["last_used"] else None
            self._state[r["username"]] = AccountState(
                username=r["username"],
                password=r["password"],
                email=r["email"],
                email_password=r["email_password"],
                auth_token=r["auth_token"],
                ct0=r["ct0"],
                user_agent=r["user_agent"] or DEFAULT_USER_AGENT,
                active=bool(r["active"]),
                last_used=last,
                error_msg=r["error_msg"],
                total_requests=int(r["total_requests"] or 0),
            )
            count += 1
        if count:
            log.info(f"restored {count} accounts from sqlite")

    async def _flush_loop(self) -> None:
        try:
            while not self._shutdown.is_set():
                try:
                    await asyncio.wait_for(
                        self._shutdown.wait(),
                        timeout=settings.db_flush_interval_s,
                    )
                    return
                except asyncio.TimeoutError:
                    pass
                await self._flush_once()
                self._refresh_gauges()
        except asyncio.CancelledError:
            return

    async def _flush_once(self, force: bool = False) -> None:
        if self._db is None:
            return
        dirty_usernames: list[str] = []
        async with self._state_lock:
            for u, st in self._state.items():
                if st._dirty or force:
                    dirty_usernames.append(u)
        if not dirty_usernames:
            return
        await self._write_state_rows(dirty_usernames)

    async def _write_state_rows(self, usernames: list[str]) -> None:
        if self._db is None or not usernames:
            return
        rows: list[dict] = []
        async with self._state_lock:
            for u in usernames:
                st = self._state.get(u)
                if st is None:
                    continue
                rows.append({
                    "username": st.username,
                    "password": st.password,
                    "email": st.email,
                    "email_password": st.email_password,
                    "auth_token": st.auth_token,
                    "ct0": st.ct0,
                    "user_agent": st.user_agent,
                    "active": 1 if st.active else 0,
                    "last_used": st.last_used.isoformat() if st.last_used else None,
                    "error_msg": st.error_msg,
                    "total_requests": st.total_requests,
                })
                st._dirty = False
        if not rows:
            return
        async with self._db_lock:
            await self._db.executemany(
                """
                INSERT INTO pool_accounts
                  (username, password, email, email_password, auth_token, ct0,
                   user_agent, active, last_used, error_msg, total_requests)
                VALUES
                  (:username, :password, :email, :email_password, :auth_token, :ct0,
                   :user_agent, :active, :last_used, :error_msg, :total_requests)
                ON CONFLICT(username) DO UPDATE SET
                    password       = excluded.password,
                    email          = excluded.email,
                    email_password = excluded.email_password,
                    auth_token     = excluded.auth_token,
                    ct0            = excluded.ct0,
                    user_agent     = excluded.user_agent,
                    active         = excluded.active,
                    last_used      = excluded.last_used,
                    error_msg      = excluded.error_msg,
                    total_requests = excluded.total_requests
                """,
                rows,
            )
            await self._db.commit()

    def _refresh_gauges(self) -> None:
        total = len(self._state)
        active = sum(1 for s in self._state.values() if s.active)
        M.accounts_active.set(active)
        M.accounts_inactive.set(total - active)


def _parse_iso(s: str) -> datetime:
    # tolerate both aware ('+00:00') and naive ISO strings
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _classify_ban_reason(msg: str | None) -> str:
    if not msg:
        return "unknown"
    if "(88)" in msg:
        return "code_88"
    if "(326)" in msg:
        return "code_326"
    if "(32)" in msg:
        return "code_32"
    if "403" in msg:
        return "http_403"
    return "other"
