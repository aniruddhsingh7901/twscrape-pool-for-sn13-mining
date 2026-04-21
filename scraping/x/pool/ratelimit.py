"""Three-layer rate limiter: X-authoritative + learned + preemptive.

Design rationale (see conversation transcript for full discussion):

  Layer 1 (authoritative, HARD): X's response headers
      x-rate-limit-remaining / x-rate-limit-reset are ground truth.
      When X says "0 remaining until <ts>", we refuse to issue ANY call on
      that (account, queue) pair until <ts>, regardless of our bucket.

  Layer 2 (learned): token-bucket parameters derived from headers
      Every response updates our model of the REAL limit for this
      (account, queue). We observe `x-rate-limit-limit` and infer the window
      from the delta on `x-rate-limit-reset`. Default fallback lives in
      config.TWSCRAPE_TOKEN_BUCKET_* if X never tells us.

  Layer 3 (preemptive): check bucket BEFORE issuing
      If the preemptive bucket is empty, we asyncio.sleep until it has a
      token. Target: zero 429s in steady state.

Adaptive safety margin: if we hit a 429 while our math said "fine",
we tighten the margin on this (account, queue). Relaxes slowly on sustained
success.

All state is in-memory (per-process). Lightweight — no DB.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from time import monotonic
from typing import Iterable

import httpx

from .config import settings
from .metrics import M, log


@dataclass
class BucketState:
    """Per (account, queue) rate-limit state. All time values are monotonic seconds."""

    # Layer 1: X's authoritative block (None = not blocked)
    x_blocked_until: float | None = None

    # Layer 2: learned parameters
    capacity: float = 0.0       # configured from settings on first use, updated from X headers
    window_s: float = 0.0       # seconds per full refill
    # Layer 3: bucket
    tokens: float = 0.0
    last_refill: float = field(default_factory=monotonic)

    # adaptive safety margin (0.0 = use full capacity; 0.1 = only use 90% of observed cap)
    safety_margin: float = 0.05
    # counts for introspection
    acquires: int = 0
    waits: int = 0
    x_blocks: int = 0


class RateLimiter:
    """Per (account, queue) rate limiter. Thread-safe via asyncio lock."""

    def __init__(self) -> None:
        self._buckets: dict[tuple[str, str], BucketState] = {}
        self._lock = asyncio.Lock()
        self._default_capacity = float(settings.token_bucket_capacity)
        self._default_window = float(settings.token_bucket_window_s)

    # ---------- public API ----------

    async def acquire(self, account: str, queue: str) -> None:
        """Block until this (account, queue) can safely issue one call.

        Honours, in order:
          1. X's authoritative block (hard wait until x_blocked_until)
          2. Token bucket (wait until one token refills)

        Returns when a token has been deducted. Does NOT issue the call.
        """
        while True:
            async with self._lock:
                b = self._get_or_init(account, queue)
                now = monotonic()

                # Layer 1: X's authoritative block
                if b.x_blocked_until is not None and b.x_blocked_until > now:
                    wait_s = b.x_blocked_until - now
                    b.x_blocks += 1
                    b.waits += 1
                else:
                    if b.x_blocked_until is not None:
                        # block just expired -> X has reset our quota for this window
                        b.x_blocked_until = None
                        b.tokens = b.capacity
                        b.last_refill = now

                    # Layer 3: refill + consume
                    self._refill_locked(b, now)
                    effective_cap = b.capacity * (1.0 - b.safety_margin)
                    budget = min(b.tokens, effective_cap)
                    if budget >= 1.0:
                        b.tokens -= 1.0
                        b.acquires += 1
                        return  # token acquired

                    # no token: compute wait (time for bucket to accrue 1 token under cap)
                    refill_rate = b.capacity / b.window_s  # tokens/sec
                    needed = max(0.0, 1.0 - b.tokens)
                    wait_s = needed / max(refill_rate, 1e-9)
                    b.waits += 1

            # release lock while sleeping; record wait metric
            M.rate_limit_waits.labels(queue=queue).inc()
            with _observe_wait(queue):
                await asyncio.sleep(wait_s + 0.05)  # small jitter so we don't spin

    def on_response_headers(
        self, account: str, queue: str, headers: httpx.Headers | dict
    ) -> None:
        """Update learned parameters from an X response.

        Extracts x-rate-limit-limit / remaining / reset. Falls back gracefully
        if headers are missing.
        """
        limit = _int_header(headers, "x-rate-limit-limit", -1)
        remaining = _int_header(headers, "x-rate-limit-remaining", -1)
        reset = _int_header(headers, "x-rate-limit-reset", -1)

        # Not a rate-limited endpoint (no headers) -> nothing to learn
        if limit < 0 or reset < 0:
            return

        now_wall = _wallclock()
        now_mono = monotonic()

        b = self._get_or_init(account, queue)

        # learn capacity
        if limit > 0:
            b.capacity = float(limit)

        # learn window from reset timestamp if we can (server-side wall clock)
        reset_in_s = reset - now_wall
        if 1 < reset_in_s <= 24 * 3600:
            # If X says "50 remaining, reset in 900s", the window is ~900s.
            # If remaining < limit (already used some), we approximate from the reset.
            b.window_s = max(b.window_s, reset_in_s)

        # Layer 1: if X says zero, set hard block
        if remaining <= 0 and reset_in_s > 0:
            b.x_blocked_until = now_mono + reset_in_s
            # deplete bucket too so we don't accidentally issue post-unblock
            b.tokens = 0.0
            log.debug(
                f"rate-limit blocked account={account} queue={queue} until={reset_in_s:.0f}s"
            )
        else:
            # normal case: align bucket with X's reported remaining to stay honest
            # (take the MIN of current bucket vs X's remaining -- never overestimate)
            if remaining >= 0:
                b.tokens = min(b.tokens, float(remaining))

    def on_429(self, account: str, queue: str, reset_at_wall: int | None = None) -> None:
        """Record a real 429. Tightens safety margin; sets hard block if reset known."""
        b = self._get_or_init(account, queue)
        # tighten margin up to a cap (0.30 = only use 70% of observed capacity)
        b.safety_margin = min(0.30, b.safety_margin + 0.05)
        if reset_at_wall is not None:
            reset_in_s = reset_at_wall - _wallclock()
            if reset_in_s > 0:
                b.x_blocked_until = monotonic() + reset_in_s
                b.tokens = 0.0
        log.warning(
            f"429 on account={account} queue={queue} "
            f"(safety_margin -> {b.safety_margin:.2f})"
        )

    def on_success(self, account: str, queue: str) -> None:
        """Gradually relax safety margin on sustained success (every ~200 acquires)."""
        b = self._get_or_init(account, queue)
        if b.acquires > 0 and b.acquires % 200 == 0 and b.safety_margin > 0.05:
            b.safety_margin = max(0.05, b.safety_margin - 0.01)

    def snapshot(self, account: str | None = None) -> dict:
        """Debug introspection."""
        buckets = self._buckets.items()
        if account is not None:
            buckets = ((k, v) for k, v in buckets if k[0] == account)
        out = {}
        for (acc, q), b in buckets:
            out[f"{acc}/{q}"] = {
                "tokens": round(b.tokens, 2),
                "capacity": b.capacity,
                "window_s": b.window_s,
                "safety_margin": round(b.safety_margin, 3),
                "x_blocked_for_s": (
                    round(b.x_blocked_until - monotonic(), 1)
                    if b.x_blocked_until and b.x_blocked_until > monotonic()
                    else 0
                ),
                "acquires": b.acquires,
                "waits": b.waits,
                "x_blocks": b.x_blocks,
            }
        return out

    # ---------- internals ----------

    def _get_or_init(self, account: str, queue: str) -> BucketState:
        key = (account, queue)
        b = self._buckets.get(key)
        if b is not None:
            return b
        b = BucketState(
            capacity=self._default_capacity,
            window_s=self._default_window,
            tokens=self._default_capacity,  # start full
            last_refill=monotonic(),
        )
        self._buckets[key] = b
        return b

    def _refill_locked(self, b: BucketState, now: float) -> None:
        if b.window_s <= 0 or b.capacity <= 0:
            return
        elapsed = now - b.last_refill
        if elapsed <= 0:
            return
        rate = b.capacity / b.window_s  # tokens/sec
        b.tokens = min(b.capacity, b.tokens + rate * elapsed)
        b.last_refill = now


# ---------- helpers ----------

def _int_header(headers: httpx.Headers | dict, name: str, default: int) -> int:
    try:
        return int(headers.get(name, default))
    except (TypeError, ValueError):
        return default


def _wallclock() -> int:
    import time
    return int(time.time())


class _observe_wait:
    """Context manager that records rate-limit wait duration."""

    def __init__(self, queue: str):
        self.queue = queue
        self.t0 = 0.0

    def __enter__(self):
        self.t0 = monotonic()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        M.rate_limit_wait_seconds.labels(queue=self.queue).observe(monotonic() - self.t0)
        return False


# Default process-wide instance, mirroring how pool singletons work elsewhere.
_default: RateLimiter | None = None


def get_rate_limiter() -> RateLimiter:
    global _default
    if _default is None:
        _default = RateLimiter()
    return _default
