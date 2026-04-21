"""High-throughput twscrape pool for sn13 mining.

Strategy:
  - Adaptive time/label/lang/filter slicing (bounded by X's per-query depth cap)
  - In-memory account state with WAL-SQLite persistence, LRU selection
  - Per-account per-queue token bucket (proactive rate limiting)
  - Sticky proxy-account binding with health-probed proxy pool
  - Two-layer query cache (in-proc LRU + SQLite cold)
  - Freshness-weighted priority queue aligned with sn13 reward curve

See docs/ for the full design note.
"""

# --- twscrape import shim ---------------------------------------------------
# The twscrape library is vendored at data-universe/twscrape/twscrape/ instead
# of pip-installed, so downstream modules can `from twscrape import ...` without
# a separate install step. If someone later does `pip install -e twscrape/`,
# this becomes a harmless no-op (the later sys.path entry is ignored if the
# package already resolves).
import sys as _sys
from pathlib import Path as _Path

_TWSCRAPE_VENDORED = _Path(__file__).resolve().parents[3] / "twscrape"
if _TWSCRAPE_VENDORED.exists():
    _p = str(_TWSCRAPE_VENDORED)
    if _p not in _sys.path:
        _sys.path.insert(0, _p)

# --- Layer 3 patch: acquire rate-limit token per HTTP call ------------------
# twscrape's QueueClient checks out one account via pool.get_for_queue_or_wait
# and then PAGINATES inside that context, firing many HTTP calls for ONE
# logical "search". Our Layer 3 hook on get_for_queue_or_wait only fires once
# per context, which is too coarse — we burn through X's 50/15min limit in a
# single subquery.
#
# Fix: patch twscrape.QueueClient.req so rl.acquire() runs before EACH HTTP
# call, not just once per checkout. We read the rate limiter off the pool
# (attached via AccountsPool.attach) — no new globals, no ordering issue.
from twscrape.queue_client import QueueClient as _QueueClient  # noqa: E402

if not getattr(_QueueClient, "_rl_patched", False):
    _original_qc_req = _QueueClient.req

    async def _patched_qc_req(self, method, url, params=None):
        rl = getattr(self.pool, "_rate_limiter", None)
        if rl is not None and self.ctx is not None and self.ctx.acc is not None:
            await rl.acquire(self.ctx.acc.username, self.queue)
        return await _original_qc_req(self, method, url, params=params)

    _QueueClient.req = _patched_qc_req
    _QueueClient._rl_patched = True
# ---------------------------------------------------------------------------


# --- curl_cffi transport swap (feature-flagged, off by default) ------------
# Enabled via TWSCRAPE_USE_CURL_CFFI=1 (see pool/transport.py). When enabled,
# monkey-patches twscrape.Account.make_client() to return a Chrome-impersonating
# session — fixes the JA3/HTTP-2 fingerprint leak from plain httpx.
from . import transport  # noqa: F401,E402  -- triggers _try_install()
# ---------------------------------------------------------------------------


def install_uvloop() -> None:
    """Opt-in uvloop installation — 20-40% throughput gain at >500 concurrency.

    Call once at process start BEFORE asyncio.run() / loop creation:

        from scraping.x.pool import install_uvloop
        install_uvloop()
        asyncio.run(main())
    """
    try:
        import uvloop
        uvloop.install()
    except Exception as e:  # pragma: no cover
        import logging
        logging.getLogger(__name__).warning(
            f"uvloop install failed (falling back to stdlib asyncio): {e}"
        )
