"""Three-layer cache + dedup + slice-decision memo.

Layers:

  1. Hot (in-proc OrderedDict LRU, TTL=cache_hot_ttl_s)
       Sub-query response dedup. Many DD jobs overlap in time windows and
       languages; re-running the same `(query, since, until)` hits hot cache
       in ~0.1ms.

  2. Cold (SQLite, TTL=cache_cold_ttl_s, WAL mode)
       Survives restarts and shares across workers. ~1-5ms lookup.

  3. Tweet-id dedup set (in-proc hash set, bounded size)
       Per-run dedup. One tweet can match many jobs/subqueries; we only yield
       it to the storage layer once.

  4. Slice-decision memo (SQLite table)
       Adaptive slicer's learning store. Keyed on
       (core_query_hash, lang, filter) → (last_count, was_at_cap, updated_at).
       Slicer consults this before emitting subqueries for the same core query
       again, to widen or narrow slice windows.

All SQLite writes go through a single long-lived aiosqlite connection with
`PRAGMA journal_mode=WAL` + `synchronous=NORMAL`, protected by an asyncio lock
(aiosqlite connections are not thread-safe, but we only have one event loop).
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime

import aiosqlite
import orjson
from rbloom import Bloom

from .config import settings
from .metrics import M, log


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS query_cache (
    key        TEXT PRIMARY KEY,
    payload    BLOB NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_query_cache_expires ON query_cache(expires_at);

CREATE TABLE IF NOT EXISTS slice_memo (
    key              TEXT PRIMARY KEY,
    slice_width_min  INTEGER NOT NULL,
    last_count       INTEGER NOT NULL,
    at_cap           INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL
);
"""


# ---------------------------------------------------------------------------
# Key builders — stable, hash-based, short
# ---------------------------------------------------------------------------

def query_cache_key(query: str, since: datetime | None, until: datetime | None) -> str:
    s = since.isoformat() if since else ""
    u = until.isoformat() if until else ""
    return hashlib.sha1(f"{query}|{s}|{u}".encode()).hexdigest()[:20]


def slice_memo_key(core_query: str, lang: str | None, filter_tag: str | None) -> str:
    return hashlib.sha1(
        f"{core_query}|{lang or ''}|{filter_tag or ''}".encode()
    ).hexdigest()[:20]


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class SliceDecision:
    slice_width_min: int
    last_count: int
    at_cap: bool
    updated_at: int  # unix ts


@dataclass
class _HotEntry:
    payload: object
    expires_at: float  # monotonic / wall — we use wall since TTL is external


# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------

class Cache:
    def __init__(self) -> None:
        self._hot: OrderedDict[str, _HotEntry] = OrderedDict()
        self._hot_max = int(settings.cache_lru_max_entries)
        # Rust-backed Bloom filter for tweet_id dedup. At 20M capacity with
        # 0.001 FPR the filter is ~36MB vs ~800MB for a Python set.
        # Sized for ~2 days of 10M/day ingestion; reset on restart.
        self._seen_tweets = Bloom(20_000_000, 0.001)
        self._seen_tweets_count = 0  # best-effort counter (rbloom has no len)

        self._db: aiosqlite.Connection | None = None
        self._db_lock = asyncio.Lock()
        self._gc_task: asyncio.Task | None = None
        self._shutdown = asyncio.Event()

    # ---------- lifecycle ----------

    async def init(self) -> None:
        db_path = settings.cache_db_abs
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(db_path)
        self._db.row_factory = aiosqlite.Row
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA synchronous=NORMAL")
        await self._db.execute("PRAGMA busy_timeout=5000")
        await self._db.executescript(SCHEMA_SQL)
        await self._db.commit()
        self._gc_task = asyncio.create_task(self._gc_loop(), name="cache_gc")
        log.info(f"cache initialized at {db_path}")

    async def shutdown(self) -> None:
        self._shutdown.set()
        if self._gc_task is not None:
            self._gc_task.cancel()
            try:
                await self._gc_task
            except (asyncio.CancelledError, Exception):
                pass
            self._gc_task = None
        if self._db is not None:
            await self._db.close()
            self._db = None

    # ---------- query result cache (hot + cold) ----------

    async def get_query(
        self, query: str, since: datetime | None, until: datetime | None
    ) -> object | None:
        key = query_cache_key(query, since, until)
        now = time.time()

        # hot
        entry = self._hot.get(key)
        if entry is not None:
            if entry.expires_at > now:
                self._hot.move_to_end(key)
                M.cache_ops.labels(layer="hot", outcome="hit").inc()
                return entry.payload
            # expired
            del self._hot[key]

        M.cache_ops.labels(layer="hot", outcome="miss").inc()

        # cold
        if self._db is None:
            return None
        async with self._db_lock:
            async with self._db.execute(
                "SELECT payload, expires_at FROM query_cache WHERE key = ?", (key,)
            ) as cur:
                row = await cur.fetchone()
        if row is None:
            M.cache_ops.labels(layer="cold", outcome="miss").inc()
            return None
        if int(row["expires_at"]) <= now:
            M.cache_ops.labels(layer="cold", outcome="miss").inc()
            return None
        payload = orjson.loads(row["payload"])
        # promote to hot
        self._put_hot(key, payload, settings.cache_hot_ttl_s)
        M.cache_ops.labels(layer="cold", outcome="hit").inc()
        return payload

    async def set_query(
        self,
        query: str,
        since: datetime | None,
        until: datetime | None,
        payload: object,
        *,
        hot_ttl_s: int | None = None,
        cold_ttl_s: int | None = None,
    ) -> None:
        key = query_cache_key(query, since, until)
        hot_ttl = hot_ttl_s if hot_ttl_s is not None else settings.cache_hot_ttl_s
        cold_ttl = cold_ttl_s if cold_ttl_s is not None else settings.cache_cold_ttl_s
        now = time.time()

        self._put_hot(key, payload, hot_ttl)
        M.cache_ops.labels(layer="hot", outcome="set").inc()

        if self._db is None:
            return
        blob = orjson.dumps(payload, default=_json_default)
        async with self._db_lock:
            await self._db.execute(
                """
                INSERT INTO query_cache (key, payload, expires_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    payload = excluded.payload,
                    expires_at = excluded.expires_at
                """,
                (key, blob, int(now + cold_ttl)),
            )
            await self._db.commit()
        M.cache_ops.labels(layer="cold", outcome="set").inc()

    def _put_hot(self, key: str, payload: object, ttl_s: int) -> None:
        expires = time.time() + ttl_s
        if key in self._hot:
            self._hot.move_to_end(key)
            self._hot[key] = _HotEntry(payload=payload, expires_at=expires)
            return
        self._hot[key] = _HotEntry(payload=payload, expires_at=expires)
        while len(self._hot) > self._hot_max:
            self._hot.popitem(last=False)  # evict oldest

    # ---------- tweet-id dedup (in-proc Bloom filter) ----------

    def seen_tweet(self, tweet_id: str) -> bool:
        return tweet_id in self._seen_tweets

    def mark_tweet(self, tweet_id: str) -> bool:
        """Returns True if this tweet was already marked (duplicate).

        Uses an rbloom Bloom filter — constant-time membership, ~0.1% false
        positive rate at capacity. A rare false positive causes us to
        *skip* a genuine tweet (cost: lose 1 tweet out of 1000); never causes
        a duplicate to slip through. Acceptable tradeoff for 40x memory saving.
        """
        if tweet_id in self._seen_tweets:
            return True
        self._seen_tweets.add(tweet_id)
        self._seen_tweets_count += 1
        return False

    def reset_tweet_dedup(self) -> int:
        n = self._seen_tweets_count
        # rbloom has no clear(); re-allocate
        self._seen_tweets = Bloom(20_000_000, 0.001)
        self._seen_tweets_count = 0
        return n

    def dedup_stats(self) -> dict:
        return {"tweets_seen": self._seen_tweets_count}

    # ---------- slice-decision memo ----------

    async def get_slice(self, core_query: str, lang: str | None,
                        filter_tag: str | None) -> SliceDecision | None:
        if self._db is None:
            return None
        key = slice_memo_key(core_query, lang, filter_tag)
        async with self._db_lock:
            async with self._db.execute(
                "SELECT * FROM slice_memo WHERE key = ?", (key,)
            ) as cur:
                row = await cur.fetchone()
        if row is None:
            return None
        return SliceDecision(
            slice_width_min=int(row["slice_width_min"]),
            last_count=int(row["last_count"]),
            at_cap=bool(row["at_cap"]),
            updated_at=int(row["updated_at"]),
        )

    async def set_slice(self, core_query: str, lang: str | None,
                        filter_tag: str | None, slice_width_min: int,
                        last_count: int, at_cap: bool) -> None:
        if self._db is None:
            return
        key = slice_memo_key(core_query, lang, filter_tag)
        async with self._db_lock:
            await self._db.execute(
                """
                INSERT INTO slice_memo (key, slice_width_min, last_count, at_cap, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    slice_width_min = excluded.slice_width_min,
                    last_count = excluded.last_count,
                    at_cap = excluded.at_cap,
                    updated_at = excluded.updated_at
                """,
                (key, int(slice_width_min), int(last_count),
                 1 if at_cap else 0, int(time.time())),
            )
            await self._db.commit()

    # ---------- GC (removes expired cold entries) ----------

    async def _gc_loop(self) -> None:
        try:
            while not self._shutdown.is_set():
                try:
                    await asyncio.wait_for(self._shutdown.wait(), timeout=300)
                    return
                except asyncio.TimeoutError:
                    pass
                await self._gc_once()
        except asyncio.CancelledError:
            return

    async def _gc_once(self) -> None:
        if self._db is None:
            return
        now = int(time.time())
        async with self._db_lock:
            await self._db.execute(
                "DELETE FROM query_cache WHERE expires_at < ?", (now,)
            )
            await self._db.commit()


def _json_default(o):
    # orjson natively handles datetime + UUID; this is a fallback for
    # types orjson doesn't know (sets, frozensets, custom objects).
    if isinstance(o, (set, frozenset)):
        return list(o)
    if isinstance(o, datetime):
        return o.isoformat()
    raise TypeError(f"not serializable: {type(o).__name__}")


# process-wide singleton, mirroring other pool modules
_default: Cache | None = None


def get_cache() -> Cache:
    global _default
    if _default is None:
        _default = Cache()
    return _default
