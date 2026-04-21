"""Dispatcher: takes a QueryPlan, executes sub-queries in parallel across the
account pool, threads rate limits + proxy binding + dedup + cache + feedback.

Flow per sub-query:
    1. cache lookup (hot LRU -> cold SQLite); if hit, yield cached tweets, no API call
    2. checkout account (LRU) from accounts pool
    3. resolve sticky proxy for that account from proxy pool
    4. rate-limiter.acquire(account, queue) — blocks until token available
    5. issue twscrape API call with our sticky proxy (QueueClient under the hood)
    6. on response: rate-limiter.on_response_headers, dedup by tweet_id, stash to cache
    7. feed result count back to slicer for adaptive width
    8. release account back to pool

Parallelism:
    - asyncio semaphore caps concurrent workers (from settings.max_concurrent_workers)
    - asyncio.gather fans the sub-query list across the semaphore
    - priority-ordered slicer output is consumed fresh-first

Output:
    async generator of twscrape Tweet objects (caller can convert to DataEntity).
    Caller enforces target_limit.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import AsyncIterator

from twscrape import API  # noqa: E402 -- import shim in pool/__init__.py
from twscrape.models import parse_tweets

from .accounts import AccountsPool
from .cache import Cache
from .config import settings
from .metrics import M, log, observe_api_call
from .proxies import ProxyPool
from .ratelimit import RateLimiter
from .slicer import QueryPlan, Slicer, SubQuery

# Queue name (= twscrape op identifier) for our search endpoint
QUEUE_SEARCH = "SearchTimeline"
QUEUE_TWEET_DETAIL = "TweetDetail"


class Dispatcher:
    def __init__(
        self,
        accounts: AccountsPool,
        proxies: ProxyPool,
        cache: Cache,
        rate_limiter: RateLimiter,
        slicer: Slicer,
    ) -> None:
        self.accounts = accounts
        self.proxies = proxies
        self.cache = cache
        self.rl = rate_limiter
        self.slicer = slicer
        self._sem = asyncio.Semaphore(settings.max_concurrent_workers)
        # wire proxy + rate-limit into the pool so checkout returns a
        # fully-configured Account (proxy bound + rate-limit token already held)
        self.accounts.attach(proxy_pool=self.proxies, rate_limiter=self.rl)

    async def execute(
        self, plan: QueryPlan,
    ) -> AsyncIterator[dict]:
        """Execute a plan, yield deduplicated tweet dicts.

        Stops early if plan.target_limit is reached. Caller converts dicts -> DataEntity.
        """
        yielded = 0
        limit = plan.target_limit

        # Launch all subqueries with shared semaphore for bounded concurrency.
        # We use an in-memory queue to stream results back as sub-tasks complete.
        results_q: asyncio.Queue = asyncio.Queue()
        done_marker = object()

        async def worker(sub: SubQuery) -> None:
            try:
                async with self._sem:
                    M.workers_in_flight.inc()
                    try:
                        async for tw in self._run_subquery(sub, plan):
                            await results_q.put(tw)
                    finally:
                        M.workers_in_flight.dec()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.error(f"subquery failed: sub={sub.query[:80]!r} err={type(e).__name__}: {e}")

        # gather all subquery coroutines; run as background tasks
        subs = plan.subqueries
        M.dispatch_queue_depth.set(len(subs))

        async def run_all() -> None:
            tasks = [asyncio.create_task(worker(s)) for s in subs]
            try:
                await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                await results_q.put(done_marker)
                M.dispatch_queue_depth.set(0)

        runner = asyncio.create_task(run_all(), name=f"plan_runner_{plan.job_id}")

        try:
            while True:
                item = await results_q.get()
                if item is done_marker:
                    break
                if limit is not None and yielded >= limit:
                    runner.cancel()
                    break
                yield item
                yielded += 1
        finally:
            if not runner.done():
                runner.cancel()
                try:
                    await runner
                except (asyncio.CancelledError, Exception):
                    pass

    # ---- per-subquery execution --------------------------------------------

    async def _run_subquery(
        self, sub: SubQuery, plan: QueryPlan,
    ) -> AsyncIterator[dict]:
        """Check cache, else hit X, dedup, yield."""
        # 1. cache lookup
        cached = await self.cache.get_query(sub.query, sub.since, sub.until)
        if cached is not None:
            for tw in cached:
                tid = _tid(tw)
                if tid and not self.cache.mark_tweet(tid):
                    yield tw
            # no feedback to slicer on cached — we don't learn from stale counts
            return

        # NO pre-checkout here: our pool is attach()'d with proxies + rate limiter
        # so twscrape's internal checkout (via get_for_queue_or_wait) will
        # also bind the proxy AND pre-acquire a rate-limit token (Layer 3).
        # We hook Layer 2 (header-learned) between yield and parse below.
        # Layer 1 (authoritative hard block on 429) is propagated to the rate
        # limiter through our pool.lock_until override.
        tweets_out: list[dict] = []
        count = 0
        last_account: str | None = None

        api = API(pool=self.accounts)
        try:
            with observe_api_call(QUEUE_SEARCH) as span:
                # count=100 is X's max per call; default (20) would 5× our
                # API-call count. Combined with the QueueClient.req patch
                # (pool/__init__.py) this keeps us under the 50/15min limit.
                async for rep in api.search_raw(
                    sub.query,
                    limit=settings.slice_target_results,
                    kv={"count": settings.search_count},
                ):
                    # Layer 2: response headers -> learned bucket params
                    # twscrape stamps `__username` on every response it returns.
                    last_account = getattr(rep, "__username", last_account)
                    if last_account:
                        self.rl.on_response_headers(
                            last_account, QUEUE_SEARCH, rep.headers,
                        )
                    for tw in parse_tweets(rep.json(), -1):
                        d = _tweet_to_dict(tw, sub, plan)
                        tid = d.get("tweet_id")
                        count += 1
                        if tid and self.cache.mark_tweet(tid):
                            continue  # duplicate
                        tweets_out.append(d)
                        yield d
                span["outcome"] = "success"
                M.tweets_yielded.labels(queue=QUEUE_SEARCH).inc(len(tweets_out))
        except Exception as e:
            err = str(e)
            span_outcome = "banned" if ("(326)" in err or "(88)" in err) else "error"
            log.warning(f"search_raw error sub={sub.query[:60]!r} err={type(e).__name__}: {err}")
            # twscrape already handles ban/429 via our pool (mark_inactive/lock_until),
            # which in turn propagates to the rate limiter. But on explicit 429-ish
            # errors we also tighten the adaptive margin.
            if last_account and span_outcome == "banned":
                self.rl.on_429(last_account, QUEUE_SEARCH)
        else:
            if last_account:
                self.rl.on_success(last_account, QUEUE_SEARCH)

        # 7. feed back to slicer
        await self.slicer.record_result(sub, returned_count=count)

        # 8. cache the full raw list (not filtered by dedup) for later reuse
        if tweets_out:
            await self.cache.set_query(sub.query, sub.since, sub.until, tweets_out)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _tid(tw: dict) -> str | None:
    return tw.get("tweet_id") or tw.get("id_str") or tw.get("id")


def _tweet_to_dict(tw, sub: SubQuery, plan: QueryPlan) -> dict:
    """Rich twscrape.Tweet -> dict converter with full XContent field fidelity.

    Every field apidojo captures, we capture (engagement metrics, user profile,
    conversation threading, media URLs, retweet/quote flags, cashtags). The
    `data_keyword` and `data_label` stamps (from plan) are what sn13 validators
    match on — see rewards/data.py.
    """
    # user (may be None on degraded parse)
    u = getattr(tw, "user", None)
    user_id = str(u.id) if u else None
    username = u.username if u else None
    user_display = u.displayname if u else None
    user_verified = bool((u.verified or u.blue) if u else False)

    # hashtags + cashtags — combined, preserving order. First entry is the label.
    hashtags_raw = getattr(tw, "hashtags", None) or []
    cashtags_raw = getattr(tw, "cashtags", None) or []
    tweet_hashtags: list[str] = []
    for h in hashtags_raw:
        tag = h["text"] if isinstance(h, dict) else str(h)
        tweet_hashtags.append(f"#{tag}" if not tag.startswith("#") else tag)
    for c in cashtags_raw:
        tag = c["text"] if isinstance(c, dict) else str(c)
        tweet_hashtags.append(f"${tag}" if not tag.startswith("$") else tag)

    # media URLs — flatten photos/videos/animated into a single list
    media_urls: list[str] = []
    media = getattr(tw, "media", None)
    if media is not None:
        for p in getattr(media, "photos", []) or []:
            if url := getattr(p, "url", None):
                media_urls.append(url)
        for v in getattr(media, "videos", []) or []:
            # prefer the highest-bitrate variant, fall back to thumb
            variants = sorted(
                getattr(v, "variants", []) or [],
                key=lambda x: getattr(x, "bitrate", 0) or 0,
                reverse=True,
            )
            if variants and getattr(variants[0], "url", None):
                media_urls.append(variants[0].url)
            elif url := getattr(v, "url", None):
                media_urls.append(url)
        for a in getattr(media, "animated", []) or []:
            if url := getattr(a, "url", None):
                media_urls.append(url)

    # reply / quote threading
    in_reply_to_user = getattr(tw, "inReplyToUser", None)
    in_reply_to_user_id = str(in_reply_to_user.id) if in_reply_to_user else None
    in_reply_to_username = in_reply_to_user.username if in_reply_to_user else None
    retweeted = getattr(tw, "retweetedTweet", None)
    quoted = getattr(tw, "quotedTweet", None)

    d = {
        # core identity
        "tweet_id": str(tw.id) if hasattr(tw, "id") else None,
        "url": getattr(tw, "url", None),
        "text": getattr(tw, "rawContent", None) or getattr(tw, "text", None),
        "timestamp": tw.date.isoformat() if getattr(tw, "date", None) else None,

        # user
        "user_id": user_id,
        "username": username,
        "user_display_name": user_display,
        "user_verified": user_verified,
        "user_blue_verified": bool(u.blue) if u else None,
        "user_description": u.rawDescription if u else None,
        "user_location": u.location if u else None,
        "profile_image_url": u.profileImageUrl if u else None,
        "cover_picture_url": u.profileBannerUrl if u else None,
        "user_followers_count": u.followersCount if u else None,
        "user_following_count": u.friendsCount if u else None,

        # tweet metadata
        "language": getattr(tw, "lang", None),
        "tweet_hashtags": tweet_hashtags,
        "media": media_urls or None,
        "conversation_id": str(getattr(tw, "conversationId", "")) or None,
        "in_reply_to_user_id": in_reply_to_user_id,
        "in_reply_to_username": in_reply_to_username,
        "is_reply": bool(in_reply_to_user) or None,
        "is_quote": bool(quoted) or None,
        "quoted_tweet_id": (str(quoted.id) if quoted else None),

        # engagement metrics
        "like_count": getattr(tw, "likeCount", None),
        "retweet_count": getattr(tw, "retweetCount", None),
        "reply_count": getattr(tw, "replyCount", None),
        "quote_count": getattr(tw, "quoteCount", None),
        "bookmark_count": getattr(tw, "bookmarkedCount", None),
        "view_count": getattr(tw, "viewCount", None),

        # bookkeeping
        "scraped_at": datetime.now(timezone.utc).isoformat(),
        "is_retweet": bool(retweeted) or None,

        # job metadata (validator-matching keys)
        "data_keyword": plan.job_keyword,
        "data_label": plan.job_label,
        "_job_id": plan.job_id,
        "_subquery": sub.query,
    }
    return d
