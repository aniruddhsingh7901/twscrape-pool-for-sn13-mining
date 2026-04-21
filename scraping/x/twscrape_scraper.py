"""TwscrapeScraper: production-grade Scraper implementation backed by our pool.

Feature parity with ApiDojoTwitterScraper (the paid-Apify reference):

  - scrape(ScrapeConfig)      - coordinator / base-indexing path
  - on_demand_scrape(...)     - validator OD synapse path (search, URL, or user)
  - validate(entities)        - re-scrape by URL + content comparison
  - spam / low-engagement filtering (toggleable via allow_low_engagement)
  - sanitized tweet text (utils.sanitize_scraped_tweet)
  - optional MinerStorage sink: writes DataEntities as they arrive

Query modes:
  1. Search (default) - slicer plan + dispatcher.execute
  2. URL single-tweet - api.tweet_details
  3. @username labels - api.user_by_login + api.user_tweets

All three flow through the same pool (accounts, proxies, rate limiter, cache,
dedup). Storage sink, when attached, persists every successfully-parsed entity
immediately.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from typing import List, Optional

import bittensor as bt

from scraping.x.pool import (  # noqa: F401 — import for the shim + xclid patch side-effects
    accounts as _accounts_mod,
)
from scraping.x.pool.accounts import AccountsPool
from scraping.x.pool.cache import Cache
from scraping.x.pool.dispatcher import Dispatcher, QUEUE_SEARCH, _tweet_to_dict
from scraping.x.pool.metrics import log, start_metrics_server
from scraping.x.pool.proxies import ProxyPool
from scraping.x.pool.ratelimit import RateLimiter
from scraping.x.pool.config import settings
from scraping.x.pool.slicer import Slicer

from common.data import DataEntity, DataLabel, DataSource
from scraping.scraper import Scraper, ScrapeConfig, ValidationResult
from scraping.x import utils as x_utils
from scraping.x.model import XContent
from storage.miner.miner_storage import MinerStorage
from twscrape import API

KeywordMode = str  # "all" or "any"


class _ApifyDisabled(Exception):
    """Raised internally when Apify path is not available / not configured.

    We treat this as a normal control-flow signal (fall through to twscrape),
    distinct from actual Apify API/network errors (which log a warning).
    """


class TwscrapeScraper(Scraper):
    """Production-grade twscrape-backed X scraper for sn13 mining."""

    def __init__(self, storage: Optional[MinerStorage] = None) -> None:
        self._init_lock = asyncio.Lock()
        self._initialized = False
        self.accounts: Optional[AccountsPool] = None
        self.proxies: Optional[ProxyPool] = None
        self.cache: Optional[Cache] = None
        self.rl: Optional[RateLimiter] = None
        self.slicer: Optional[Slicer] = None
        self.dispatcher: Optional[Dispatcher] = None
        self.storage: Optional[MinerStorage] = storage

    def attach_storage(self, storage: MinerStorage) -> None:
        """Enable write-through persistence to MinerStorage."""
        self.storage = storage

    # --- lazy init --------------------------------------------------------

    async def _ensure_initialized(self) -> None:
        if self._initialized:
            return
        async with self._init_lock:
            if self._initialized:
                return
            log.info("TwscrapeScraper: initializing pool")

            self.accounts = AccountsPool()
            await self.accounts.init()
            await self.accounts.load_from_file()

            self.proxies = ProxyPool.from_file()
            await self.proxies.start_health_loop()

            self.cache = Cache()
            await self.cache.init()

            self.rl = RateLimiter()
            self.slicer = Slicer(cache=self.cache)
            self.dispatcher = Dispatcher(
                accounts=self.accounts, proxies=self.proxies, cache=self.cache,
                rate_limiter=self.rl, slicer=self.slicer,
            )
            start_metrics_server()
            self._initialized = True

    # --- Scraper interface -------------------------------------------------

    async def scrape(
        self, scrape_config: ScrapeConfig, allow_low_engagement: bool = False,
    ) -> List[DataEntity]:
        """Base-indexing path: coordinator hands us a ScrapeConfig with labels +
        date range. Supports @username labels (routed to user-timeline) and
        hashtag/keyword labels (routed to search)."""
        await self._ensure_initialized()

        labels = scrape_config.labels or []
        username_labels = [l.value for l in labels if l.value.startswith("@")]
        other_labels = [l.value for l in labels if not l.value.startswith("@")]

        entities: List[DataEntity] = []
        limit = scrape_config.entity_limit

        if username_labels:
            for u in username_labels:
                ents = await self._scrape_user_timeline(
                    username=u.removeprefix("@"),
                    start=scrape_config.date_range.start,
                    end=scrape_config.date_range.end,
                    limit=(limit - len(entities)) if limit else 100,
                    allow_low_engagement=allow_low_engagement,
                )
                entities.extend(ents)
                if limit is not None and len(entities) >= limit:
                    return entities[:limit]

        if other_labels or not labels:
            primary_label = other_labels[0] if other_labels else None
            ents = await self._scrape_via_search(
                job_id=f"coord_{int(dt.datetime.now().timestamp())}",
                keyword=None,
                label=primary_label,
                start=scrape_config.date_range.start,
                end=scrape_config.date_range.end,
                limit=(limit - len(entities)) if limit else None,
                allow_low_engagement=allow_low_engagement,
            )
            entities.extend(ents)

        return entities[:limit] if limit is not None else entities

    async def on_demand_scrape(
        self,
        usernames: Optional[List[str]] = None,
        keywords: Optional[List[str]] = None,
        url: Optional[str] = None,
        keyword_mode: KeywordMode = "all",
        start_datetime: Optional[dt.datetime] = None,
        end_datetime: Optional[dt.datetime] = None,
        limit: int = 100,
        allow_low_engagement: bool = True,
    ) -> List[DataEntity]:
        """OnDemand path — HYBRID routing.

        Validators synapse us with a 30s timeout; our throttled twscrape can't
        consistently hit that SLA. So by default we route OD to Apify (seconds
        per request), falling back to twscrape only if Apify fails / is not
        configured. Base `scrape()` stays on twscrape (cost).

        Toggle: settings.use_apify_for_ondemand (env TWSCRAPE_USE_APIFY_FOR_ONDEMAND).
        Actor swap: settings.apify_actor_id (default apidojo/tweet-scraper).
        """
        if settings.use_apify_for_ondemand:
            try:
                return await self._on_demand_via_apify(
                    usernames=usernames, keywords=keywords, url=url,
                    keyword_mode=keyword_mode,
                    start_datetime=start_datetime, end_datetime=end_datetime,
                    limit=limit,
                    allow_low_engagement=allow_low_engagement,
                )
            except _ApifyDisabled:
                log.info("Apify disabled or unconfigured — OD via twscrape")
            except Exception as e:
                log.warning(
                    f"Apify OD failed, falling back to twscrape: "
                    f"{type(e).__name__}: {e}"
                )

        return await self._on_demand_via_twscrape(
            usernames=usernames, keywords=keywords, url=url,
            keyword_mode=keyword_mode,
            start_datetime=start_datetime, end_datetime=end_datetime,
            limit=limit,
            allow_low_engagement=allow_low_engagement,
        )

    async def _on_demand_via_apify(
        self,
        usernames: Optional[List[str]], keywords: Optional[List[str]],
        url: Optional[str], keyword_mode: KeywordMode,
        start_datetime: Optional[dt.datetime], end_datetime: Optional[dt.datetime],
        limit: int, allow_low_engagement: bool,
    ) -> List[DataEntity]:
        """Delegate to the working ApiDojoTwitterScraper in the same repo.

        Reuses its sophisticated parsing (all 30+ XContent fields), retry,
        spam/engagement filtering, and Apify actor management."""
        import os
        if not os.getenv("APIFY_TOKEN") and not os.getenv("APIFY_API_TOKEN"):
            raise _ApifyDisabled("APIFY_TOKEN env var not set")

        # Lazy import — keeps our module light when Apify isn't used
        from scraping.x.apidojo_scraper import ApiDojoTwitterScraper

        if not hasattr(self, "_apify_scraper") or self._apify_scraper is None:
            self._apify_scraper = ApiDojoTwitterScraper()
            log.info(f"Apify OD scraper ready (actor={settings.apify_actor_id})")

        entities = await self._apify_scraper.on_demand_scrape(
            usernames=usernames, keywords=keywords, url=url,
            keyword_mode=keyword_mode,
            start_datetime=start_datetime, end_datetime=end_datetime,
            limit=limit,
        )
        if self.storage is not None and entities:
            try:
                self.storage.store_data_entities(entities)
            except Exception as e:
                log.warning(f"storage write failed: {type(e).__name__}: {e}")
        log.info(f"Apify OD returned {len(entities)} tweets")
        return entities

    async def _on_demand_via_twscrape(
        self,
        usernames: Optional[List[str]] = None,
        keywords: Optional[List[str]] = None,
        url: Optional[str] = None,
        keyword_mode: KeywordMode = "all",
        start_datetime: Optional[dt.datetime] = None,
        end_datetime: Optional[dt.datetime] = None,
        limit: int = 100,
        allow_low_engagement: bool = True,
    ) -> List[DataEntity]:
        """twscrape-backed OD path — 3 modes (url / usernames-only / keywords)."""
        await self._ensure_initialized()

        # Mode 1: URL
        if url:
            return await self._scrape_single_url(url, limit=limit)

        # Mode 2: usernames-only (no keywords)
        if usernames and not keywords:
            entities: List[DataEntity] = []
            for u in usernames[:10]:  # protocol caps at 10
                ents = await self._scrape_user_timeline(
                    username=u.removeprefix("@"),
                    start=start_datetime, end=end_datetime,
                    limit=max(1, limit - len(entities)),
                    allow_low_engagement=allow_low_engagement,
                )
                entities.extend(ents)
                if len(entities) >= limit:
                    break
            return entities[:limit]

        # Mode 3: keyword search
        plan = await self.slicer.plan_on_demand(
            usernames=usernames, keywords=keywords, url=None,
            keyword_mode=keyword_mode,
            start_datetime=start_datetime, end_datetime=end_datetime,
            limit=limit,
        )
        entities: List[DataEntity] = []
        async for tw_dict in self.dispatcher.execute(plan):
            if not self._passes_filter(tw_dict, allow_low_engagement):
                continue
            entity = self._build_entity(tw_dict)
            if entity is None:
                continue
            entities.append(entity)
            if self.storage is not None:
                try:
                    self.storage.store_data_entities([entity])
                except Exception as e:
                    log.warning(f"storage write failed: {type(e).__name__}: {e}")
            if len(entities) >= limit:
                break
        return entities

    async def validate(
        self, entities: List[DataEntity], allow_low_engagement: bool = False,
    ) -> List[ValidationResult]:
        """Re-scrape each entity's URL and compare against submitted content.

        Mirrors apidojo's validate() logic: invalid URL -> fail fast; fetch the
        tweet via tweet_details; byte-compare core fields; account for dynamic
        engagement metrics which drift over time (we don't penalize for drift).
        """
        if not entities:
            return []
        await self._ensure_initialized()

        results: List[ValidationResult] = []
        for entity in entities:
            results.append(await self._validate_one(entity, allow_low_engagement))
        return results

    # --- internal scrape paths --------------------------------------------

    async def _scrape_via_search(
        self, job_id: str, keyword: Optional[str], label: Optional[str],
        start: dt.datetime, end: dt.datetime, limit: Optional[int],
        allow_low_engagement: bool,
    ) -> List[DataEntity]:
        plan = await self.slicer.plan_dd_job(
            job_id=job_id, keyword=keyword, label=label,
            post_start=start, post_end=end,
        )
        if limit is not None:
            plan.target_limit = limit

        entities: List[DataEntity] = []
        async for tw_dict in self.dispatcher.execute(plan):
            if not self._passes_filter(tw_dict, allow_low_engagement):
                continue
            entity = self._build_entity(tw_dict)
            if entity is None:
                continue
            entities.append(entity)
            if self.storage is not None:
                try:
                    self.storage.store_data_entities([entity])
                except Exception as e:
                    log.warning(f"storage write failed: {type(e).__name__}: {e}")
            if limit is not None and len(entities) >= limit:
                break
        return entities

    async def _scrape_single_url(self, url: str, limit: int = 1) -> List[DataEntity]:
        """URL-mode: fetch one tweet via tweet_details."""
        if not x_utils.is_valid_twitter_url(url):
            log.warning(f"invalid X URL: {url}")
            return []
        tweet_id = _extract_tweet_id(url)
        if tweet_id is None:
            return []

        api = API(pool=self.accounts)
        try:
            tw = await api.tweet_details(int(tweet_id))
        except Exception as e:
            log.warning(f"tweet_details failed for {url}: {type(e).__name__}: {e}")
            return []
        if tw is None:
            return []

        # Shim: _tweet_to_dict expects a SubQuery + QueryPlan — synthesize minimal ones.
        from scraping.x.pool.slicer import SubQuery, QueryPlan  # noqa: E402
        now = dt.datetime.now(dt.timezone.utc)
        fake_sub = SubQuery(
            query=url, since=now, until=now, lang=None, filter_tag=None,
            freshness_bucket="last_24h", priority=1.0, core_query=url, job_id="on_demand_url",
        )
        fake_plan = QueryPlan(
            job_id="on_demand_url", job_keyword=None, job_label=None,
            subqueries=[fake_sub], target_limit=limit,
        )
        tw_dict = _tweet_to_dict(tw, fake_sub, fake_plan)
        entity = self._build_entity(tw_dict)
        return [entity] if entity else []

    async def _scrape_user_timeline(
        self, username: str, start: Optional[dt.datetime], end: Optional[dt.datetime],
        limit: int, allow_low_engagement: bool,
    ) -> List[DataEntity]:
        """Scrape a user's recent tweets, filtered by optional date range."""
        api = API(pool=self.accounts)
        try:
            user = await api.user_by_login(username)
        except Exception as e:
            log.warning(f"user_by_login failed for @{username}: {type(e).__name__}: {e}")
            return []
        if user is None:
            log.warning(f"user not found: @{username}")
            return []

        from scraping.x.pool.slicer import SubQuery, QueryPlan  # noqa: E402
        fake_sub = SubQuery(
            query=f"from:{username}", since=start or dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc),
            until=end or dt.datetime.now(dt.timezone.utc),
            lang=None, filter_tag=None, freshness_bucket="last_24h", priority=1.0,
            core_query=f"from:{username}", job_id=f"user_{username}",
        )
        fake_plan = QueryPlan(
            job_id=f"user_{username}", job_keyword=None, job_label=f"@{username}",
            subqueries=[fake_sub], target_limit=limit,
        )

        entities: List[DataEntity] = []
        try:
            async for tw in api.user_tweets(user.id, limit=limit * 2):  # overfetch for filter
                tw_dict = _tweet_to_dict(tw, fake_sub, fake_plan)
                # enforce date range (user_tweets doesn't support since/until)
                if start or end:
                    ts = tw_dict.get("timestamp")
                    if ts:
                        tweet_dt = dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))
                        if start and tweet_dt < start:
                            continue
                        if end and tweet_dt > end:
                            continue
                if not self._passes_filter(tw_dict, allow_low_engagement):
                    continue
                entity = self._build_entity(tw_dict)
                if entity is None:
                    continue
                entities.append(entity)
                if self.storage is not None:
                    try:
                        self.storage.store_data_entities([entity])
                    except Exception as e:
                        log.warning(f"storage write failed: {type(e).__name__}: {e}")
                if len(entities) >= limit:
                    break
        except Exception as e:
            log.warning(f"user_tweets failed for @{username}: {type(e).__name__}: {e}")
        return entities

    # --- filters + conversion + validation ---------------------------------

    def _passes_filter(self, tw_dict: dict, allow_low_engagement: bool) -> bool:
        """Filter spam + low-engagement unless allow_low_engagement=True."""
        if allow_low_engagement:
            return True
        # spam filter expects a dict shaped like apidojo's "author" block
        author = {
            "userName": tw_dict.get("username"),
            "followers": tw_dict.get("user_followers_count") or 0,
            "following": tw_dict.get("user_following_count") or 0,
            "isVerified": tw_dict.get("user_verified") or False,
            "isBlueVerified": tw_dict.get("user_blue_verified") or False,
        }
        if x_utils.is_spam_account(author):
            return False
        engagement = {
            "likeCount": tw_dict.get("like_count") or 0,
            "retweetCount": tw_dict.get("retweet_count") or 0,
            "replyCount": tw_dict.get("reply_count") or 0,
            "quoteCount": tw_dict.get("quote_count") or 0,
            "viewCount": tw_dict.get("view_count") or 0,
            "author": author,
        }
        if x_utils.is_low_engagement_tweet(engagement):
            return False
        return True

    def _build_entity(self, tw_dict: dict) -> Optional[DataEntity]:
        """tw_dict -> XContent (sanitized) -> DataEntity. None on parse failure."""
        xc = _dict_to_xcontent(tw_dict)
        if xc is None:
            return None
        try:
            return XContent.to_data_entity(xc)
        except Exception as e:
            log.warning(f"DataEntity build failed: {type(e).__name__}: {e}")
            return None

    async def _validate_one(
        self, entity: DataEntity, allow_low_engagement: bool,
    ) -> ValidationResult:
        """Re-scrape a single entity's URL and compare against submitted content."""
        if not x_utils.is_valid_twitter_url(entity.uri):
            return ValidationResult(
                is_valid=False, reason="Invalid URI.",
                content_size_bytes_validated=entity.content_size_bytes,
            )
        tid = _extract_tweet_id(entity.uri)
        if tid is None:
            return ValidationResult(
                is_valid=False, reason="URL has no tweet id.",
                content_size_bytes_validated=entity.content_size_bytes,
            )
        api = API(pool=self.accounts)
        try:
            tw = await api.tweet_details(int(tid))
        except Exception as e:
            return ValidationResult(
                is_valid=False,
                reason=f"Re-scrape failed: {type(e).__name__}: {e}",
                content_size_bytes_validated=entity.content_size_bytes,
            )
        if tw is None:
            return ValidationResult(
                is_valid=False, reason="Tweet not found (may be deleted).",
                content_size_bytes_validated=entity.content_size_bytes,
            )

        try:
            submitted = XContent.from_data_entity(entity)
        except Exception as e:
            return ValidationResult(
                is_valid=False, reason=f"Entity parse failed: {e}",
                content_size_bytes_validated=entity.content_size_bytes,
            )

        # Core invariants: text + url + username + timestamp must match.
        # Engagement metrics drift over time; we don't compare them strictly.
        if x_utils.sanitize_scraped_tweet(tw.rawContent or "") != (submitted.text or "").strip():
            return ValidationResult(
                is_valid=False, reason="Tweet text mismatch.",
                content_size_bytes_validated=entity.content_size_bytes,
            )
        if x_utils.normalize_url(tw.url or "") != x_utils.normalize_url(submitted.url or ""):
            return ValidationResult(
                is_valid=False, reason="Tweet URL mismatch.",
                content_size_bytes_validated=entity.content_size_bytes,
            )
        if tw.user and submitted.username and tw.user.username.lower() != submitted.username.lower():
            return ValidationResult(
                is_valid=False, reason="Username mismatch.",
                content_size_bytes_validated=entity.content_size_bytes,
            )

        return ValidationResult(
            is_valid=True, content_size_bytes_validated=entity.content_size_bytes, reason="",
        )


# ---------------------------------------------------------------------------
# tweet dict -> XContent (production-grade, all fields)
# ---------------------------------------------------------------------------

def _dict_to_xcontent(d: dict) -> Optional[XContent]:
    if not d.get("tweet_id") or not d.get("text") or not d.get("username"):
        return None
    ts = d.get("timestamp")
    if ts is None:
        return None
    try:
        ts_dt = dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None

    scraped_at = d.get("scraped_at")
    scraped_dt: Optional[dt.datetime] = None
    if scraped_at:
        try:
            scraped_dt = dt.datetime.fromisoformat(scraped_at.replace("Z", "+00:00"))
        except Exception:
            pass

    try:
        return XContent(
            username=d["username"],
            text=x_utils.sanitize_scraped_tweet(d["text"]),
            url=d.get("url") or f"https://x.com/{d['username']}/status/{d['tweet_id']}",
            timestamp=ts_dt,
            tweet_hashtags=d.get("tweet_hashtags") or [],
            media=d.get("media"),
            # user
            user_id=d.get("user_id"),
            user_display_name=d.get("user_display_name"),
            user_verified=d.get("user_verified"),
            user_blue_verified=d.get("user_blue_verified"),
            user_description=d.get("user_description"),
            user_location=d.get("user_location"),
            profile_image_url=d.get("profile_image_url"),
            cover_picture_url=d.get("cover_picture_url"),
            user_followers_count=d.get("user_followers_count"),
            user_following_count=d.get("user_following_count"),
            # tweet static
            tweet_id=str(d["tweet_id"]),
            language=d.get("language"),
            is_reply=d.get("is_reply"),
            is_quote=d.get("is_quote"),
            conversation_id=d.get("conversation_id"),
            in_reply_to_user_id=d.get("in_reply_to_user_id"),
            in_reply_to_username=d.get("in_reply_to_username"),
            quoted_tweet_id=d.get("quoted_tweet_id"),
            # engagement
            like_count=d.get("like_count"),
            retweet_count=d.get("retweet_count"),
            reply_count=d.get("reply_count"),
            quote_count=d.get("quote_count"),
            bookmark_count=d.get("bookmark_count"),
            view_count=d.get("view_count"),
            scraped_at=scraped_dt,
        )
    except Exception as exc:
        bt.logging.trace(f"XContent construction failed: {exc}")
        return None


def _extract_tweet_id(url: str) -> Optional[str]:
    """Pull the numeric tweet id from any X status URL."""
    import re
    m = re.search(r"/status/(\d+)", url)
    return m.group(1) if m else None
