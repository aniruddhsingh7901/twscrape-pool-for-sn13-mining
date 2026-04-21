"""Adaptive query slicer: DD-job -> QueryPlan with 4-axis decomposition.

Honors the authoritative sn13 match rule (vali_utils/s3_utils.py):
    label   -> tweet_hashtags contains the normalized hashtag (case-insensitive)
    keyword -> tweet.text.lower() contains keyword.lower() as a substring
    time    -> tweet.datetime is within [post_start, post_end]

Because the keyword match is SUBSTRING (not token-exact), we do NOT need
synonym/stem expansion — X's own search handles tokenization, and any tweet
returned by a looser search will still pass the validator's substring check.

Four canonical query shapes (see conversation):
    A. label only              "#<label-normalized>"
    B. single-word keyword     "<keyword>"
    C. phrase keyword          '"<keyword>"' (quoted)
    D. both set                "#<label> <keyword>"  (space = AND)

On top of the core query, we fan out on three axes:
    - time       (slice [since, until] into windows)
    - language   (lang:en, lang:es, lang:ja, lang:pt, + unrestricted)
    - filter     (filter:media, -filter:media, unrestricted)

And adaptively re-tune slice_width_min based on previous run's result counts
(slice_memo in cache.py).

Output: QueryPlan(job_id, subqueries=[SubQuery(...)], target_limit)

Modes:
    plan_dd_job(job)       -> full fanout for the DD-style job (exhaustive)
    plan_on_demand(req)    -> latency-optimized ≤3 subqueries for OD synapse
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Iterable

from .cache import Cache
from .config import settings
from .metrics import M, log

X_DATE_FMT = "%Y-%m-%d_%H:%M:%S_UTC"

# Default fanout sets — tunable by caller or via env later. Empty-string variants
# = unrestricted (no filter). "" as lang means we don't pin a language.
DEFAULT_LANGS: tuple[str | None, ...] = (None, "en", "es", "ja", "pt")
DEFAULT_FILTERS: tuple[str | None, ...] = (None, "filter:media", "-filter:media")


@dataclass
class SubQuery:
    query: str                   # ready-to-send X search string
    since: datetime
    until: datetime
    lang: str | None
    filter_tag: str | None
    freshness_bucket: str        # "last_24h" | "last_7d" | "archive"
    priority: float              # higher = scrape first
    # carry-through for dispatcher + post-match bookkeeping
    core_query: str              # what we'd use as the slice_memo key
    job_id: str


@dataclass
class QueryPlan:
    job_id: str
    job_keyword: str | None
    job_label: str | None
    subqueries: list[SubQuery]
    target_limit: int | None          # None = exhaustive
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


# ---------------------------------------------------------------------------
# Canonical query construction (cases A/B/C/D)
# ---------------------------------------------------------------------------

def _normalize_label(label: str) -> str:
    """#CostOfLiving -> '#costofliving' (match what validator computes)."""
    return "#" + label.lstrip("#").lower()


def build_core_query(keyword: str | None, label: str | None) -> str:
    """Case A/B/C/D canonical core query (no time/lang/filter yet)."""
    parts: list[str] = []
    if label:
        parts.append(_normalize_label(label))
    if keyword:
        k = keyword.strip()
        if " " in k:
            parts.append(f'"{k}"')           # case C: quoted phrase
        else:
            parts.append(k)                   # case B: plain term
    return " ".join(parts)


def compose_query(
    core: str, since: datetime, until: datetime,
    lang: str | None, filter_tag: str | None,
) -> str:
    parts = [core]
    parts.append(f"since:{since.astimezone(timezone.utc).strftime(X_DATE_FMT)}")
    parts.append(f"until:{until.astimezone(timezone.utc).strftime(X_DATE_FMT)}")
    if lang:
        parts.append(f"lang:{lang}")
    if filter_tag:
        parts.append(filter_tag)
    return " ".join(parts)


# ---------------------------------------------------------------------------
# Freshness bucketing + priority
# ---------------------------------------------------------------------------

def _freshness_bucket(slice_mid: datetime, reference: datetime) -> str:
    """Freshness relative to a reference point (typically the job window's end).

    This prioritizes scrape order: the newest slices within a job window are
    'last_24h', the next 7 days are 'last_7d', older is 'archive'. Wall-clock
    age doesn't matter for scrape ORDER — we always want newest-first within a
    given window because older tweets have higher deletion risk and because
    validators' freshness reward curve applies to the data's absolute age
    (measured by the validator, not our slicer).
    """
    age_s = (reference - slice_mid).total_seconds()
    if age_s < 24 * 3600:
        return "last_24h"
    if age_s < 7 * 24 * 3600:
        return "last_7d"
    return "archive"


def _priority_for(bucket: str) -> float:
    return {
        "last_24h": settings.freshness_last_24h_weight,
        "last_7d":  settings.freshness_last_7d_weight,
        "archive":  settings.freshness_archive_weight,
    }[bucket]


# ---------------------------------------------------------------------------
# Time slicing with adaptive width
# ---------------------------------------------------------------------------

def _default_slice_width_min(bucket: str) -> int:
    return (
        settings.slice_width_fresh_min if bucket != "archive"
        else settings.slice_width_archive_min
    )


async def _resolve_slice_width(
    cache: Cache | None, core_query: str, lang: str | None,
    filter_tag: str | None, default_min: int,
) -> int:
    """Consult slice_memo — subdivide if last run hit cap, merge if tiny."""
    if cache is None:
        return default_min
    d = await cache.get_slice(core_query, lang, filter_tag)
    if d is None:
        return default_min
    # at_cap last time -> halve the slice width (down to 1 min)
    if d.at_cap:
        return max(1, d.slice_width_min // 2)
    # very sparse last time -> double (up to 24 hrs)
    cap = settings.slice_target_results
    if d.last_count < max(50, cap // 20):
        return min(60 * 24, d.slice_width_min * 2)
    return d.slice_width_min


def _time_slices(
    since: datetime, until: datetime, width_min: int,
) -> Iterable[tuple[datetime, datetime]]:
    cur = since
    step = timedelta(minutes=width_min)
    while cur < until:
        nxt = min(cur + step, until)
        yield (cur, nxt)
        cur = nxt


# ---------------------------------------------------------------------------
# Plan builders
# ---------------------------------------------------------------------------

class Slicer:
    def __init__(self, cache: Cache | None = None,
                 langs: tuple[str | None, ...] = DEFAULT_LANGS,
                 filters: tuple[str | None, ...] = DEFAULT_FILTERS):
        self.cache = cache
        self.langs = langs
        self.filters = filters

    # ---- feedback (dispatcher calls after each subquery) ----

    async def record_result(
        self, sub: SubQuery, returned_count: int, cap_estimate: int | None = None,
    ) -> None:
        """Called by dispatcher after a subquery completes. Updates slice_memo."""
        cap = cap_estimate or settings.slice_target_results
        at_cap = returned_count >= int(cap * 0.80)
        width_min = int((sub.until - sub.since).total_seconds() // 60) or 1
        M.slice_result_size.observe(returned_count)
        if self.cache is not None:
            await self.cache.set_slice(
                sub.core_query, sub.lang, sub.filter_tag, width_min,
                returned_count, at_cap,
            )
        if at_cap:
            M.slices_resized.labels(direction="subdivide").inc()
        elif returned_count < max(50, settings.slice_target_results // 20):
            M.slices_resized.labels(direction="merge").inc()

    # ---- DD-mode plan: exhaustive ----

    async def plan_dd_job(
        self,
        job_id: str,
        keyword: str | None,
        label: str | None,
        post_start: datetime,
        post_end: datetime,
    ) -> QueryPlan:
        """Build the full subquery plan for one DD-style job."""
        core = build_core_query(keyword, label)
        if not core:
            raise ValueError(f"job {job_id}: keyword and label both empty")

        subqueries: list[SubQuery] = []
        # freshness is measured RELATIVE TO THE JOB'S WINDOW END so newest
        # slices within the window always scrape first, regardless of the
        # window's wall-clock age. (Validators apply their own freshness curve
        # to absolute age at submission time; our concern here is scrape order.)
        fresh_reference = post_end

        # Default width: start conservative (archive default = 60 min). The
        # adaptive memo subdivides on the next run if any slice hit cap, so a
        # conservative start minimizes wasted calls on first pass.
        representative_default = _default_slice_width_min("archive")

        for lang in self.langs:
            for filter_tag in self.filters:
                width_min = await _resolve_slice_width(
                    self.cache, core, lang, filter_tag, representative_default,
                )

                for (s, u) in _time_slices(post_start, post_end, width_min):
                    bucket = _freshness_bucket((s + (u - s) / 2), fresh_reference)
                    pr = _priority_for(bucket)
                    q = compose_query(core, s, u, lang, filter_tag)
                    subqueries.append(SubQuery(
                        query=q, since=s, until=u,
                        lang=lang, filter_tag=filter_tag,
                        freshness_bucket=bucket, priority=pr,
                        core_query=core, job_id=job_id,
                    ))
                    M.slices_issued.labels(freshness_bucket=bucket).inc()

        # priority-order: fresh first, then archive. Within each bucket,
        # keep chronological (newest first) so we surface recent data fast.
        subqueries.sort(key=lambda x: (-x.priority, -x.since.timestamp()))

        log.info(
            f"plan_dd_job {job_id}: core={core!r} "
            f"window={post_start.date()}..{post_end.date()} "
            f"subqueries={len(subqueries)} "
            f"(langs={len(self.langs)} filters={len(self.filters)})"
        )
        return QueryPlan(
            job_id=job_id,
            job_keyword=keyword,
            job_label=label,
            subqueries=subqueries,
            target_limit=None,  # exhaustive
        )

    # ---- OD-mode plan: latency-optimized, ≤ 3 subqueries ----

    async def plan_on_demand(
        self,
        usernames: list[str] | None,
        keywords: list[str] | None,
        url: str | None,
        keyword_mode: str,          # "all" or "any"
        start_datetime: datetime | None,
        end_datetime: datetime | None,
        limit: int,
    ) -> QueryPlan:
        """Latency-optimized plan for validator-pushed OnDemandRequest."""
        now = datetime.now(timezone.utc)
        start = start_datetime or (now - timedelta(days=1))
        end = end_datetime or now
        job_id = "on_demand"

        # URL mode bypasses search entirely — caller must route to tweet_details
        if url:
            core = f"url:{url}"  # signal to dispatcher; not a real X operator
            sq = SubQuery(
                query=url, since=start, until=end,
                lang=None, filter_tag=None,
                # single sub; freshness bucket is last_24h by definition (slice is just "end")
                freshness_bucket="last_24h", priority=1.0,
                core_query=core, job_id=job_id,
            )
            return QueryPlan(job_id, None, None, [sq], target_limit=limit)

        # Compose OnDemand core from usernames + keywords
        parts: list[str] = []
        if usernames:
            parts.append("(" + " OR ".join(f"from:{u.removeprefix('@')}" for u in usernames) + ")")
        if keywords:
            terms = [f'"{k}"' if " " in k else k for k in keywords]
            joiner = " AND " if keyword_mode == "all" else " OR "
            parts.append("(" + joiner.join(terms) + ")")
        core = " ".join(parts)
        if not core:
            raise ValueError("on_demand: must provide at least one of usernames / keywords / url")

        # Decide fanout based on limit — more subs = better recall but more latency.
        # - limit <= 200: 1 sub, no lang fanout (fastest)
        # - limit <= 800: 2 subs  (add lang:en shadow)
        # - limit >  800: 4 subs  (+ filter:media shadow)
        if limit <= 200:
            lang_choices = (None,)
            filter_choices = (None,)
        elif limit <= 800:
            lang_choices = (None, "en")
            filter_choices = (None,)
        else:
            lang_choices = (None, "en")
            filter_choices = (None, "filter:media")

        # OD is a single time window; freshness is measured relative to `end`
        subqueries: list[SubQuery] = []
        for lang in lang_choices:
            for ft in filter_choices:
                bucket = _freshness_bucket(start + (end - start) / 2, end)
                subqueries.append(SubQuery(
                    query=compose_query(core, start, end, lang, ft),
                    since=start, until=end, lang=lang, filter_tag=ft,
                    freshness_bucket=bucket, priority=_priority_for(bucket),
                    core_query=core, job_id=job_id,
                ))

        log.info(
            f"plan_on_demand: core={core!r} limit={limit} subqueries={len(subqueries)}"
        )
        return QueryPlan(job_id, keywords[0] if keywords else None, None,
                         subqueries, target_limit=limit)
