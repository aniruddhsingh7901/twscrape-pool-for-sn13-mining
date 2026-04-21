"""Instrumentation for the twscrape pool.

Exposes:
  - `log`                         structured loguru logger (use .bind(...))
  - `M`                           Prometheus metric handles
  - `start_metrics_server()`      starts /metrics HTTP endpoint if configured
  - `observe_api_call(...)`       helper to record an HTTP call outcome

Label cardinality is kept low on counters/histograms (queue only, not per-account)
so it stays safe at 150-account scale. Gauges may carry per-account state.
"""

from __future__ import annotations

import sys
from contextlib import contextmanager
from time import perf_counter
from typing import Iterator, Literal

from loguru import logger
from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    start_http_server,
)

from .config import settings

# ---------------------------------------------------------------------------
# loguru configuration
# ---------------------------------------------------------------------------

logger.remove()
logger.add(
    sys.stderr,
    level=settings.log_level,
    format=(
        "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> "
        "<level>{level: <8}</level> "
        "<cyan>{name}</cyan> "
        "{extra} "
        "<level>{message}</level>"
    ),
    enqueue=True,  # safe from async contexts
)

log = logger.bind(component="twscrape_pool")


# ---------------------------------------------------------------------------
# Prometheus registry + metrics
# ---------------------------------------------------------------------------

REGISTRY = CollectorRegistry()


class _M:
    # API calls — labelled by queue (GraphQL op) and outcome
    api_calls = Counter(
        "twscrape_api_calls_total",
        "HTTP calls issued through the pool",
        labelnames=("queue", "outcome"),
        registry=REGISTRY,
    )
    api_call_duration = Histogram(
        "twscrape_api_call_duration_seconds",
        "Wall-clock time for a single HTTP call",
        labelnames=("queue",),
        buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60),
        registry=REGISTRY,
    )

    # Tweets yielded to the coordinator
    tweets_yielded = Counter(
        "twscrape_tweets_yielded_total",
        "Tweets produced and handed to the coordinator/storage",
        labelnames=("queue",),
        registry=REGISTRY,
    )

    # Cache
    cache_ops = Counter(
        "twscrape_cache_ops_total",
        "Cache lookups",
        labelnames=("layer", "outcome"),  # layer: hot|cold ; outcome: hit|miss|set
        registry=REGISTRY,
    )

    # Slicer
    slices_issued = Counter(
        "twscrape_slices_issued_total",
        "Slices emitted by the slicer",
        labelnames=("freshness_bucket",),  # last_24h | last_7d | archive
        registry=REGISTRY,
    )
    slices_resized = Counter(
        "twscrape_slices_resized_total",
        "Slice width adjustments after feedback",
        labelnames=("direction",),  # subdivide | merge
        registry=REGISTRY,
    )
    slice_result_size = Histogram(
        "twscrape_slice_result_size",
        "Tweets returned per slice",
        buckets=(50, 100, 250, 500, 1000, 1500, 2000, 3000),
        registry=REGISTRY,
    )

    # Accounts — snapshot gauges maintained by pool
    accounts_active = Gauge(
        "twscrape_accounts_active",
        "Accounts currently marked active",
        registry=REGISTRY,
    )
    accounts_inactive = Gauge(
        "twscrape_accounts_inactive",
        "Accounts currently marked inactive (banned / failed)",
        registry=REGISTRY,
    )
    accounts_banned_total = Counter(
        "twscrape_accounts_banned_total",
        "Accounts transitioned to inactive",
        labelnames=("reason",),  # e.g. code_88, code_326, code_32, 403
        registry=REGISTRY,
    )

    # Proxies
    proxies_healthy = Gauge(
        "twscrape_proxies_healthy",
        "Proxies currently healthy",
        registry=REGISTRY,
    )
    proxies_unhealthy = Gauge(
        "twscrape_proxies_unhealthy",
        "Proxies currently unhealthy",
        registry=REGISTRY,
    )

    # Rate limiter
    rate_limit_waits = Counter(
        "twscrape_rate_limit_waits_total",
        "Times the token bucket blocked a call before issue",
        labelnames=("queue",),
        registry=REGISTRY,
    )
    rate_limit_wait_seconds = Histogram(
        "twscrape_rate_limit_wait_seconds",
        "Time spent waiting for a token",
        labelnames=("queue",),
        buckets=(0.05, 0.1, 0.5, 1, 5, 15, 60, 300),
        registry=REGISTRY,
    )

    # Workers / queue depth
    workers_in_flight = Gauge(
        "twscrape_workers_in_flight",
        "Workers currently executing a request",
        registry=REGISTRY,
    )
    dispatch_queue_depth = Gauge(
        "twscrape_dispatch_queue_depth",
        "Pending slices waiting for a worker",
        registry=REGISTRY,
    )


M = _M


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

ApiOutcome = Literal["success", "rate_limited", "banned", "error", "cached"]


@contextmanager
def observe_api_call(queue: str) -> Iterator[dict]:
    """Measure duration + record outcome for a single HTTP call.

    Usage:
        with observe_api_call("SearchTimeline") as span:
            rep = await client.get(...)
            span["outcome"] = "success"   # or "rate_limited", "banned", ...
    """
    span: dict = {"outcome": "error"}
    t0 = perf_counter()
    try:
        yield span
    finally:
        dt = perf_counter() - t0
        M.api_call_duration.labels(queue=queue).observe(dt)
        M.api_calls.labels(queue=queue, outcome=span["outcome"]).inc()


def start_metrics_server() -> None:
    """Start Prometheus /metrics HTTP endpoint if configured, else no-op."""
    if settings.metrics_port <= 0:
        log.info("metrics server disabled (TWSCRAPE_METRICS_PORT=0)")
        return
    start_http_server(settings.metrics_port, registry=REGISTRY)
    log.info(f"metrics server listening on :{settings.metrics_port}/metrics")
