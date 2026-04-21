"""Typed, env-driven configuration for the twscrape pool.

All tunables live here. Import `settings` anywhere; it's a cached singleton.
Override via:
  1. `.env` file at data-universe root, OR
  2. `.env` file at scraping/x/pool/, OR
  3. Process environment (takes precedence over .env files).

Phase 1 defaults target 1M tweets/day with 20 accounts + 20 proxies.
Scale to Phase 3 (10M/day) by increasing:
  - TWSCRAPE_EXPECTED_ACCOUNT_COUNT  (20 -> 150)
  - TWSCRAPE_MAX_CONCURRENT_WORKERS  (15 -> 100)
No other code changes required; the slicer auto-adapts.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# data-universe/scraping/x/pool/config.py -> data-universe/
DATA_UNIVERSE_ROOT = Path(__file__).resolve().parents[3]


class TwscrapeConfig(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=(
            DATA_UNIVERSE_ROOT / ".env",
            DATA_UNIVERSE_ROOT / "scraping" / "x" / "pool" / ".env",
        ),
        env_file_encoding="utf-8",
        env_prefix="TWSCRAPE_",
        extra="ignore",
        case_sensitive=False,
    )

    # -------- file paths (relative -> resolved against DATA_UNIVERSE_ROOT) --------
    accounts_file: Path = Path("secrets/accounts.txt")
    proxies_file: Path = Path("secrets/proxies.txt")
    accounts_db: Path = Path("data/twscrape_accounts.db")
    cache_db: Path = Path("data/twscrape_cache.db")

    # -------- pool sizing --------
    expected_account_count: int = Field(default=20, ge=1)
    max_concurrent_workers: int = Field(default=15, ge=1)
    search_count: int = Field(default=100, ge=1, le=100, description="tweets per call; X max ~100")

    # -------- per-account rate limit (proactive token bucket) --------
    token_bucket_capacity: int = Field(default=45, ge=1, description="X says 50/15min; stay under")
    token_bucket_window_s: int = Field(default=900, ge=60)

    # -------- adaptive slicer --------
    slice_width_fresh_min: int = Field(default=10, ge=1)
    slice_width_archive_min: int = Field(default=60, ge=1)
    slice_target_results: int = Field(default=1000, ge=100, le=3000)
    freshness_last_24h_weight: float = Field(default=0.6, ge=0.0, le=1.0)
    freshness_last_7d_weight: float = Field(default=0.3, ge=0.0, le=1.0)
    freshness_archive_weight: float = Field(default=0.1, ge=0.0, le=1.0)

    # -------- query cache --------
    cache_hot_ttl_s: int = Field(default=60, ge=1)
    cache_cold_ttl_s: int = Field(default=300, ge=1)
    cache_lru_max_entries: int = Field(default=10_000, ge=100)

    # -------- proxy health probe --------
    proxy_health_check_interval_s: int = Field(default=300, ge=30)
    proxy_health_check_url: str = "https://api.ipify.org"
    proxy_health_timeout_s: int = Field(default=10, ge=1)

    # -------- accounts DB batched flush --------
    db_flush_interval_s: int = Field(default=10, ge=1)

    # -------- output batching --------
    flush_batch_size: int = Field(default=10_000, ge=1)
    flush_interval_s: int = Field(default=60, ge=1)

    # -------- observability --------
    log_level: str = Field(default="INFO")
    metrics_port: int = Field(default=0, ge=0, le=65535, description="0 = Prometheus disabled")

    # -------- transport (stealth) --------
    # curl_cffi impersonates Chrome's TLS + HTTP/2 fingerprint, fixing the
    # JA3 leak that makes plain httpx identifiable as Python to X's anti-bot.
    # Off by default while we validate against proxies / accounts.
    use_curl_cffi: bool = Field(default=False, description="swap httpx for curl_cffi with Chrome 136 impersonation")
    curl_cffi_impersonate: str = Field(default="chrome136", description="curl_cffi impersonate profile")

    # -------- hybrid: Apify for OnDemand, twscrape for base indexing --------
    # OD has 30s validator timeout + low volume (100-1k tweets) -> paid Apify
    # returns in seconds, keeps credibility high. Base scraping (10M/day) on
    # twscrape for cost. Requires APIFY_TOKEN env var to be set when enabled.
    use_apify_for_ondemand: bool = Field(
        default=True,
        description="route on_demand_scrape through Apify; fall back to twscrape on failure"
    )
    apify_actor_id: str = Field(
        default="61RPP7dywgiy0JPD0",
        description="Apify actor id for OD (default: apidojo/tweet-scraper)"
    )

    # -------- derived / normalized ----------
    @property
    def accounts_file_abs(self) -> Path:
        return _resolve(self.accounts_file)

    @property
    def proxies_file_abs(self) -> Path:
        return _resolve(self.proxies_file)

    @property
    def accounts_db_abs(self) -> Path:
        return _resolve(self.accounts_db)

    @property
    def cache_db_abs(self) -> Path:
        return _resolve(self.cache_db)

    @model_validator(mode="after")
    def _validate(self) -> "TwscrapeConfig":
        if self.max_concurrent_workers > self.expected_account_count:
            raise ValueError(
                f"max_concurrent_workers ({self.max_concurrent_workers}) "
                f"cannot exceed expected_account_count ({self.expected_account_count})"
            )

        weight_sum = (
            self.freshness_last_24h_weight
            + self.freshness_last_7d_weight
            + self.freshness_archive_weight
        )
        if abs(weight_sum - 1.0) > 1e-6:
            raise ValueError(
                f"Freshness weights must sum to 1.0, got {weight_sum:.4f} "
                f"(last_24h={self.freshness_last_24h_weight}, "
                f"last_7d={self.freshness_last_7d_weight}, "
                f"archive={self.freshness_archive_weight})"
            )
        return self


def _resolve(p: Path) -> Path:
    return p if p.is_absolute() else DATA_UNIVERSE_ROOT / p


@lru_cache(maxsize=1)
def get_settings() -> TwscrapeConfig:
    return TwscrapeConfig()


settings = get_settings()
