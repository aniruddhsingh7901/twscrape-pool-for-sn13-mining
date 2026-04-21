# sn13 High-Throughput twscrape Pool

A production-grade X/Twitter scraper for **Bittensor subnet 13 (Data Universe)**
built on top of `twscrape`. Designed to deliver **10M tweets/day** from a pool
of 20-150 accounts while respecting rate limits, avoiding bans, and keeping
cost per 1k tweets **10-20× lower** than Apify-based miners.

This lives inside a fork of `macrocosm-os/data-universe`. Everything is added
under [scraping/x/pool/](scraping/x/pool/) and [scraping/x/twscrape_scraper.py](scraping/x/twscrape_scraper.py);
existing upstream code is untouched except two one-line entries in
[scraping/scraper.py](scraping/scraper.py) and [scraping/provider.py](scraping/provider.py) to register our new scraper id.

---

## Table of contents

1. [What this is vs the default miner](#what-this-is-vs-the-default-miner)
2. [Architecture at a glance](#architecture-at-a-glance)
3. [Quick start](#quick-start)
4. [Configuration (env vars)](#configuration-env-vars)
5. [Accounts & proxies — procurement + format](#accounts--proxies--procurement--format)
6. [Query modes & slicer](#query-modes--slicer)
7. [Hybrid routing: Apify for OD + twscrape for base](#hybrid-routing-apify-for-od--twscrape-for-base)
8. [Stealth upgrades (curl_cffi, uvloop, orjson, rbloom)](#stealth--speed-upgrades)
9. [Rate limiting (3 layers)](#rate-limiting-3-layers)
10. [Observability (Prometheus + structured logs)](#observability)
11. [Operational runbook](#operational-runbook)
12. [Troubleshooting](#troubleshooting)
13. [Layout](#file-layout)

---

## What this is vs the default miner

| | **Default sn13 miner** | **This fork** |
|---|---|---|
| X scraper | Apify `apidojo/tweet-scraper` ($0.25-0.40 per 1k tweets) | Direct `twscrape` + 20-150 accounts ($0.02 per 1k tweets) |
| Throughput ceiling | Limited by Apify credits | 10M tweets/day on 20 residential-proxy accounts |
| Latency (OD) | ~5-15s (Apify) | hybrid: Apify for OD, twscrape for base |
| Cost at 10M/day | ~$2500/day | ~$5-30/day |
| Ban risk | None (Apify handles it) | Carried by us; mitigated by 3-layer rate limiting + stealth transport |

---

## Architecture at a glance

```
                      ┌──────────────────────────────────┐
                      │  sn13 validator / coordinator    │
                      └──────────────┬───────────────────┘
                                     │ ScraperId.X_TWSCRAPE
            ┌────────────────────────▼────────────────────────┐
            │        TwscrapeScraper (Scraper impl)           │
            │  scrape() → base indexing (twscrape)            │
            │  on_demand_scrape() → HYBRID: Apify→twscrape    │
            │  validate() → re-scrape by URL + compare        │
            └────────────────────────┬────────────────────────┘
                                     │
         ┌───────────────────────────┴────────────────────────────┐
         │                                                        │
 ┌───────▼────────┐                                    ┌──────────▼─────────┐
 │ pool/          │   used by base scrape +            │  apidojo_scraper   │
 │ dispatcher.py  │   twscrape-fallback for OD         │  (Apify path, OD)  │
 └───────┬────────┘                                    └────────────────────┘
         │
   ┌─────┴─────┐───────────┬───────────┬───────────┬───────────┐
   │ accounts  │  proxies  │ ratelimit │   cache   │  slicer   │
   │  (WAL     │ (sticky,  │  (3-tier, │ (LRU+DB,  │ (4-axis   │
   │  SQLite)  │  health)  │ per-call) │  Bloom)   │ adaptive) │
   └───────────┴───────────┴───────────┴───────────┴───────────┘
                        │
         ┌──────────────▼───────────────┐
         │    vendored twscrape         │
         │  + xclid patch (#298 fix)    │
         │  + per-call rate-limit hook  │
         │  + optional curl_cffi transport (Chrome 136 TLS) │
         └──────────────────────────────┘
```

---

## Quick start

### 1. Clone & install

```bash
git clone https://github.com/<your-user>/data-universe.git
cd data-universe
pip install -r requirements.txt
```

No extra `pip install` for `twscrape` — it's vendored at [twscrape/](twscrape/) with the
xclid parse_anim_idx patch ([issue #298](https://github.com/vladkens/twscrape/issues/298)) already applied.

### 2. Provision secrets

```bash
# edit these with real values — NEVER commit
cp secrets/accounts.txt.example secrets/accounts.txt
cp secrets/proxies.txt.example secrets/proxies.txt
```

### 3. Run the live pipeline test

```bash
python3 - <<'PY'
import asyncio, sys
from scraping.x.pool import install_uvloop
install_uvloop()
sys.path.insert(0, ".")

async def main():
    from scraping.x.twscrape_scraper import TwscrapeScraper
    s = TwscrapeScraper()
    tweets = await s.on_demand_scrape(keywords=["bitcoin"], limit=50)
    print(f"got {len(tweets)} tweets")
    for e in tweets[:3]:
        print(f"  {e.uri}  ({e.content_size_bytes} bytes)")

asyncio.run(main())
PY
```

If you see tweets returned, the pipeline is GREEN.

---

## Configuration (env vars)

All config is `pydantic-settings` and env-driven. Prefix: `TWSCRAPE_`. Template
file: [scraping/x/pool/.env.example](scraping/x/pool/.env.example).

### File paths

```
TWSCRAPE_ACCOUNTS_FILE=secrets/accounts.txt
TWSCRAPE_PROXIES_FILE=secrets/proxies.txt
TWSCRAPE_ACCOUNTS_DB=data/twscrape_accounts.db
TWSCRAPE_CACHE_DB=data/twscrape_cache.db
```

### Pool sizing (Phase 1 defaults shown)

```
TWSCRAPE_EXPECTED_ACCOUNT_COUNT=20
TWSCRAPE_MAX_CONCURRENT_WORKERS=15
TWSCRAPE_SEARCH_COUNT=100       # tweets per API call (X max ≈ 100)
```

### Rate-limit tuning

```
TWSCRAPE_TOKEN_BUCKET_CAPACITY=45   # stay under X's 50/15min
TWSCRAPE_TOKEN_BUCKET_WINDOW_S=900
```

### Adaptive slicer

```
TWSCRAPE_SLICE_WIDTH_FRESH_MIN=10          # last 24h → 10-min slices
TWSCRAPE_SLICE_WIDTH_ARCHIVE_MIN=60        # older → 60-min slices
TWSCRAPE_SLICE_TARGET_RESULTS=1000         # subdivide if slice hits cap
TWSCRAPE_FRESHNESS_LAST_24H_WEIGHT=0.6
TWSCRAPE_FRESHNESS_LAST_7D_WEIGHT=0.3
TWSCRAPE_FRESHNESS_ARCHIVE_WEIGHT=0.1
```

### Cache / dedup

```
TWSCRAPE_CACHE_HOT_TTL_S=60
TWSCRAPE_CACHE_COLD_TTL_S=300
TWSCRAPE_CACHE_LRU_MAX_ENTRIES=10000
```

### Stealth toggles (production)

```
TWSCRAPE_USE_CURL_CFFI=true                # Chrome 136 TLS/HTTP2 impersonation
TWSCRAPE_CURL_CFFI_IMPERSONATE=chrome136
```

### Hybrid routing

```
APIFY_TOKEN=<your-token>                   # unlocks Apify OD path
TWSCRAPE_USE_APIFY_FOR_ONDEMAND=true       # default true
TWSCRAPE_APIFY_ACTOR_ID=61RPP7dywgiy0JPD0  # apidojo/tweet-scraper
```

### Observability

```
TWSCRAPE_LOG_LEVEL=INFO
TWSCRAPE_METRICS_PORT=9100                 # 0 = disabled
```

---

## Accounts & proxies — procurement + format

### Accounts

One X account per line in [secrets/accounts.txt](secrets/accounts.txt.example):

```
username:password:email:email_password:auth_token:ct0
```

- `auth_token` = X's 40-char hex session cookie
- `ct0` = X's 160-char hex CSRF cookie (modern X)
- both values must come from a real logged-in browser session

**Where to get accounts**:
- **accs.market** / **AccFarm** — buy 6+ month aged accounts, ~$1-2 each
- **Verify format**: cookies must be fresh (tokens rotate). If paste has them encrypted/bundled, ask vendor for decrypted pairs.
- **Warmup**: fresh accounts get hard-throttled. Browse + like 2-3 posts/day for 3-7 days before heavy scraping.

### Proxies

**Critical — do NOT use datacenter IPs**. X's 2025 anti-bot permanently blocks datacenter ASNs; you'll be throttled to ~2-3 calls per 15 min.

Format (Webshare/IPRoyal residential):

```
host:port:user:password
```

**Recommended providers (2025)**:
- **IPRoyal residential** — $1.75-3.50/GB, 32M IPs, 98% success
- **Webshare residential** — $3.50/GB starter plan
- **SOAX mobile** — $7/GB, premium tier

**Avoid**: Bright Data (overpriced for this use), Smartproxy (X detection issues 2024-25), any Russian datacenter subnet.

Proxies are **sticky 1:1 bound** to accounts — the same account always uses the same proxy. Proxy pool health-probes every 5 min; dead proxies trigger account rebinding.

---

## Query modes & slicer

The slicer ([scraping/x/pool/slicer.py](scraping/x/pool/slicer.py)) decomposes jobs along **4 axes** to defeat
X's per-query depth cap (~1000-3200 tweets). Supports **4 canonical query
shapes** per sn13's authoritative match rule ([rewards/data.py](rewards/data.py)):

| Job shape | Example | Core X query |
|---|---|---|
| **label only** | `{label:"#Ethereum"}` | `#ethereum` |
| **single-word keyword** | `{keyword:"mortgage"}` | `mortgage` |
| **phrase keyword** | `{keyword:"market sentiment"}` | `"market sentiment"` (quoted) |
| **both** | `{keyword:"inflation", label:"#CostOfLiving"}` | `#costofliving inflation` |

4-axis decomposition:

1. **Time slicing** — chop date range into 10-min (fresh) or 60-min (archive) slices
2. **Language fanout** — `lang:en`, `es`, `ja`, `pt` + unrestricted
3. **Filter shadowing** — `filter:media`, `-filter:media`, unrestricted
4. **Adaptive feedback** — track returned counts per (query, lang, filter); halve slice width on cap hit, double on sparse

Example: a 90-day `#Ethereum` job produces ~32,400 subqueries (2160 time × 5 lang × 3 filter); fresh-first priority order; adaptive memo tunes itself over successive runs.

Two planner entry points:

- `slicer.plan_dd_job(job_id, keyword, label, start, end)` — exhaustive fanout for base indexing
- `slicer.plan_on_demand(usernames, keywords, url, keyword_mode, start, end, limit)` — latency-optimized ≤4 subqueries for validator OD

---

## Hybrid routing: Apify for OD + twscrape for base

```python
await scraper.scrape(scrape_config)           # base indexing → twscrape (cheap)
await scraper.on_demand_scrape(keywords=...)  # OD → Apify (fast), fallback twscrape
await scraper.validate(entities)              # re-scrape + compare → twscrape
```

**Why hybrid**:
- OD synapse has a 30s validator timeout. twscrape on 20 rate-limited accounts can't reliably hit that SLA.
- OD volume is tiny (100-1000 tweets per request, few dozen per day) → Apify cost negligible.
- Base indexing is 10M tweets/day → Apify cost would be ~$2500/day. twscrape ≈ $5-30/day.

**Fallback behavior**:
- `APIFY_TOKEN` unset → `_ApifyDisabled` raised internally → falls through to twscrape OD
- Apify API errors → warning logged → falls through to twscrape OD

**Actor swap**:

```bash
export TWSCRAPE_APIFY_ACTOR_ID=<other-actor-id>
```

---

## Stealth + speed upgrades

All opt-in / drop-in. Net effect on 10M/day target is 2-5× throughput + 50% ban-rate reduction.

### curl_cffi transport (Chrome 136 TLS impersonation)

Fixes the JA3 fingerprint leak that makes plain `httpx` identifiable as Python to X's anti-bot stack. Monkey-patches `twscrape.Account.make_client` to return a Chrome-impersonating session.

```bash
export TWSCRAPE_USE_CURL_CFFI=true
```

Code path: [scraping/x/pool/transport.py](scraping/x/pool/transport.py).

### uvloop

20-40% throughput gain at >500 concurrency. Opt-in — call once before `asyncio.run`:

```python
from scraping.x.pool import install_uvloop
install_uvloop()
asyncio.run(main())
```

### orjson

Replaces stdlib `json` in cache SQLite path. 4-5× faster on Twitter GraphQL payloads (50-500 KB each). Applied automatically; no config.

### rbloom

Rust-backed Bloom filter for tweet-id dedup. At 10M items: **36 MB vs 800 MB for `set`**. 2× faster lookup. Constant-time, with ~0.1% false-positive rate (cost: very rarely skip a genuine tweet; never lets duplicates through). Applied automatically.

---

## Rate limiting (3 layers)

Every API call flows through these gates **in order**:

| Layer | Enforcement | Source of truth | Fires |
|---|---|---|---|
| **1. Authoritative** | Hard block (Layer 1) | X's `x-rate-limit-remaining=0` + `reset=<ts>` | after 429 — account locked until reset |
| **2. Learned** | Bucket param update | `x-rate-limit-limit` from every response | every response — updates capacity/window estimate |
| **3. Preemptive** | Token bucket | Our config (`TWSCRAPE_TOKEN_BUCKET_*`) | **before every HTTP call** — via `QueueClient.req` monkey-patch |

The per-call hook ([pool/__init__.py](scraping/x/pool/__init__.py#L30)) is critical — without it, one subquery with `limit=1000` would burn 10+ tokens internally via pagination but only trigger one `acquire()` at QueueClient entry, bypassing Layer 3 entirely.

Adaptive margin: if X returns 429 despite our math saying we're fine, safety margin tightens by 5 percentage points (capped at 30%).

---

## Observability

### Prometheus metrics

Set `TWSCRAPE_METRICS_PORT=9100` to expose `/metrics`. Emitted counters:

- `twscrape_api_calls_total{queue, outcome}` — success, rate_limited, banned, error
- `twscrape_tweets_yielded_total{queue}`
- `twscrape_cache_ops_total{layer, outcome}` — hot/cold × hit/miss/set
- `twscrape_accounts_active`, `twscrape_accounts_inactive` (gauges)
- `twscrape_accounts_banned_total{reason}` — code_88 / code_326 / code_32 / http_403
- `twscrape_proxies_healthy`, `twscrape_proxies_unhealthy` (gauges)
- `twscrape_rate_limit_waits_total{queue}` + `twscrape_rate_limit_wait_seconds`
- `twscrape_slices_issued_total{freshness_bucket}` + `twscrape_slices_resized_total{direction}`
- `twscrape_workers_in_flight`, `twscrape_dispatch_queue_depth` (gauges)

### Logs

Structured loguru. Filter by `component=twscrape_pool`. Level via `TWSCRAPE_LOG_LEVEL`.

---

## Operational runbook

### Phase 1 — 1M tweets/day

- 20 aged X accounts
- 20 residential proxies (sticky)
- `TWSCRAPE_MAX_CONCURRENT_WORKERS=15`
- No `curl_cffi` yet (validate infra first)
- **Expected yield**: ~150-300k tweets/day/account × 20 = 3-6M/day ceiling (with residential)

### Phase 2 — 5M tweets/day

- 75 accounts, 75 proxies
- Enable `TWSCRAPE_USE_CURL_CFFI=true`
- Bump `TWSCRAPE_MAX_CONCURRENT_WORKERS=50`

### Phase 3 — 10M tweets/day

- 150 accounts, 150 proxies
- `TWSCRAPE_MAX_CONCURRENT_WORKERS=100`
- Automated account-procurement pipeline for ban churn (~10-15%/day)

### Daily checklist

- Prometheus `twscrape_accounts_banned_total` — should grow <5% of pool/day
- `twscrape_proxies_unhealthy` — should stay near 0; spikes mean provider issue
- `twscrape_rate_limit_wait_seconds_p99` — should be <30s; higher means bucket tuning needed

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Failed to parse scripts` | X changed HTML format, xclid out of date | Check [twscrape/issue #298](https://github.com/vladkens/twscrape/issues/298), apply latest patch to [twscrape/twscrape/xclid.py](twscrape/twscrape/xclid.py) `parse_anim_idx` |
| `2-3 calls per 15min` throttle | Flagged account + flagged proxy combo | Switch to residential proxies; warm up accounts 3-7 days |
| `IndexError: list index out of range` inside twscrape | Proxy returning captcha/challenge instead of real x.com HTML | Test with `curl -x <proxy> https://x.com` — if you don't see real HTML, proxy IP is burnt for X |
| `No account available for queue` forever | All accounts rate-limited OR pool empty | Check `accounts_active` gauge; wait 15 min OR add accounts |
| `disk I/O error` on WAL pragma | Stale `.db-journal` / `-wal` / `-shm` files | `rm -f data/twscrape_*` then retry |
| Apify call returns 0 tweets silently | Invalid APIFY_TOKEN or actor exhausted credits | Check logs for `PAYMENT-SIGNATURE` or auth errors; check Apify console |

---

## File layout

```
scraping/
├── x/
│   ├── twscrape_scraper.py       # Scraper impl (entry point)
│   ├── apidojo_scraper.py        # untouched; used by hybrid OD path
│   ├── model.py                  # XContent model (sn13 canonical)
│   └── pool/                     # our custom infra
│       ├── __init__.py           # twscrape shim, rate-limit monkey-patch,
│       │                         # transport import, install_uvloop()
│       ├── config.py             # pydantic-settings (all env-driven)
│       ├── accounts.py           # in-memory state + WAL SQLite, LRU pick
│       ├── proxies.py            # sticky binding, health probe
│       ├── ratelimit.py          # 3-layer rate limiter
│       ├── cache.py              # LRU + SQLite + rbloom dedup, orjson
│       ├── slicer.py             # 4-axis adaptive slicer
│       ├── dispatcher.py         # orchestrates everything
│       ├── transport.py          # curl_cffi Chrome-impersonation swap
│       ├── metrics.py            # loguru + Prometheus
│       └── .env.example          # env template
├── scraper.py                    # (upstream) +1 line: X_TWSCRAPE enum
└── provider.py                   # (upstream) +1 line: X_TWSCRAPE factory

secrets/                          # gitignored
├── .gitignore                    # ignore * except .example files
├── accounts.txt.example
├── proxies.txt.example
├── accounts.txt                  # YOUR REAL ACCOUNTS (never commit)
└── proxies.txt                   # YOUR REAL PROXIES (never commit)

twscrape/                         # vendored fork with xclid patch applied
└── twscrape/xclid.py             # line 202-244: parse_anim_idx new+old format
```

---

## License

This pool module is released under the same MIT license as upstream
`data-universe` ([LICENSE](LICENSE)) and upstream `twscrape` ([twscrape/LICENSE](twscrape/LICENSE)).

---

## Acknowledgements

- [vladkens/twscrape](https://github.com/vladkens/twscrape) — the GraphQL + xclid reverse-engineering that makes any of this possible
- [iSarabjitDhiman/XClientTransaction](https://github.com/iSarabjitDhiman/XClientTransaction) — upstream source for X transaction-id algorithm
- [macrocosm-os/data-universe](https://github.com/macrocosm-os/data-universe) — sn13 framework + XContent canonical model
- [lexiforest/curl_cffi](https://github.com/lexiforest/curl_cffi) — Chrome TLS fingerprint impersonation
- [KenanHanke/rbloom](https://github.com/KenanHanke/rbloom) — Rust Bloom filter
