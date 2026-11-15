# Kintsugi (`kintsugi`)

Sub-\$20k market cap Solana dormant token revival & canonical OG catalyst scanner (`v5.6`) + attached **Kintsugi Paper-Trade Bot** (`paper/`), built for **Jupiter Developer API** + **Birdeye Lite REST API** + **PumpPortal Free WebSocket**.

## Highlights (`v5.6`)

- **Two-Tier Persistent Watchlist**: `Hot` (`3s` poll) -> `Warm` (`12s` staggered 4-shard poll), `8h` unified TTL, `3h` zero-volume idle pruning, and automatic eviction of post-alert (`24h` cooldown) or escaped (`>=\$35k` MCap) runners.
- **Stage 2 Sniper Quality Filter (`v5.6`)**:
  - **Meteora Venue Exclusion (`AVOID_METEORA=true`)**: Rejects Meteora DBC tokens & partner wrappers (`met-dbc`, `meteoradbc`, `bags.fun`, `Believe`, `daos.fun`, `jup-studio`, `hooked`) in prefilter/OG discovery/watchlist polling, and runs a `0-CU` DexScreener primary-pool guard (`meteora_pool`) before arming to block single-sided Meteora DAMM/DLMM pool traps while preserving legitimate `PumpSwap`/`Raydium` runners.
  - Entry MCap ceiling `<= \$20,000` (`<= \$30,000` armed follow-through ceiling), `45s` MCap & peak-retention hold confirmation (`>= 0.98x` arm / `>= 0.92x` peak), and `10-CU` pre-fire swap-tape audit (`post_wick_dump` & `sniper_flip_churn` guards with MEV-sandwiched stampede exemptions).
  - Equalized `>= \$900` 5m buy-volume floor across both Organic (including zero-sell stair-steps) and Catalyst setups, `>= \$550` net inflow, `>= 5` unique accumulating buyers (`>= \$1,200` buy & `>= 7` buyers above `\$10k` MCap, with `5`-buyer conviction exemption inside `\$10k–\$15k` when net inflow `>= \$1,100` & skew `>= 88%`), tightened `>= 68%` 12–17 buyer / Catalyst stampede skew (`>= 62%` reserved strictly for `>= 18`-buyer Organic MEV stampedes, `>= 72%` armed-hold skew / `>= 70%` with `>= 15` buyers), and organic copycat-burst protection for `< 14d` unranked revivals.
  - **Sweet-Spot Conviction Score Band (`64.0–80.9` Organic / `72.0–80.9` Catalyst)**: Rejects `>= 81.0` exhaustion blowoff candles (`score_above_sniper_max`) at both arming and post-hold dispatch so Telegram channels stay aligned with Kintsugi Paper's empirical sweet spot while still logging shadow counterfactuals in SQLite.
  - Dual-channel Telegram alerts: full GMGN-linked HTML breakdown to **Venerable** + concise brief (`Header + Score/Type + CA` + `⚡ Open in Raijin`) to **EFCC**.
- **Strict Concurrency & Birdeye Lite CU Governance**: `AsyncRateGate` semaphore/RPS throttling + SQLite-backed daily CU sub-buckets (`48k` screener / `4k` turbo / `28k` txs = `80k/day`).
- **Kintsugi Paper-Trade Bot (`paper/`)**: Trades only the `64.0–80.9` Organic sweet spot (`2.5%` supply sizing on `\$10,000` capital) with virtual bonding-curve reserve pricing across `pumpfun`, `meteoradbc`, `launchlab`, `letsbonk`, `boop`, and `moonit`, plus graduated AMM depth on `pumpswap` / `raydium`.
- **Counterfactual Telemetry & Read-Only Performance Auditor**: Every Stage-1 wakeup (dispatched or shadow-suppressed) is logged to `alert_call_log` for unbiased evaluation via `scripts/audit_performance.py` (includes a `0-CU` DexScreener + GeckoTerminal graduated-pool OHLCV fallback).

## Quick Start

1. Copy `.env.example` to `.env` and configure credentials (`chmod 600 .env`):
   ```bash
   cp .env.example .env
   chmod 600 .env
   ```
2. Run test suite:
   ```bash
   .venv/bin/pytest -q
   ```
3. Dry-run smoke check (no Telegram pings):
   ```bash
   .venv/bin/python -m src.main --dry-run --duration-sec 60
   ```
4. Deploy immutable release to user `systemd` service (`kintsugi.service`):
   ```bash
   bash scripts/release.sh
   ```
5. Run live performance & near-miss audit:
   ```bash
   .venv/bin/python scripts/audit_performance.py --version latest --since-hours 24
   ```
