# Kintsugi (`kintsugi`)

Solana **Two-Stage Accumulation Scanner (`v6.0`: `🧲 [STEALTH ACCUMULATION]` $\rightarrow$ `🏺 [COILED BREAKOUT]`)** + attached **Kintsugi Paper-Trade Bot** (`paper/`), built for **Jupiter Developer API** + **Birdeye Lite REST API** + **PumpPortal Free WebSocket**.

## Highlights (`v6.0`)

- **Hybrid Accumulation + Revival Engine (`v6.0`, `REVIVAL_MODE=true` + `COILED_MODE=true`, `STEALTH_MODE=false` paused by default)**:
  - **Mode B — Pre-Breakout Stealth Accumulation (`🧲 [STEALTH ACCUMULATION]`, `setup_type='stealth_accum'`)**: Detects quiet floor absorption *before* the breakout candle (`price_change_5m < +8..+10%`, `price_change_1h` compressed in `[-8%, +25%]`, `net_buy_1h >= max(\$950, 3.5% MCap)`, `buy_skew_1h >= 66%`, `organic_vol_ratio_1h >= 50%`) up to **`\$250,000` MCap** on graduated non-Meteora `PumpSwap`/`Raydium` AMM pools (`<= \$25,000` & `>= 60` holders on ungraduated curves). Verifies multi-bucket DCA cohort retention (`>= 72%` retention, `<= 55%` single-whale share, `CV >= 0.10` anti-Sybil clip variance, `<= 15%` off `15m` swap high, and `>= 3` active `5m` buy buckets over `>= 18m`) via a `60s`-throttled `10-CU` swap-tape audit, confirms floor defense across a **`180s` hold (`>= 0.96x`)**, and keeps the candidate on watch (`stealth_alert_locks`) so Mode A (`🏺 [COILED BREAKOUT]`) can still fire once (annotated with `🧲 stealth floor: $X`) when expansion ignites.
  - **Mode A — Coiled Breakout (`🏺 [COILED BREAKOUT]`, `setup_type='coiled_breakout'`)**: Spots `1h` on-chain accumulation up to **`\$250,000` MCap** paired with a fresh `5m` breakout candle (`>= +8..+10%` 5m, `>= 1.6x` volume acceleration, `>= \$1,100` / `2.5%` MCap `5m` buy depth above `\$20k`, `>= 65%` swap-tape wallet retention, `45s` hold confirmation, `CoiledScore` `[64.0, 80.9]`).
  - **100% Accumulation Discovery & Copycat Resilience**: Dedicates all 4 Birdeye `95s` rotation slots (`\$1.8k–\$40k` 1h, `\$30k–\$250k` graduated 1h, `\$1.8k–\$120k` 5m, and `null`-listing-time ancient OGs) plus `1h`/`5m` Jupiter Organic & GeckoTerminal sweeps at **`0` extra daily Birdeye CUs**, and ensures copycat slop deployments never strand accumulated winners in a catalyst dead zone. Legacy Flatline Revival remains cleanly preserved behind `REVIVAL_MODE=true`.
  - Both `🧲 [STEALTH ACCUMULATION]` (`65.0–84.9`) and `🏺 [COILED BREAKOUT]` (`64.0–80.9`) are traded independently on Kintsugi Paper's `v6.0` ledger (`data/kintsugi-paper-v6.sqlite`, `\$20,000` starting capital, cash-gated `\$500` fixed ticket per call) so `/stats` compares `stealth accumulation` vs. `coiled breakout` head-to-head.
- **Two-Tier Persistent Watchlist**: `Hot` (`3s` poll) -> `Warm` (`12s` staggered 4-shard poll), `8h` unified TTL, `3h` zero-volume idle pruning, and automatic eviction of post-alert (`24h` cooldown) or escaped (`>=\$35k` curve / `>=\$310k` graduated coiled) runners.
- **Stage 2 Sniper Quality Filter (`v5.7`)**:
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
