from __future__ import annotations

import os
from pathlib import Path
from dotenv import load_dotenv
from pydantic import BaseModel, Field, SecretStr


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw.strip())


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(float(raw.strip()))


class ScannerConfig(BaseModel):
    # Secrets strictly wrapped in SecretStr so logs/reprs never leak credentials
    jupiter_api_key: SecretStr = Field(default=SecretStr(""))
    birdeye_api_key: SecretStr = Field(default=SecretStr(""))
    alchemy_rpc_url: SecretStr = Field(default=SecretStr(""))
    pumpportal_api_key: SecretStr = Field(default=SecretStr(""))
    telegram_bot_token: SecretStr = Field(default=SecretStr(""))
    telegram_chat_id: str = ""
    telegram_bridge_chat_id: str = ""
    alpha_telegram_bridge_chat_id: str = ""
    telegram_summary_chat_id: str = ""
    hopper_bot_username: str = "iradei_bot"
    raijin_prewarm_url: str = "http://127.0.0.1:43119/v1/prewarm"
    raijin_prewarm_token: SecretStr = Field(default=SecretStr(""))
    raijin_prewarm_enriched: bool = True

    # Storage
    db_path: Path = Path("data/kintsugi.sqlite")

    # Core age, venue & market cap bounds
    avoid_meteora: bool = True
    meteora_quote_gate_enabled: bool = False
    meteora_max_roundtrip_loss_pct: float = 12.0
    min_token_age_minutes: float = 90.0
    min_market_cap_usd: float = 1800.0
    ingest_max_market_cap_usd: float = 25000.0
    alert_max_market_cap_usd: float = 25000.0
    min_liquidity_usd: float = 1000.0

    # Dormancy & silence-gap gates (including multi-wave OGs & active catalyst bursts)
    same_day_min_silence_minutes: float = 35.0
    older_min_silence_minutes: float = 120.0
    multi_wave_min_silence_minutes: float = 45.0
    catalyst_min_silence_minutes: float = 25.0
    min_meaningful_swap_usd: float = 5.0
    cluster_max_gap_seconds: float = 180.0
    same_day_prior_hour_max_vol_usd: float = 500.0
    older_prior_day_max_vol_usd: float = 600.0

    # Holder & contract safety
    max_dev_balance_pct: float = 30.0
    max_top_holders_pct: float = 65.0

    # Catalyst keyword burst engine
    catalyst_window_seconds: float = 90.0
    catalyst_baseline_seconds: float = 3600.0
    catalyst_min_unique_mints: int = 4
    catalyst_min_burst_multiple: float = 3.0
    catalyst_active_ttl_seconds: float = 600.0

    # Two-Tier persistent watchlist (8h TTL, 3h zero-trade idle prune; Hot 3s -> Warm 12s) & ignition rules
    watch_max_candidates: int = 2400
    watch_hot_max_candidates: int = 200
    watch_hot_window_seconds: float = 900.0
    watch_proactive_idle_hot_seconds: float = 90.0
    watch_ttl_seconds: float = 8.0 * 3600.0
    watch_catalyst_ttl_seconds: float = 8.0 * 3600.0
    watch_idle_zero_vol_ttl_seconds: float = 3.0 * 3600.0
    watch_poll_interval_sec: float = 3.0
    watch_warm_poll_interval_sec: float = 12.0
    watch_evict_mcap_usd: float = 35000.0
    watch_reanchor_min_age_sec: float = 3600.0
    watch_reanchor_min_pre55m_pct: float = -8.0
    watch_reanchor_max_pre55m_pct: float = 18.0
    min_organic_buyers: int = 3
    min_organic_buyers_with_catalyst: int = 2
    min_buy_volume_5m_usd: float = 300.0
    min_buy_volume_with_catalyst_usd: float = 250.0
    min_buy_skew: float = 0.65
    min_net_inflow_buy_skew: float = 0.56
    min_net_inflow_5m_usd: float = 500.0
    min_net_inflow_with_catalyst_usd: float = 350.0
    min_watch_mcap_expansion: float = 1.05
    min_alert_score: float = 45.0
    alert_cooldown_seconds: int = 86400
    catalyst_alert_short_cooldown_sec: float = 300.0
    catalyst_alert_window_sec: float = 1800.0
    catalyst_max_alerts_per_window: int = 1

    # Flatline Revival Mode (active alongside Two-Stage Accumulation)
    revival_mode: bool = True

    # Sniper Quality-Over-Quantity Mode (Stage 2 live dispatch filter; suppressed Stage 1
    # wakeups are still logged to SQLite with dispatched=0 for counterfactual ROI analysis)
    sniper_mode: bool = True
    sniper_max_mcap_organic_usd: float = 14500.0
    sniper_max_mcap_catalyst_usd: float = 14500.0
    sniper_min_buy_vol_organic_usd: float = 900.0
    sniper_min_buy_vol_catalyst_usd: float = 900.0
    sniper_min_net_inflow_organic_usd: float = 550.0
    sniper_min_net_inflow_catalyst_usd: float = 550.0
    sniper_min_buyers_organic: int = 5
    sniper_min_buyers_catalyst: int = 5
    sniper_min_holders_organic: int = 45
    sniper_min_holders_catalyst: int = 45
    sniper_max_top_holders_pct: float = 34.0
    sniper_max_catalyst_og_rank: int = 3
    sniper_max_enrolled_ogs_per_keyword: int = 5
    sniper_dominant_catalyst_max_og_rank: int = 5
    sniper_dominant_catalyst_min_vol_share: float = 0.85
    sniper_min_canonical_og_holders: int = 12
    sniper_min_og_volume_dominance: float = 0.65
    sniper_max_solo_dev_mints: int = 0
    sniper_max_relayer_dev_mints: int = 30000
    sniper_min_relayer_grad_rate: float = 0.02
    sniper_bot_farm_max_dev_pct: float = 0.5
    sniper_bot_farm_min_abandoned_age_min: float = 360.0
    sniper_bot_farm_min_community_holders: int = 120
    sniper_min_buy_skew: float = 0.74
    sniper_min_price_change_1h_pct: float = 0.0
    sniper_zero_sell_min_skew: float = 0.90
    sniper_zero_sell_min_net_inflow_organic_usd: float = 900.0
    sniper_zero_sell_max_mcap_usd: float = 8000.0
    sniper_mid_mcap_threshold_usd: float = 10000.0
    sniper_mid_mcap_min_buy_vol_usd: float = 1200.0
    sniper_mid_mcap_min_buyers: int = 7
    sniper_mid_mcap_max_1h_change_pct: float = 115.0
    sniper_mid_conviction_max_mcap_usd: float = 15000.0
    sniper_mid_conviction_min_net_usd: float = 1100.0
    sniper_mid_conviction_min_skew: float = 0.88
    sniper_stampede_min_net_buyers: int = 12
    sniper_stampede_min_net_inflow_usd: float = 1200.0
    sniper_stampede_high_vol_usd: float = 2000.0
    sniper_stampede_high_vol_min_net_usd: float = 900.0
    sniper_stampede_high_vol_min_buyers: int = 15
    sniper_stampede_min_buy_skew: float = 0.68
    sniper_stampede_ultra_min_buyers: int = 18
    sniper_stampede_ultra_min_buy_skew: float = 0.62
    sniper_stampede_min_hold_expansion: float = 1.05
    sniper_max_txs_per_trader_5m: float = 5.5
    sniper_bump_bot_exempt_min_buyers: int = 11
    sniper_bump_bot_exempt_min_skew: float = 0.80
    sniper_ancient_community_min_age_min: float = 10080.0
    sniper_ancient_community_min_holders: int = 500
    sniper_min_price_change_5m_pct: float = 14.0
    sniper_max_price_change_5m_pct: float = 105.0
    sniper_min_mcap_expansion: float = 1.12
    sniper_confirm_hold_seconds: float = 45.0
    sniper_confirm_hold_min_ratio: float = 0.98
    sniper_confirm_hold_min_peak_ratio: float = 0.92
    sniper_max_off_15m_high_pct: float = 25.0
    sniper_max_flipper_buyer_ratio: float = 0.30
    sniper_armed_max_mcap_usd: float = 14500.0
    demote_jup_toptrending_5m: bool = True
    adaptive_hold_enabled: bool = True
    sniper_min_median_buyer_sol: float = 0.35
    sniper_burner_sol_threshold: float = 0.20
    sniper_max_burner_buyer_fraction: float = 0.65
    sniper_min_alert_score: float = 64.0
    sniper_min_catalyst_alert_score: float = 72.0
    sniper_max_alert_score: float = 80.9
    sniper_max_catalyst_alert_score: float = 80.9
    sniper_2d_scoring_enabled: bool = True
    sniper_max_extension_risk: float = 65.0
    sniper_max_score_cooldown_sec: float = 1800.0
    sniper_tape_buyer_poll_cooldown_sec: float = 20.0
    sniper_tape_buyer_min_buy_vol_usd: float = 600.0

    # Coiled Breakout Mode ([COILED BREAKOUT] — Accumulation Base -> 5m Expansion, <=$30k Sniper Cap)
    coiled_mode: bool = True
    coiled_ingest_max_mcap_usd: float = 250000.0
    coiled_max_mcap_graduated_usd: float = 30000.0
    coiled_armed_max_mcap_graduated_usd: float = 30000.0
    coiled_watch_evict_mcap_usd: float = 310000.0
    coiled_max_mcap_curve_usd: float = 30000.0
    coiled_armed_max_mcap_curve_usd: float = 30000.0
    coiled_min_holders: int = 45
    coiled_min_graduated_liquidity_usd: float = 4500.0
    coiled_min_graduated_liq_mcap_ratio: float = 0.08
    coiled_max_graduated_liq_floor_usd: float = 18000.0
    coiled_min_prior_55m_vol_usd: float = 350.0
    coiled_prefilter_min_buy_vol_1h_usd: float = 900.0
    coiled_prefilter_buy_1h_mcap_ratio: float = 0.035
    coiled_prefilter_min_net_inflow_1h_usd: float = 400.0
    coiled_prefilter_net_1h_mcap_ratio: float = 0.015
    coiled_prefilter_min_buy_skew_1h: float = 0.58
    coiled_prefilter_min_buyers_1h: int = 4
    coiled_prefilter_max_1h_change_pct: float = 65.0
    coiled_prefilter_min_1h_change_pct: float = -12.0
    coiled_min_prior_55m_buy_usd: float = 600.0
    coiled_prior_55m_buy_mcap_ratio: float = 0.025
    coiled_min_net_inflow_1h_usd: float = 900.0
    coiled_net_1h_mcap_ratio: float = 0.030
    coiled_min_buy_skew_1h: float = 0.62
    coiled_min_buyers_1h: int = 6
    coiled_mid_buyers_1h: int = 9
    coiled_high_buyers_1h: int = 12
    coiled_min_pre_pop_55m_change_pct: float = -10.0
    coiled_max_pre_pop_55m_change_pct: float = 45.0
    coiled_min_price_change_5m_pct: float = 10.0
    coiled_deep_amm_min_price_change_5m_pct: float = 8.0
    coiled_max_price_change_5m_pct: float = 95.0
    coiled_curve_max_price_change_5m_pct: float = 50.0
    coiled_curve_max_price_change_1h_pct: float = 85.0
    coiled_min_vol_accel_ratio: float = 1.6
    coiled_min_buy_vol_5m_usd: float = 1400.0
    coiled_buy_5m_mcap_ratio: float = 0.018
    coiled_mid_min_buy_vol_5m_usd: float = 1400.0
    coiled_mid_buy_5m_mcap_ratio: float = 0.025
    coiled_min_net_inflow_5m_usd: float = 450.0
    coiled_net_5m_mcap_ratio: float = 0.010
    coiled_min_buyers_5m: int = 11
    coiled_mid_buyers_5m: int = 11
    coiled_high_buyers_5m: int = 12
    coiled_min_buy_skew_5m: float = 0.70
    coiled_max_buy_skew_5m: float = 0.90
    coiled_max_watch_mcap_expansion: float = 1.85
    coiled_max_top_holders_delta_pct: float = 3.0
    coiled_min_retention_ratio: float = 0.65
    coiled_max_single_wallet_share: float = 0.60
    coiled_min_tape_span_seconds: float = 720.0
    coiled_tape_poll_cooldown_sec: float = 45.0
    coiled_min_alert_score: float = 64.0
    coiled_max_alert_score: float = 80.9

    # Pre-Breakout Stealth Accumulation Mode (🧲 [STEALTH ACCUMULATION] — paused by default; enable via STEALTH_MODE=true)
    stealth_mode: bool = False
    stealth_max_mcap_graduated_usd: float = 250000.0
    stealth_max_mcap_curve_usd: float = 25000.0
    stealth_min_curve_holders: int = 60
    stealth_min_price_change_5m_pct: float = -5.0
    stealth_min_price_change_1h_pct: float = -8.0
    stealth_max_price_change_1h_pct: float = 25.0
    stealth_max_price_change_24h_pct: float = 120.0
    stealth_min_price_change_6h_pct: float = -45.0
    stealth_min_buy_vol_1h_usd: float = 1400.0
    stealth_buy_1h_mcap_ratio: float = 0.045
    stealth_min_net_inflow_1h_usd: float = 950.0
    stealth_net_1h_mcap_ratio: float = 0.035
    stealth_min_prior_55m_buy_usd: float = 900.0
    stealth_prior_55m_buy_mcap_ratio: float = 0.030
    stealth_min_buy_skew_1h: float = 0.66
    stealth_min_live_buy_vol_5m_usd: float = 120.0
    stealth_live_buy_5m_mcap_ratio: float = 0.004
    stealth_min_buy_skew_5m: float = 0.58
    stealth_min_organic_vol_ratio_1h: float = 0.50
    stealth_min_buyers_1h: int = 8
    stealth_mid_buyers_1h: int = 11
    stealth_high_buyers_1h: int = 15
    stealth_min_retention_ratio: float = 0.72
    stealth_max_single_wallet_share: float = 0.55
    stealth_min_active_5m_buckets: int = 3
    stealth_min_tape_span_seconds: float = 1080.0
    stealth_max_off_15m_high_pct: float = 15.0
    stealth_tape_poll_cooldown_sec: float = 60.0
    stealth_confirm_hold_seconds: float = 180.0
    stealth_confirm_hold_min_ratio: float = 0.96
    stealth_min_alert_score: float = 65.0
    stealth_max_alert_score: float = 84.9

    # Pump.fun Green-Checkmark (`verified: true`) Zero-Bid State-Transition Engine (disabled by default)
    pump_verified_mode: bool = False
    pump_verified_stage2_enabled: bool = False
    pump_verified_poll_interval_sec: float = 10.0
    pump_verified_mcap_pages_per_tick: int = 3
    pump_verified_watch_scan_batch: int = 6
    pump_verified_info_ping_enabled: bool = False
    pump_verified_info_max_age_sec: float = 900.0
    pump_verified_info_max_mcap_usd: float = 250000.0
    pump_verified_max_mcap_usd: float = 45000.0
    pump_verified_armed_max_mcap_usd: float = 60000.0
    pump_verified_min_buy_vol_5m_usd: float = 600.0
    pump_verified_high_mcap_min_buy_vol_5m_usd: float = 850.0
    pump_verified_min_net_inflow_5m_usd: float = 450.0
    pump_verified_high_mcap_min_net_inflow_5m_usd: float = 650.0
    pump_verified_min_buyers_5m: int = 5
    pump_verified_min_buy_skew_5m: float = 0.72
    pump_verified_min_price_change_5m_pct: float = 8.0
    pump_verified_max_price_change_5m_pct: float = 140.0
    pump_verified_confirm_hold_seconds: float = 25.0
    pump_verified_confirm_hold_min_ratio: float = 0.96
    pump_verified_min_alert_score: float = 64.0
    pump_verified_max_alert_score: float = 84.9

    # Tracked Smart / Manipulator Wallet Cluster Attribution
    tracked_wallets_enabled: bool = True
    tracked_wallets_extra: str = ""

    # Live Alpha-Wallet Trade Stream (Alchemy WSS logsSubscribe -> 0 Birdeye CUs)
    alpha_stream_enabled: bool = True
    alpha_wallets_extra: str = ""
    alpha_stream_max_wallets: int = 25
    alpha_stream_refresh_interval_sec: float = 600.0
    alpha_stream_min_buy_sol: float = 0.15
    alpha_convergence_min_wallets: int = 2
    alpha_convergence_window_sec: float = 600.0
    alpha_convergence_max_mcap_usd: float = 30000.0
    alpha_convergence_min_holders: int = 25
    alpha_convergence_max_top_holders_pct: float = 40.0

    # Post-Call Ignition-Wallet Dump Warning (Batched Alchemy getMultipleAccounts -> 0 Birdeye CUs)
    ignition_exit_watch_enabled: bool = True
    ignition_exit_watch_duration_sec: float = 2700.0   # 45m post-call monitor
    ignition_exit_poll_interval_sec: float = 12.0
    ignition_exit_max_active_alerts: int = 15
    ignition_exit_min_wallets_dumped: int = 2
    ignition_exit_wallet_dump_frac: float = 0.50       # >= 50% balance reduction per wallet
    ignition_exit_combined_dump_frac: float = 0.60     # OR >= 60% combined drop across >= 1 dumped wallet
    ignition_exit_min_elapsed_sec: float = 30.0

    # Robinhood Chain (EVM chainId = 4663) Revival & Coiled Engine (paused by default)
    robinhood_mode: bool = False
    robinhood_launchpad_only: bool = True
    robinhood_rpc_url: str = "https://rpc.mainnet.chain.robinhood.com"
    robinhood_rpc_concurrency: int = 3
    robinhood_rpc_max_rps: float = 5.0
    robinhood_min_token_age_minutes: float = 90.0
    robinhood_min_mcap_usd: float = 4000.0
    robinhood_max_mcap_usd: float = 30000.0
    robinhood_armed_max_mcap_usd: float = 42000.0
    robinhood_evict_mcap_usd: float = 45000.0
    robinhood_min_liquidity_usd: float = 1500.0
    robinhood_max_tax_bps: int = 500
    robinhood_poll_interval_sec: float = 3.0
    robinhood_warm_poll_interval_sec: float = 12.0
    robinhood_sweep_interval_sec: float = 20.0

    # Rate limits & Birdeye Lite CU governor (82.5k/day = 2.475M / 30d < 2.50M cap)
    jupiter_max_rps: float = 7.0
    jupiter_concurrency: int = 4
    birdeye_max_rps: float = 8.0
    birdeye_concurrency: int = 3
    birdeye_daily_cu_budget: int = 82500
    birdeye_screener_daily_cu: int = 37500
    birdeye_turbo_daily_cu: int = 7000
    birdeye_turbo_hourly_cap: int = 400
    birdeye_txs_daily_cu: int = 38000
    birdeye_cruise_interval_sec: float = 95.0
    birdeye_turbo_interval_sec: float = 45.0
    birdeye_turbo_duration_sec: float = 50.0
    birdeye_ws_enabled: bool = False

    # Auxiliary zero-CU discovery cadences & health probe
    jupiter_recent_interval_sec: float = 15.0
    aux_discovery_interval_sec: float = 20.0
    dex_catalyst_interval_sec: float = 45.0
    regime_refresh_interval_sec: float = 60.0
    outcome_backfill_interval_sec: float = 300.0
    health_port: int = 8795

    @classmethod
    def from_env(cls, env_file: Path | str | None = None) -> ScannerConfig:
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            cwd_env = Path.cwd() / ".env"
            if cwd_env.is_file():
                load_dotenv(dotenv_path=cwd_env, override=False)
            else:
                load_dotenv(override=False)

        revival_chat = os.environ.get("REVIVAL_TELEGRAM_CHAT_ID", "").strip()
        default_chat = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        chat_id = revival_chat or default_chat

        revival_summary = os.environ.get("REVIVAL_TELEGRAM_SUMMARY_CHAT_ID", "").strip()
        default_summary = os.environ.get("TELEGRAM_SUMMARY_CHAT_ID", "").strip()
        raw_summary_channel = revival_summary or default_summary
        summary_enabled = _env_bool("TELEGRAM_SUMMARY_ENABLED", True)
        summary_chat_id = raw_summary_channel if summary_enabled else ""

        explicit_bridge = os.environ.get("TELEGRAM_BRIDGE_CHAT_ID", "").strip()
        bridge_via_channel = _env_bool("TELEGRAM_MAIN_VIA_CHANNEL_BRIDGE", False)
        bridge_chat_id = explicit_bridge or (raw_summary_channel if bridge_via_channel else "")
        alpha_bridge_chat_id = os.environ.get("ALPHA_TELEGRAM_BRIDGE_CHAT_ID", "").strip()

        raw_hopper = os.environ.get("HOPPER_BOT_USERNAME")
        hopper_bot = (
            "iradei_bot"
            if raw_hopper is None
            else raw_hopper.strip().lstrip("@")
        )

        ttl_hours = _env_float("WATCH_TTL_HOURS", 8.0)
        cat_ttl_hours = _env_float("WATCH_CATALYST_TTL_HOURS", 8.0)
        default_ttl_sec = ttl_hours * 3600.0
        default_cat_ttl_sec = cat_ttl_hours * 3600.0

        raw_db = (
            os.environ.get("KINTSUGI_DB_PATH")
            or os.environ.get("CATALYST_DB_PATH")
            or "data/kintsugi.sqlite"
        ).strip()
        resolved_db = Path(raw_db).expanduser()
        if not resolved_db.is_absolute():
            resolved_db = (Path.cwd() / resolved_db).resolve()

        return cls(
            jupiter_api_key=SecretStr(os.environ.get("JUPITER_API_KEY", "").strip()),
            birdeye_api_key=SecretStr(os.environ.get("BIRDEYE_API_KEY", "").strip()),
            alchemy_rpc_url=SecretStr(os.environ.get("ALCHEMY_RPC_URL", "").strip()),
            pumpportal_api_key=SecretStr(os.environ.get("PUMPPORTAL_API_KEY", "").strip()),
            telegram_bot_token=SecretStr(os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()),
            telegram_chat_id=chat_id,
            telegram_bridge_chat_id=bridge_chat_id,
            alpha_telegram_bridge_chat_id=alpha_bridge_chat_id,
            telegram_summary_chat_id=summary_chat_id,
            hopper_bot_username=hopper_bot,
            db_path=resolved_db,
            avoid_meteora=_env_bool("AVOID_METEORA", True),
            meteora_quote_gate_enabled=_env_bool("METEORA_QUOTE_GATE_ENABLED", False),
            meteora_max_roundtrip_loss_pct=_env_float("METEORA_MAX_ROUNDTRIP_LOSS_PCT", 12.0),
            min_token_age_minutes=_env_float("MIN_TOKEN_AGE_MINUTES", 90.0),
            min_market_cap_usd=_env_float("MIN_MARKET_CAP_USD", 1800.0),
            ingest_max_market_cap_usd=_env_float("INGEST_MAX_MARKET_CAP_USD", 25000.0),
            alert_max_market_cap_usd=_env_float("ALERT_MAX_MARKET_CAP_USD", 25000.0),
            min_liquidity_usd=_env_float("MIN_LIQUIDITY_USD", 1000.0),
            same_day_min_silence_minutes=_env_float("SAME_DAY_MIN_SILENCE_MINUTES", 35.0),
            older_min_silence_minutes=_env_float("OLDER_MIN_SILENCE_MINUTES", 120.0),
            multi_wave_min_silence_minutes=_env_float("MULTI_WAVE_MIN_SILENCE_MINUTES", 45.0),
            catalyst_min_silence_minutes=_env_float("CATALYST_MIN_SILENCE_MINUTES", 25.0),
            min_meaningful_swap_usd=_env_float("MIN_MEANINGFUL_SWAP_USD", 5.0),
            watch_max_candidates=_env_int("WATCH_MAX_CANDIDATES", 2400),
            watch_hot_max_candidates=_env_int("WATCH_HOT_MAX_CANDIDATES", 200),
            watch_hot_window_seconds=_env_float("WATCH_HOT_WINDOW_SECONDS", 900.0),
            watch_proactive_idle_hot_seconds=_env_float("WATCH_PROACTIVE_IDLE_HOT_SECONDS", 90.0),
            watch_ttl_seconds=_env_float("WATCH_TTL_SECONDS", default_ttl_sec),
            watch_catalyst_ttl_seconds=_env_float("WATCH_CATALYST_TTL_SECONDS", default_cat_ttl_sec),
            watch_idle_zero_vol_ttl_seconds=_env_float(
                "WATCH_IDLE_ZERO_VOL_TTL_SECONDS", 3.0 * 3600.0
            ),
            watch_poll_interval_sec=_env_float("WATCH_POLL_INTERVAL_SEC", 3.0),
            watch_warm_poll_interval_sec=_env_float("WATCH_WARM_POLL_INTERVAL_SEC", 12.0),
            watch_evict_mcap_usd=_env_float("WATCH_EVICT_MCAP_USD", 35000.0),
            watch_reanchor_min_age_sec=_env_float("WATCH_REANCHOR_MIN_AGE_SEC", 3600.0),
            watch_reanchor_min_pre55m_pct=_env_float("WATCH_REANCHOR_MIN_PRE55M_PCT", -8.0),
            watch_reanchor_max_pre55m_pct=_env_float("WATCH_REANCHOR_MAX_PRE55M_PCT", 18.0),
            min_organic_buyers=_env_int("MIN_ORGANIC_BUYERS", 3),
            min_organic_buyers_with_catalyst=_env_int("MIN_ORGANIC_BUYERS_WITH_CATALYST", 2),
            min_buy_volume_5m_usd=_env_float("MIN_BUY_VOLUME_5M_USD", 300.0),
            min_buy_volume_with_catalyst_usd=_env_float("MIN_BUY_VOLUME_WITH_CATALYST_USD", 250.0),
            min_buy_skew=_env_float("MIN_BUY_SKEW", 0.65),
            min_net_inflow_buy_skew=_env_float("MIN_NET_INFLOW_BUY_SKEW", 0.56),
            min_net_inflow_5m_usd=_env_float("MIN_NET_INFLOW_5M_USD", 500.0),
            min_net_inflow_with_catalyst_usd=_env_float("MIN_NET_INFLOW_WITH_CATALYST_USD", 350.0),
            min_watch_mcap_expansion=_env_float("MIN_WATCH_MCAP_EXPANSION", 1.05),
            alert_cooldown_seconds=_env_int("ALERT_COOLDOWN_SECONDS", 86400),
            catalyst_alert_short_cooldown_sec=_env_float("CATALYST_ALERT_SHORT_COOLDOWN_SEC", 300.0),
            catalyst_alert_window_sec=_env_float("CATALYST_ALERT_WINDOW_SEC", 1800.0),
            catalyst_max_alerts_per_window=_env_int("CATALYST_MAX_ALERTS_PER_WINDOW", 1),
            revival_mode=_env_bool("REVIVAL_MODE", True),
            sniper_mode=_env_bool("SNIPER_MODE", True),
            sniper_max_mcap_organic_usd=_env_float("SNIPER_MAX_MCAP_ORGANIC_USD", 14500.0),
            sniper_max_mcap_catalyst_usd=_env_float("SNIPER_MAX_MCAP_CATALYST_USD", 14500.0),
            sniper_min_buy_vol_organic_usd=_env_float("SNIPER_MIN_BUY_VOL_ORGANIC_USD", 900.0),
            sniper_min_buy_vol_catalyst_usd=_env_float("SNIPER_MIN_BUY_VOL_CATALYST_USD", 900.0),
            sniper_min_net_inflow_organic_usd=_env_float("SNIPER_MIN_NET_INFLOW_ORGANIC_USD", 550.0),
            sniper_min_net_inflow_catalyst_usd=_env_float("SNIPER_MIN_NET_INFLOW_CATALYST_USD", 550.0),
            sniper_min_buyers_organic=_env_int("SNIPER_MIN_BUYERS_ORGANIC", 5),
            sniper_min_buyers_catalyst=_env_int("SNIPER_MIN_BUYERS_CATALYST", 5),
            sniper_min_holders_organic=_env_int("SNIPER_MIN_HOLDERS_ORGANIC", 45),
            sniper_min_holders_catalyst=_env_int("SNIPER_MIN_HOLDERS_CATALYST", 45),
            sniper_max_top_holders_pct=_env_float("SNIPER_MAX_TOP_HOLDERS_PCT", 34.0),
            sniper_max_catalyst_og_rank=_env_int("SNIPER_MAX_CATALYST_OG_RANK", 3),
            sniper_max_enrolled_ogs_per_keyword=_env_int("SNIPER_MAX_ENROLLED_OGS_PER_KEYWORD", 5),
            sniper_dominant_catalyst_max_og_rank=_env_int("SNIPER_DOMINANT_CATALYST_MAX_OG_RANK", 5),
            sniper_dominant_catalyst_min_vol_share=_env_float("SNIPER_DOMINANT_CATALYST_MIN_VOL_SHARE", 0.85),
            sniper_min_canonical_og_holders=_env_int("SNIPER_MIN_CANONICAL_OG_HOLDERS", 12),
            sniper_min_og_volume_dominance=_env_float("SNIPER_MIN_OG_VOLUME_DOMINANCE", 0.65),
            sniper_max_solo_dev_mints=_env_int("SNIPER_MAX_SOLO_DEV_MINTS", 0),
            sniper_max_relayer_dev_mints=_env_int("SNIPER_MAX_RELAYER_DEV_MINTS", 30000),
            sniper_min_relayer_grad_rate=_env_float("SNIPER_MIN_RELAYER_GRAD_RATE", 0.02),
            sniper_bot_farm_max_dev_pct=_env_float("SNIPER_BOT_FARM_MAX_DEV_PCT", 0.5),
            sniper_bot_farm_min_abandoned_age_min=_env_float("SNIPER_BOT_FARM_MIN_ABANDONED_AGE_MIN", 360.0),
            sniper_bot_farm_min_community_holders=_env_int("SNIPER_BOT_FARM_MIN_COMMUNITY_HOLDERS", 120),
            sniper_min_buy_skew=_env_float("SNIPER_MIN_BUY_SKEW", 0.74),
            sniper_min_price_change_1h_pct=_env_float("SNIPER_MIN_PRICE_CHANGE_1H_PCT", 0.0),
            sniper_zero_sell_min_skew=_env_float("SNIPER_ZERO_SELL_MIN_SKEW", 0.90),
            sniper_zero_sell_min_net_inflow_organic_usd=_env_float("SNIPER_ZERO_SELL_MIN_NET_INFLOW_ORGANIC_USD", 900.0),
            sniper_zero_sell_max_mcap_usd=_env_float("SNIPER_ZERO_SELL_MAX_MCAP_USD", 8000.0),
            sniper_mid_mcap_threshold_usd=_env_float("SNIPER_MID_MCAP_THRESHOLD_USD", 10000.0),
            sniper_mid_mcap_min_buy_vol_usd=_env_float("SNIPER_MID_MCAP_MIN_BUY_VOL_USD", 1200.0),
            sniper_mid_mcap_min_buyers=_env_int("SNIPER_MID_MCAP_MIN_BUYERS", 7),
            sniper_mid_mcap_max_1h_change_pct=_env_float("SNIPER_MID_MCAP_MAX_1H_CHANGE_PCT", 115.0),
            sniper_mid_conviction_max_mcap_usd=_env_float("SNIPER_MID_CONVICTION_MAX_MCAP_USD", 15000.0),
            sniper_mid_conviction_min_net_usd=_env_float("SNIPER_MID_CONVICTION_MIN_NET_USD", 1100.0),
            sniper_mid_conviction_min_skew=_env_float("SNIPER_MID_CONVICTION_MIN_SKEW", 0.88),
            sniper_stampede_min_net_buyers=_env_int("SNIPER_STAMPEDE_MIN_NET_BUYERS", 12),
            sniper_stampede_min_net_inflow_usd=_env_float("SNIPER_STAMPEDE_MIN_NET_INFLOW_USD", 1200.0),
            sniper_stampede_high_vol_usd=_env_float("SNIPER_STAMPEDE_HIGH_VOL_USD", 2000.0),
            sniper_stampede_high_vol_min_net_usd=_env_float("SNIPER_STAMPEDE_HIGH_VOL_MIN_NET_USD", 900.0),
            sniper_stampede_high_vol_min_buyers=_env_int("SNIPER_STAMPEDE_HIGH_VOL_MIN_BUYERS", 15),
            sniper_stampede_min_buy_skew=_env_float("SNIPER_STAMPEDE_MIN_BUY_SKEW", 0.68),
            sniper_stampede_ultra_min_buyers=_env_int("SNIPER_STAMPEDE_ULTRA_MIN_BUYERS", 18),
            sniper_stampede_ultra_min_buy_skew=_env_float("SNIPER_STAMPEDE_ULTRA_MIN_BUY_SKEW", 0.62),
            sniper_stampede_min_hold_expansion=_env_float("SNIPER_STAMPEDE_MIN_HOLD_EXPANSION", 1.05),
            sniper_max_txs_per_trader_5m=_env_float("SNIPER_MAX_TXS_PER_TRADER_5M", 5.5),
            sniper_bump_bot_exempt_min_buyers=_env_int("SNIPER_BUMP_BOT_EXEMPT_MIN_BUYERS", 11),
            sniper_bump_bot_exempt_min_skew=_env_float("SNIPER_BUMP_BOT_EXEMPT_MIN_SKEW", 0.80),
            sniper_ancient_community_min_age_min=_env_float("SNIPER_ANCIENT_COMMUNITY_MIN_AGE_MIN", 10080.0),
            sniper_ancient_community_min_holders=_env_int("SNIPER_ANCIENT_COMMUNITY_MIN_HOLDERS", 500),
            sniper_min_price_change_5m_pct=_env_float("SNIPER_MIN_PRICE_CHANGE_5M_PCT", 14.0),
            sniper_max_price_change_5m_pct=_env_float("SNIPER_MAX_PRICE_CHANGE_5M_PCT", 105.0),
            sniper_min_mcap_expansion=_env_float("SNIPER_MIN_MCAP_EXPANSION", 1.12),
            sniper_confirm_hold_seconds=_env_float("SNIPER_CONFIRM_HOLD_SECONDS", 45.0),
            sniper_confirm_hold_min_ratio=_env_float("SNIPER_CONFIRM_HOLD_MIN_RATIO", 0.98),
            sniper_confirm_hold_min_peak_ratio=_env_float("SNIPER_CONFIRM_HOLD_MIN_PEAK_RATIO", 0.92),
            sniper_max_off_15m_high_pct=_env_float("SNIPER_MAX_OFF_15M_HIGH_PCT", 25.0),
            sniper_max_flipper_buyer_ratio=_env_float("SNIPER_MAX_FLIPPER_BUYER_RATIO", 0.30),
            sniper_armed_max_mcap_usd=_env_float("SNIPER_ARMED_MAX_MCAP_USD", 14500.0),
            demote_jup_toptrending_5m=_env_bool("DEMOTE_JUP_TOPTRENDING_5M", True),
            adaptive_hold_enabled=_env_bool("ADAPTIVE_HOLD_ENABLED", True),
            sniper_min_median_buyer_sol=_env_float("SNIPER_MIN_MEDIAN_BUYER_SOL", 0.35),
            sniper_burner_sol_threshold=_env_float("SNIPER_BURNER_SOL_THRESHOLD", 0.20),
            sniper_max_burner_buyer_fraction=_env_float(
                "SNIPER_MAX_BURNER_BUYER_FRACTION", 0.65
            ),
            sniper_min_alert_score=_env_float("SNIPER_MIN_ALERT_SCORE", 64.0),
            sniper_min_catalyst_alert_score=_env_float("SNIPER_MIN_CATALYST_ALERT_SCORE", 72.0),
            sniper_max_alert_score=_env_float("SNIPER_MAX_ALERT_SCORE", 80.9),
            sniper_max_catalyst_alert_score=_env_float("SNIPER_MAX_CATALYST_ALERT_SCORE", 80.9),
            sniper_2d_scoring_enabled=_env_bool("SNIPER_2D_SCORING_ENABLED", True),
            sniper_max_extension_risk=_env_float("SNIPER_MAX_EXTENSION_RISK", 65.0),
            sniper_max_score_cooldown_sec=_env_float("SNIPER_MAX_SCORE_COOLDOWN_SEC", 1800.0),
            sniper_tape_buyer_poll_cooldown_sec=_env_float(
                "SNIPER_TAPE_BUYER_POLL_COOLDOWN_SEC", 20.0
            ),
            sniper_tape_buyer_min_buy_vol_usd=_env_float(
                "SNIPER_TAPE_BUYER_MIN_BUY_VOL_USD", 600.0
            ),
            coiled_mode=_env_bool("COILED_MODE", True),
            coiled_ingest_max_mcap_usd=_env_float("COILED_INGEST_MAX_MCAP_USD", 250000.0),
            coiled_max_mcap_graduated_usd=_env_float("COILED_MAX_MCAP_GRADUATED_USD", 30000.0),
            coiled_armed_max_mcap_graduated_usd=_env_float(
                "COILED_ARMED_MAX_MCAP_GRADUATED_USD", 30000.0
            ),
            coiled_watch_evict_mcap_usd=_env_float("COILED_WATCH_EVICT_MCAP_USD", 310000.0),
            coiled_max_mcap_curve_usd=_env_float("COILED_MAX_MCAP_CURVE_USD", 30000.0),
            coiled_armed_max_mcap_curve_usd=_env_float(
                "COILED_ARMED_MAX_MCAP_CURVE_USD", 30000.0
            ),
            coiled_min_holders=_env_int("COILED_MIN_HOLDERS", 45),
            coiled_min_graduated_liquidity_usd=_env_float(
                "COILED_MIN_GRADUATED_LIQUIDITY_USD", 4500.0
            ),
            coiled_min_graduated_liq_mcap_ratio=_env_float(
                "COILED_MIN_GRADUATED_LIQ_MCAP_RATIO", 0.08
            ),
            coiled_max_graduated_liq_floor_usd=_env_float(
                "COILED_MAX_GRADUATED_LIQ_FLOOR_USD", 18000.0
            ),
            coiled_min_prior_55m_vol_usd=_env_float("COILED_MIN_PRIOR_55M_VOL_USD", 350.0),
            coiled_prefilter_min_buy_vol_1h_usd=_env_float(
                "COILED_PREFILTER_MIN_BUY_VOL_1H_USD", 900.0
            ),
            coiled_prefilter_buy_1h_mcap_ratio=_env_float(
                "COILED_PREFILTER_BUY_1H_MCAP_RATIO", 0.035
            ),
            coiled_prefilter_min_net_inflow_1h_usd=_env_float(
                "COILED_PREFILTER_MIN_NET_INFLOW_1H_USD", 400.0
            ),
            coiled_prefilter_net_1h_mcap_ratio=_env_float(
                "COILED_PREFILTER_NET_1H_MCAP_RATIO", 0.015
            ),
            coiled_prefilter_min_buy_skew_1h=_env_float(
                "COILED_PREFILTER_MIN_BUY_SKEW_1H", 0.58
            ),
            coiled_prefilter_min_buyers_1h=_env_int("COILED_PREFILTER_MIN_BUYERS_1H", 4),
            coiled_prefilter_max_1h_change_pct=_env_float(
                "COILED_PREFILTER_MAX_1H_CHANGE_PCT", 65.0
            ),
            coiled_prefilter_min_1h_change_pct=_env_float(
                "COILED_PREFILTER_MIN_1H_CHANGE_PCT", -12.0
            ),
            coiled_min_prior_55m_buy_usd=_env_float("COILED_MIN_PRIOR_55M_BUY_USD", 600.0),
            coiled_prior_55m_buy_mcap_ratio=_env_float(
                "COILED_PRIOR_55M_BUY_MCAP_RATIO", 0.025
            ),
            coiled_min_net_inflow_1h_usd=_env_float("COILED_MIN_NET_INFLOW_1H_USD", 900.0),
            coiled_net_1h_mcap_ratio=_env_float("COILED_NET_1H_MCAP_RATIO", 0.030),
            coiled_min_buy_skew_1h=_env_float("COILED_MIN_BUY_SKEW_1H", 0.62),
            coiled_min_buyers_1h=_env_int("COILED_MIN_BUYERS_1H", 6),
            coiled_mid_buyers_1h=_env_int("COILED_MID_BUYERS_1H", 9),
            coiled_high_buyers_1h=_env_int("COILED_HIGH_BUYERS_1H", 12),
            coiled_min_pre_pop_55m_change_pct=_env_float(
                "COILED_MIN_PRE_POP_55M_CHANGE_PCT", -10.0
            ),
            coiled_max_pre_pop_55m_change_pct=_env_float(
                "COILED_MAX_PRE_POP_55M_CHANGE_PCT", 45.0
            ),
            coiled_min_price_change_5m_pct=_env_float(
                "COILED_MIN_PRICE_CHANGE_5M_PCT", 10.0
            ),
            coiled_deep_amm_min_price_change_5m_pct=_env_float(
                "COILED_DEEP_AMM_MIN_PRICE_CHANGE_5M_PCT", 8.0
            ),
            coiled_max_price_change_5m_pct=_env_float(
                "COILED_MAX_PRICE_CHANGE_5M_PCT", 95.0
            ),
            coiled_curve_max_price_change_5m_pct=_env_float(
                "COILED_CURVE_MAX_PRICE_CHANGE_5M_PCT", 50.0
            ),
            coiled_curve_max_price_change_1h_pct=_env_float(
                "COILED_CURVE_MAX_PRICE_CHANGE_1H_PCT", 85.0
            ),
            coiled_min_vol_accel_ratio=_env_float("COILED_MIN_VOL_ACCEL_RATIO", 1.6),
            coiled_min_buy_vol_5m_usd=_env_float("COILED_MIN_BUY_VOL_5M_USD", 1400.0),
            coiled_buy_5m_mcap_ratio=_env_float("COILED_BUY_5M_MCAP_RATIO", 0.018),
            coiled_mid_min_buy_vol_5m_usd=_env_float(
                "COILED_MID_MIN_BUY_VOL_5M_USD", 1400.0
            ),
            coiled_mid_buy_5m_mcap_ratio=_env_float(
                "COILED_MID_BUY_5M_MCAP_RATIO", 0.025
            ),
            coiled_min_net_inflow_5m_usd=_env_float("COILED_MIN_NET_INFLOW_5M_USD", 450.0),
            coiled_net_5m_mcap_ratio=_env_float("COILED_NET_5M_MCAP_RATIO", 0.010),
            coiled_min_buyers_5m=_env_int("COILED_MIN_BUYERS_5M", 11),
            coiled_mid_buyers_5m=_env_int("COILED_MID_BUYERS_5M", 11),
            coiled_high_buyers_5m=_env_int("COILED_HIGH_BUYERS_5M", 12),
            coiled_min_buy_skew_5m=_env_float("COILED_MIN_BUY_SKEW_5M", 0.70),
            coiled_max_buy_skew_5m=_env_float("COILED_MAX_BUY_SKEW_5M", 0.90),
            coiled_max_watch_mcap_expansion=_env_float(
                "COILED_MAX_WATCH_MCAP_EXPANSION", 1.85
            ),
            coiled_max_top_holders_delta_pct=_env_float(
                "COILED_MAX_TOP_HOLDERS_DELTA_PCT", 3.0
            ),
            coiled_min_retention_ratio=_env_float("COILED_MIN_RETENTION_RATIO", 0.65),
            coiled_max_single_wallet_share=_env_float("COILED_MAX_SINGLE_WALLET_SHARE", 0.60),
            coiled_min_tape_span_seconds=_env_float("COILED_MIN_TAPE_SPAN_SECONDS", 720.0),
            coiled_tape_poll_cooldown_sec=_env_float(
                "COILED_TAPE_POLL_COOLDOWN_SEC", 45.0
            ),
            coiled_min_alert_score=_env_float("COILED_MIN_ALERT_SCORE", 64.0),
            coiled_max_alert_score=_env_float("COILED_MAX_ALERT_SCORE", 80.9),
            stealth_mode=_env_bool("STEALTH_MODE", False),
            stealth_max_mcap_graduated_usd=_env_float(
                "STEALTH_MAX_MCAP_GRADUATED_USD", 250000.0
            ),
            stealth_max_mcap_curve_usd=_env_float("STEALTH_MAX_MCAP_CURVE_USD", 25000.0),
            stealth_min_curve_holders=_env_int("STEALTH_MIN_CURVE_HOLDERS", 60),
            stealth_min_price_change_5m_pct=_env_float(
                "STEALTH_MIN_PRICE_CHANGE_5M_PCT", -5.0
            ),
            stealth_min_price_change_1h_pct=_env_float(
                "STEALTH_MIN_PRICE_CHANGE_1H_PCT", -8.0
            ),
            stealth_max_price_change_1h_pct=_env_float(
                "STEALTH_MAX_PRICE_CHANGE_1H_PCT", 25.0
            ),
            stealth_max_price_change_24h_pct=_env_float(
                "STEALTH_MAX_PRICE_CHANGE_24H_PCT", 120.0
            ),
            stealth_min_price_change_6h_pct=_env_float(
                "STEALTH_MIN_PRICE_CHANGE_6H_PCT", -45.0
            ),
            stealth_min_buy_vol_1h_usd=_env_float("STEALTH_MIN_BUY_VOL_1H_USD", 1400.0),
            stealth_buy_1h_mcap_ratio=_env_float("STEALTH_BUY_1H_MCAP_RATIO", 0.045),
            stealth_min_net_inflow_1h_usd=_env_float(
                "STEALTH_MIN_NET_INFLOW_1H_USD", 950.0
            ),
            stealth_net_1h_mcap_ratio=_env_float("STEALTH_NET_1H_MCAP_RATIO", 0.035),
            stealth_min_prior_55m_buy_usd=_env_float(
                "STEALTH_MIN_PRIOR_55M_BUY_USD", 900.0
            ),
            stealth_prior_55m_buy_mcap_ratio=_env_float(
                "STEALTH_PRIOR_55M_BUY_MCAP_RATIO", 0.030
            ),
            stealth_min_buy_skew_1h=_env_float("STEALTH_MIN_BUY_SKEW_1H", 0.66),
            stealth_min_live_buy_vol_5m_usd=_env_float(
                "STEALTH_MIN_LIVE_BUY_VOL_5M_USD", 120.0
            ),
            stealth_live_buy_5m_mcap_ratio=_env_float(
                "STEALTH_LIVE_BUY_5M_MCAP_RATIO", 0.004
            ),
            stealth_min_buy_skew_5m=_env_float("STEALTH_MIN_BUY_SKEW_5M", 0.58),
            stealth_min_organic_vol_ratio_1h=_env_float(
                "STEALTH_MIN_ORGANIC_VOL_RATIO_1H", 0.50
            ),
            stealth_min_buyers_1h=_env_int("STEALTH_MIN_BUYERS_1H", 8),
            stealth_mid_buyers_1h=_env_int("STEALTH_MID_BUYERS_1H", 11),
            stealth_high_buyers_1h=_env_int("STEALTH_HIGH_BUYERS_1H", 15),
            stealth_min_retention_ratio=_env_float("STEALTH_MIN_RETENTION_RATIO", 0.72),
            stealth_max_single_wallet_share=_env_float(
                "STEALTH_MAX_SINGLE_WALLET_SHARE", 0.55
            ),
            stealth_min_active_5m_buckets=_env_int("STEALTH_MIN_ACTIVE_5M_BUCKETS", 3),
            stealth_min_tape_span_seconds=_env_float(
                "STEALTH_MIN_TAPE_SPAN_SECONDS", 1080.0
            ),
            stealth_max_off_15m_high_pct=_env_float(
                "STEALTH_MAX_OFF_15M_HIGH_PCT", 15.0
            ),
            stealth_tape_poll_cooldown_sec=_env_float(
                "STEALTH_TAPE_POLL_COOLDOWN_SEC", 60.0
            ),
            stealth_confirm_hold_seconds=_env_float(
                "STEALTH_CONFIRM_HOLD_SECONDS", 180.0
            ),
            stealth_confirm_hold_min_ratio=_env_float(
                "STEALTH_CONFIRM_HOLD_MIN_RATIO", 0.96
            ),
            stealth_min_alert_score=_env_float("STEALTH_MIN_ALERT_SCORE", 65.0),
            stealth_max_alert_score=_env_float("STEALTH_MAX_ALERT_SCORE", 84.9),
            pump_verified_mode=_env_bool("PUMP_VERIFIED_MODE", False),
            pump_verified_stage2_enabled=_env_bool(
                "PUMP_VERIFIED_STAGE2_ENABLED", False
            ),
            pump_verified_poll_interval_sec=_env_float(
                "PUMP_VERIFIED_POLL_INTERVAL_SEC", 10.0
            ),
            pump_verified_mcap_pages_per_tick=_env_int(
                "PUMP_VERIFIED_MCAP_PAGES_PER_TICK", 3
            ),
            pump_verified_watch_scan_batch=_env_int(
                "PUMP_VERIFIED_WATCH_SCAN_BATCH", 6
            ),
            pump_verified_info_ping_enabled=_env_bool(
                "PUMP_VERIFIED_INFO_PING_ENABLED", False
            ),
            pump_verified_info_max_age_sec=_env_float(
                "PUMP_VERIFIED_INFO_MAX_AGE_SEC", 900.0
            ),
            pump_verified_info_max_mcap_usd=_env_float(
                "PUMP_VERIFIED_INFO_MAX_MCAP_USD", 250000.0
            ),
            pump_verified_max_mcap_usd=_env_float("PUMP_VERIFIED_MAX_MCAP_USD", 45000.0),
            pump_verified_armed_max_mcap_usd=_env_float(
                "PUMP_VERIFIED_ARMED_MAX_MCAP_USD", 60000.0
            ),
            pump_verified_min_buy_vol_5m_usd=_env_float(
                "PUMP_VERIFIED_MIN_BUY_VOL_5M_USD", 600.0
            ),
            pump_verified_high_mcap_min_buy_vol_5m_usd=_env_float(
                "PUMP_VERIFIED_HIGH_MCAP_MIN_BUY_VOL_5M_USD", 850.0
            ),
            pump_verified_min_net_inflow_5m_usd=_env_float(
                "PUMP_VERIFIED_MIN_NET_INFLOW_5M_USD", 450.0
            ),
            pump_verified_high_mcap_min_net_inflow_5m_usd=_env_float(
                "PUMP_VERIFIED_HIGH_MCAP_MIN_NET_INFLOW_5M_USD", 650.0
            ),
            pump_verified_min_buyers_5m=_env_int("PUMP_VERIFIED_MIN_BUYERS_5M", 5),
            pump_verified_min_buy_skew_5m=_env_float(
                "PUMP_VERIFIED_MIN_BUY_SKEW_5M", 0.72
            ),
            pump_verified_min_price_change_5m_pct=_env_float(
                "PUMP_VERIFIED_MIN_PRICE_CHANGE_5M_PCT", 8.0
            ),
            pump_verified_max_price_change_5m_pct=_env_float(
                "PUMP_VERIFIED_MAX_PRICE_CHANGE_5M_PCT", 140.0
            ),
            pump_verified_confirm_hold_seconds=_env_float(
                "PUMP_VERIFIED_CONFIRM_HOLD_SECONDS", 25.0
            ),
            pump_verified_confirm_hold_min_ratio=_env_float(
                "PUMP_VERIFIED_CONFIRM_HOLD_MIN_RATIO", 0.96
            ),
            pump_verified_min_alert_score=_env_float(
                "PUMP_VERIFIED_MIN_ALERT_SCORE", 64.0
            ),
            pump_verified_max_alert_score=_env_float(
                "PUMP_VERIFIED_MAX_ALERT_SCORE", 84.9
            ),
            tracked_wallets_enabled=_env_bool("TRACKED_WALLETS_ENABLED", True),
            tracked_wallets_extra=os.environ.get("TRACKED_WALLETS_EXTRA", "").strip(),
            alpha_stream_enabled=_env_bool("ALPHA_STREAM_ENABLED", True),
            alpha_wallets_extra=os.environ.get("ALPHA_WALLETS_EXTRA", "").strip(),
            alpha_stream_max_wallets=_env_int("ALPHA_STREAM_MAX_WALLETS", 25),
            alpha_stream_refresh_interval_sec=_env_float(
                "ALPHA_STREAM_REFRESH_INTERVAL_SEC", 600.0
            ),
            alpha_stream_min_buy_sol=_env_float("ALPHA_STREAM_MIN_BUY_SOL", 0.15),
            alpha_convergence_min_wallets=_env_int("ALPHA_CONVERGENCE_MIN_WALLETS", 2),
            alpha_convergence_window_sec=_env_float(
                "ALPHA_CONVERGENCE_WINDOW_SEC", 600.0
            ),
            alpha_convergence_max_mcap_usd=_env_float(
                "ALPHA_CONVERGENCE_MAX_MCAP_USD", 30000.0
            ),
            alpha_convergence_min_holders=_env_int("ALPHA_CONVERGENCE_MIN_HOLDERS", 25),
            alpha_convergence_max_top_holders_pct=_env_float(
                "ALPHA_CONVERGENCE_MAX_TOP_HOLDERS_PCT", 40.0
            ),
            ignition_exit_watch_enabled=_env_bool("IGNITION_EXIT_WATCH_ENABLED", True),
            ignition_exit_watch_duration_sec=_env_float(
                "IGNITION_EXIT_WATCH_DURATION_SEC", 2700.0
            ),
            ignition_exit_poll_interval_sec=_env_float(
                "IGNITION_EXIT_POLL_INTERVAL_SEC", 12.0
            ),
            ignition_exit_max_active_alerts=_env_int(
                "IGNITION_EXIT_MAX_ACTIVE_ALERTS", 15
            ),
            ignition_exit_min_wallets_dumped=_env_int(
                "IGNITION_EXIT_MIN_WALLETS_DUMPED", 2
            ),
            ignition_exit_wallet_dump_frac=_env_float(
                "IGNITION_EXIT_WALLET_DUMP_FRAC", 0.50
            ),
            ignition_exit_combined_dump_frac=_env_float(
                "IGNITION_EXIT_COMBINED_DUMP_FRAC", 0.60
            ),
            ignition_exit_min_elapsed_sec=_env_float(
                "IGNITION_EXIT_MIN_ELAPSED_SEC", 30.0
            ),
            robinhood_mode=_env_bool("ROBINHOOD_MODE", False),
            robinhood_launchpad_only=_env_bool("ROBINHOOD_LAUNCHPAD_ONLY", True),
            robinhood_rpc_url=os.environ.get(
                "ROBINHOOD_RPC_URL", "https://rpc.mainnet.chain.robinhood.com"
            ).strip()
            or "https://rpc.mainnet.chain.robinhood.com",
            robinhood_rpc_concurrency=_env_int("ROBINHOOD_RPC_CONCURRENCY", 3),
            robinhood_rpc_max_rps=_env_float("ROBINHOOD_RPC_MAX_RPS", 5.0),
            robinhood_min_token_age_minutes=_env_float(
                "ROBINHOOD_MIN_TOKEN_AGE_MINUTES", 90.0
            ),
            robinhood_min_mcap_usd=_env_float("ROBINHOOD_MIN_MCAP_USD", 4000.0),
            robinhood_max_mcap_usd=_env_float("ROBINHOOD_MAX_MCAP_USD", 30000.0),
            robinhood_armed_max_mcap_usd=_env_float(
                "ROBINHOOD_ARMED_MAX_MCAP_USD", 42000.0
            ),
            robinhood_evict_mcap_usd=_env_float("ROBINHOOD_EVICT_MCAP_USD", 45000.0),
            robinhood_min_liquidity_usd=_env_float(
                "ROBINHOOD_MIN_LIQUIDITY_USD", 1500.0
            ),
            robinhood_max_tax_bps=_env_int("ROBINHOOD_MAX_TAX_BPS", 500),
            robinhood_poll_interval_sec=_env_float("ROBINHOOD_POLL_INTERVAL_SEC", 3.0),
            robinhood_warm_poll_interval_sec=_env_float(
                "ROBINHOOD_WARM_POLL_INTERVAL_SEC", 12.0
            ),
            robinhood_sweep_interval_sec=_env_float(
                "ROBINHOOD_SWEEP_INTERVAL_SEC", 20.0
            ),
            birdeye_daily_cu_budget=_env_int("BIRDEYE_DAILY_CU_BUDGET", 82500),
            birdeye_screener_daily_cu=_env_int("BIRDEYE_SCREENER_DAILY_CU", 37500),
            birdeye_turbo_daily_cu=_env_int("BIRDEYE_TURBO_DAILY_CU", 7000),
            birdeye_turbo_hourly_cap=_env_int("BIRDEYE_TURBO_HOURLY_CAP", 400),
            birdeye_txs_daily_cu=_env_int("BIRDEYE_TXS_DAILY_CU", 38000),
            birdeye_cruise_interval_sec=_env_float("BIRDEYE_CRUISE_INTERVAL_SEC", 95.0),
            birdeye_turbo_interval_sec=_env_float("BIRDEYE_TURBO_INTERVAL_SEC", 45.0),
            birdeye_turbo_duration_sec=_env_float("BIRDEYE_TURBO_DURATION_SEC", 50.0),
            birdeye_ws_enabled=_env_bool("BIRDEYE_WS_ENABLED", False),
            health_port=(
                _env_int("KINTSUGI_HEALTH_PORT", 8795)
                if os.environ.get("KINTSUGI_HEALTH_PORT") is not None
                else _env_int("CATALYST_HEALTH_PORT", 8795)
            ),
            raijin_prewarm_url=os.environ.get(
                "RAIJIN_PREWARM_URL", "http://127.0.0.1:43119/v1/prewarm"
            ).strip(),
            raijin_prewarm_token=SecretStr(
                os.environ.get("RAIJIN_PREWARM_TOKEN", "").strip()
            ),
            raijin_prewarm_enriched=_env_bool("RAIJIN_PREWARM_ENRICHED", True),
        )

    def has_birdeye(self) -> bool:
        return bool(self.birdeye_api_key.get_secret_value())

    def has_jupiter(self) -> bool:
        return bool(self.jupiter_api_key.get_secret_value())

    def has_alchemy(self) -> bool:
        val = self.alchemy_rpc_url.get_secret_value()
        return bool(val and "your-key" not in val and "[REDACTED]" not in val)

    def has_telegram(self) -> bool:
        return bool(
            self.telegram_bot_token.get_secret_value()
            and (
                self.telegram_chat_id
                or self.telegram_bridge_chat_id
                or self.alpha_telegram_bridge_chat_id
                or self.telegram_summary_chat_id
            )
        )
