from __future__ import annotations

from dataclasses import dataclass
import time

from src.config import ScannerConfig
from src.models import TokenSnapshot
from src.state import StateStore


@dataclass(slots=True)
class PrefilterVerdict:
    passed: bool
    reason: str
    age_minutes: float = 0.0
    is_proactive_dormant: bool = False
    is_coiled_candidate: bool = False


def required_coiled_graduated_liquidity(mcap_usd: float, cfg: ScannerConfig) -> float:
    return min(
        cfg.coiled_max_graduated_liq_floor_usd,
        max(
            cfg.coiled_min_graduated_liquidity_usd,
            cfg.coiled_min_graduated_liq_mcap_ratio * mcap_usd,
        ),
    )


def evaluate_coiled_prefilter(
    snap: TokenSnapshot,
    cfg: ScannerConfig,
    age_minutes: float,
) -> PrefilterVerdict:
    """
    Evaluates whether a >=90m token (up to $35k on ungraduated curves or up to $250k on
    graduated non-Meteora PumpSwap/Raydium AMM pools) exhibits ongoing 1-hour net-buy
    absorption inside a non-bleeding, non-parabolic consolidation range.
    """
    if not (cfg.coiled_mode or cfg.stealth_mode):
        return PrefilterVerdict(False, "coiled_mode_disabled", age_minutes=age_minutes)

    is_ungraduated_curve = bool(snap.launchpad and not snap.graduated_pool)
    if is_ungraduated_curve:
        if snap.mcap > cfg.coiled_max_mcap_curve_usd:
            return PrefilterVerdict(False, "mcap_above_ceiling", age_minutes=age_minutes)
    elif snap.is_graduated_amm:
        if snap.mcap > cfg.coiled_ingest_max_mcap_usd:
            return PrefilterVerdict(False, "mcap_above_ceiling", age_minutes=age_minutes)
        req_liq = required_coiled_graduated_liquidity(snap.mcap, cfg)
        if snap.liquidity < req_liq:
            return PrefilterVerdict(
                False, "insufficient_coiled_liquidity", age_minutes=age_minutes
            )
    else:
        if snap.mcap > cfg.ingest_max_market_cap_usd:
            return PrefilterVerdict(False, "mcap_above_ceiling", age_minutes=age_minutes)
        if snap.liquidity < cfg.min_liquidity_usd:
            return PrefilterVerdict(False, "insufficient_liquidity", age_minutes=age_minutes)

    prior_55m = max(0.0, snap.vol_1h - snap.vol_5m)
    if prior_55m < cfg.coiled_min_prior_55m_vol_usd:
        return PrefilterVerdict(
            False, "insufficient_prior_absorption", age_minutes=age_minutes
        )

    req_buy_1h = max(
        cfg.coiled_prefilter_min_buy_vol_1h_usd,
        cfg.coiled_prefilter_buy_1h_mcap_ratio * snap.mcap,
    )
    if snap.buy_vol_1h < req_buy_1h:
        return PrefilterVerdict(False, "insufficient_1h_buy_vol", age_minutes=age_minutes)

    req_net_1h = max(
        cfg.coiled_prefilter_min_net_inflow_1h_usd,
        cfg.coiled_prefilter_net_1h_mcap_ratio * snap.mcap,
    )
    if snap.net_buy_1h < req_net_1h:
        return PrefilterVerdict(
            False, "insufficient_1h_net_inflow", age_minutes=age_minutes
        )

    if snap.buy_skew_1h < cfg.coiled_prefilter_min_buy_skew_1h:
        return PrefilterVerdict(False, "weak_1h_buy_skew", age_minutes=age_minutes)

    req_buyers_1h = max(
        cfg.coiled_prefilter_min_buyers_1h,
        7 if snap.mcap > 50000.0 else 4,
    )
    eff_buyers_1h = max(snap.num_organic_buyers_1h, snap.num_net_buyers_1h)
    if eff_buyers_1h < req_buyers_1h:
        return PrefilterVerdict(False, "insufficient_1h_buyers", age_minutes=age_minutes)

    if (
        snap.price_change_1h < cfg.coiled_prefilter_min_1h_change_pct
        or snap.price_change_1h > cfg.coiled_prefilter_max_1h_change_pct
    ):
        return PrefilterVerdict(False, "uncoiled_1h_price_range", age_minutes=age_minutes)

    if snap.price_change_24h > 180.0:
        return PrefilterVerdict(False, "extended_24h_run", age_minutes=age_minutes)

    return PrefilterVerdict(
        True,
        "coiled_absorption_candidate",
        age_minutes=age_minutes,
        is_coiled_candidate=True,
    )


def evaluate_prefilter(
    snap: TokenSnapshot,
    cfg: ScannerConfig,
    store: StateStore,
    now_ts: float | None = None,
    proactive_catalyst: bool = False,
    has_catalyst: bool = False,
    pump_verified: bool = False,
) -> PrefilterVerdict:
    """
    Evaluates Age >= 90m, Contract/Holder sanity, and TWO intake paths:
      1) Classic Sub-$25k Dormancy Revival (same-day lore & deep-sleep / multi-wave OGs)
      2) Coiled Absorption Base (curves <= $35k, graduated non-Meteora AMM pools <= $250k)
    """
    now = now_ts if now_ts is not None else time.time()

    sym_clean = (snap.symbol or "").strip()
    name_clean = (snap.name or "").strip()
    if not sym_clean or (sym_clean.upper() == "UNKNOWN" and not name_clean):
        return PrefilterVerdict(False, "missing_metadata")

    if cfg.avoid_meteora and snap.is_meteora_launchpad and not cfg.meteora_quote_gate_enabled:
        return PrefilterVerdict(
            False, "meteora_launchpad", age_minutes=snap.age_minutes(now) or 0.0
        )

    age_min = snap.age_minutes(now)
    if age_min is None:
        return PrefilterVerdict(False, "missing_created_at")

    if age_min < cfg.min_token_age_minutes:
        if snap.created_at_ts is not None:
            store.mark_young_fast(snap.mint, snap.created_at_ts, cfg.min_token_age_minutes)
        return PrefilterVerdict(False, "too_young", age_minutes=age_min)

    if snap.mcap < cfg.min_market_cap_usd:
        return PrefilterVerdict(False, "mcap_below_floor", age_minutes=age_min)

    # Contract & holder trap checks apply universally before any MCap / coiled routing
    if not snap.mint_authority_disabled or not snap.freeze_authority_disabled:
        return PrefilterVerdict(False, "unsafe_authorities", age_minutes=age_min)

    if snap.dev_balance_pct > cfg.max_dev_balance_pct:
        return PrefilterVerdict(False, "high_dev_balance", age_minutes=age_min)

    is_ungraduated_curve = bool(snap.launchpad and not snap.graduated_pool)
    if snap.top_holders_pct > cfg.max_top_holders_pct and not is_ungraduated_curve:
        return PrefilterVerdict(False, "concentrated_holders", age_minutes=age_min)

    if pump_verified and cfg.pump_verified_mode:
        max_ver_mc = max(cfg.pump_verified_max_mcap_usd, cfg.pump_verified_armed_max_mcap_usd)
        if snap.mcap > max_ver_mc:
            return PrefilterVerdict(False, "mcap_above_ceiling", age_minutes=age_min)
        if not is_ungraduated_curve and 0.0 < snap.liquidity < cfg.min_liquidity_usd:
            return PrefilterVerdict(False, "insufficient_liquidity", age_minutes=age_min)
        return PrefilterVerdict(
            True,
            "pump_verified_candidate",
            age_minutes=age_min,
            is_proactive_dormant=(snap.vol_5m < 25.0),
        )

    # Pure Two-Stage Accumulation Mode (revival_mode = False): route directly to 1h absorption prefilter
    if not cfg.revival_mode:
        if proactive_catalyst:
            return PrefilterVerdict(False, "revival_mode_disabled", age_minutes=age_min)
        return evaluate_coiled_prefilter(snap, cfg, age_min)

    # Above-$25k MCap tokens are strictly reserved for non-proactive Coiled Absorption setups
    if snap.mcap > cfg.ingest_max_market_cap_usd:
        if proactive_catalyst or not (cfg.coiled_mode or cfg.stealth_mode):
            return PrefilterVerdict(False, "mcap_above_ceiling", age_minutes=age_min)
        return evaluate_coiled_prefilter(snap, cfg, age_min)

    # Bonding curves before graduation may report liquidity=0 transiently while still liquid;
    # migrated/AMM pools must meet min_liquidity_usd.
    if not is_ungraduated_curve and snap.liquidity < cfg.min_liquidity_usd:
        return PrefilterVerdict(False, "insufficient_liquidity", age_minutes=age_min)

    is_same_day = age_min < 1440.0  # < 24 hours
    prior_55m = max(0.0, snap.vol_1h - snap.vol_5m)

    # Special path: Proactive OG match caught via keyword burst BEFORE human bidding starts.
    # Allows multi-day OGs that had an earlier wave >1h ago as long as the past 55m was quiet!
    if proactive_catalyst and snap.vol_5m < 150.0:
        if prior_55m <= cfg.same_day_prior_hour_max_vol_usd and snap.price_change_1h > -45.0:
            label = (
                "proactive_sameday_dormant"
                if is_same_day
                else "proactive_older_dormant"
            )
            return PrefilterVerdict(
                True, label, age_minutes=age_min, is_proactive_dormant=True
            )
        return PrefilterVerdict(
            False,
            "sameday_not_quiet" if is_same_day else "older_not_quiet",
            age_minutes=age_min,
        )

    def _fallback_coiled_or(default_reason: str) -> PrefilterVerdict:
        if not proactive_catalyst and cfg.coiled_mode:
            coiled = evaluate_coiled_prefilter(snap, cfg, age_min)
            if coiled.passed:
                return coiled
        return PrefilterVerdict(False, default_reason, age_minutes=age_min)

    # Active wakeup path: must show meaningful wakeup orderflow (>= $25 5m vol), unless quietly coiling in 1h
    if snap.vol_5m <= 0.0:
        return _fallback_coiled_or("zero_5m_volume")
    if snap.vol_5m < 25.0:
        return _fallback_coiled_or("dust_5m_volume")

    net_buy_5m = snap.buy_vol_5m - snap.sell_vol_5m
    min_prefilter_skew = (
        0.55 if (net_buy_5m >= 250.0 and snap.price_change_5m >= 15.0) else 0.58
    )
    if snap.buy_skew_5m < min_prefilter_skew:
        return _fallback_coiled_or("weak_buy_skew")

    ratio_1h = snap.vol_5m / (snap.vol_1h + 1.0)
    quiet_prior_hour = (
        prior_55m <= cfg.same_day_prior_hour_max_vol_usd or ratio_1h >= 0.75
    )
    catalyst_flag = proactive_catalyst or has_catalyst

    if is_same_day:
        # Same-Day Lore (<24h): ignore 24h launch volume, check minutes -60..-5 quietness
        if not quiet_prior_hour:
            return _fallback_coiled_or("sameday_active_chop_or_bleed")
        min_5m_chg = 2.5 if catalyst_flag else 5.0
        if snap.price_change_5m < min_5m_chg:
            return _fallback_coiled_or("sameday_weak_price_impulse")
        return PrefilterVerdict(True, "sameday_wakeup_candidate", age_minutes=age_min)

    # Multi-Day / Multi-Month / Multi-Year OG (>=24h):
    # Pass EITHER classic 24h deep-sleep OR multi-wave dormancy (quiet prior hour after an earlier wave)
    prior_23h = max(0.0, snap.vol_24h - snap.vol_1h)
    ratio_24h = snap.vol_5m / (snap.vol_24h + 1.0)
    quiet_prior_day = (
        prior_23h <= cfg.older_prior_day_max_vol_usd or ratio_24h >= 0.65
    )
    if not (quiet_prior_day or quiet_prior_hour):
        return _fallback_coiled_or("older_active_chop_or_bleed")

    min_older_5m_chg = 2.0 if catalyst_flag else 3.0
    if snap.price_change_5m < min_older_5m_chg or snap.price_change_1h < -35.0:
        return _fallback_coiled_or("older_negative_momentum")

    return PrefilterVerdict(True, "older_wakeup_candidate", age_minutes=age_min)
