from __future__ import annotations

import math

from src.scoring.revival_score import RevivalScoreBreakdown


def compute_pre_pop_55m_change_pct(price_change_1h: float, price_change_5m: float) -> float:
    """
    Exact compound decomposition of the 55-minute price change immediately preceding
    the current 5m candle:
        (1 + r_1h) = (1 + r_pre55m) * (1 + r_5m)
    Separates tight 55m accumulation boxes ([-10%, +45%]) from tokens that already
    pumped +90% earlier in the hour and are merely printing a late bounce.
    """
    denom = max(0.10, 1.0 + price_change_5m / 100.0)
    numer = max(0.05, 1.0 + price_change_1h / 100.0)
    return ((numer / denom) - 1.0) * 100.0


def compute_coiled_breakout_score(
    *,
    mcap_usd: float,
    liquidity_usd: float,
    is_graduated_amm: bool,
    net_buy_1h_usd: float,
    net_buy_5m_usd: float,
    buy_skew_1h: float,
    buy_skew_5m: float,
    effective_buyers_1h: int,
    effective_buyers_5m: int,
    price_change_1h: float,
    price_change_5m: float,
    vol_accel_ratio: float,
    holder_count: int = 0,
    holder_delta: int = 0,
    retention_ratio: float = 0.75,
    watch_expansion: float = 1.0,
    lane_max_mcap_usd: float = 30000.0,
    median_buyer_sol: float = 0.0,
    terminal_diversity: int = 0,
    alpha_wallet_hits: int = 0,
    paid_cto_fresh: bool = False,
) -> RevivalScoreBreakdown:
    """
    MCap-Neutral Coiled Breakout Conviction Score (0-100), calibrated so clean +8%..+40%
    box breakouts across $5k-$250k MCap land squarely inside [64.0, 80.9] while >+75%
    exhaustion blowoff candles push >= 81.0 (`score_above_sniper_max`):
      - Box Compression (dormancy_pts, 0..12): Rewards tight pre-pop 55m absorption range
      - Relative Float Absorption (inflow_pts, 0..24): 1h net buy / MCap + 5m breakout net buy / MCap
      - Accumulating Cohort Breadth (buyers_pts, 0..18): 1h & 5m buyers weighted by tape retention
      - Breakout Velocity & Accel (velocity_pts, 0..18): 5m impulse (0..13) + 5m/1h pace multiple (0..5)
      - Dual-Horizon Skew (skew_pts, 0..8): 60% 1h skew + 40% 5m skew
      - Pool Liquidity Health (mcap_pts, -4..+4.5): Rewards LP depth without penalizing $50k-$250k MCap
      - Sticky Community & Holder Growth (community_pts, 0..6.5): Base holders + watchlist holder_delta
    """
    pre_55m = compute_pre_pop_55m_change_pct(price_change_1h, price_change_5m)
    if -4.0 <= pre_55m <= 20.0:
        compression_pts = 12.0
    elif pre_55m > 20.0:
        compression_pts = max(4.0, 12.0 - 8.0 * min(1.0, (pre_55m - 20.0) / 25.0))
    else:
        compression_pts = max(4.0, 12.0 - 8.0 * min(1.0, (-4.0 - pre_55m) / 10.0))

    norm_mc_1h = max(8000.0, mcap_usd)
    norm_mc_5m = max(6000.0, mcap_usd)
    abs_1h_ratio = max(0.0, net_buy_1h_usd) / norm_mc_1h
    abs_5m_ratio = max(0.0, net_buy_5m_usd) / norm_mc_5m
    inflow_1h_pts = 14.0 * min(1.0, math.sqrt(abs_1h_ratio / 0.10))
    inflow_5m_pts = 10.0 * min(1.0, math.sqrt(abs_5m_ratio / 0.032))
    inflow_pts = inflow_1h_pts + inflow_5m_pts

    ret_mult = max(0.82, min(1.0, 0.82 + 0.18 * max(0.0, (retention_ratio - 0.65) / 0.25)))
    target_1h_buyers = 12.0 if mcap_usd <= 35000.0 else (18.0 if mcap_usd <= 100000.0 else 22.0)
    target_5m_buyers = 7.0 if mcap_usd <= 35000.0 else (9.0 if mcap_usd <= 100000.0 else 12.0)
    raw_buyers_pts = (
        11.0 * min(1.0, max(0, effective_buyers_1h) / target_1h_buyers)
        + 7.0 * min(1.0, max(0, effective_buyers_5m) / target_5m_buyers)
    )
    buyers_pts = min(18.0, raw_buyers_pts * ret_mult)

    pc5 = max(0.0, price_change_5m)
    impulse_pts = 13.0 * min(1.0, pc5 / 78.0)
    accel_pts = 5.0 * min(1.0, max(0.0, vol_accel_ratio - 1.2) / 3.2)
    velocity_pts = impulse_pts + accel_pts

    # Healthy 2-way market skew peaks at 72%-86% (8.0 pts) and tapers above 88% (4.0 pts at 100%)
    # so 1-sided bot/wash buy-only spikes (0/6 >= 1.5x in v6.0) never outscore real 2-way flow.
    blended_skew = 0.60 * buy_skew_1h + 0.40 * buy_skew_5m
    if blended_skew <= 0.86:
        skew_pts = 8.0 * max(0.0, min(1.0, (blended_skew - 0.55) / 0.25))
    elif blended_skew <= 0.88:
        skew_pts = 8.0
    else:
        skew_pts = max(4.0, 8.0 - 4.0 * min(1.0, (blended_skew - 0.88) / 0.12))

    if is_graduated_amm:
        liq_ratio = liquidity_usd / max(1.0, mcap_usd)
        if liquidity_usd >= 25000.0 or liq_ratio >= 0.22:
            mcap_pts = 4.5
        elif liq_ratio >= 0.12:
            mcap_pts = 1.5 + 3.0 * ((liq_ratio - 0.12) / 0.10)
        elif liq_ratio >= 0.08:
            mcap_pts = 1.5 * ((liq_ratio - 0.08) / 0.04)
        else:
            mcap_pts = -4.0 * min(1.0, (0.08 - liq_ratio) / 0.05)
    else:
        if mcap_usd <= 12000.0:
            mcap_pts = 4.5
        elif mcap_usd <= 22000.0:
            mcap_pts = 4.5 * (1.0 - (mcap_usd - 12000.0) / 10000.0)
        else:
            mcap_pts = -4.0 * min(1.0, (mcap_usd - 22000.0) / 13000.0)

    base_comm = 5.0 * min(1.0, max(0, holder_count - 30) / 270.0) if holder_count > 30 else 0.0
    delta_comm = 1.5 * min(1.0, max(0, holder_delta) / 10.0) if holder_delta > 0 else 0.0
    community_pts = base_comm + delta_comm

    raw_total = (
        compression_pts
        + inflow_pts
        + buyers_pts
        + velocity_pts
        + skew_pts
        + mcap_pts
        + community_pts
    )
    total = round(max(0.0, min(100.0, raw_total)), 1)

    q_bonus = min(
        14.0,
        min(8.0, max(0, alpha_wallet_hits) * 4.0)
        + (6.0 if paid_cto_fresh else 0.0)
        + (3.0 if median_buyer_sol >= 1.0 else 0.0)
        + (2.0 if terminal_diversity >= 2 else 0.0),
    )
    quality_score = round(
        max(0.0, min(100.0, raw_total - impulse_pts * 0.35 + q_bonus)),
        1,
    )
    mc_span = max(2000.0, lane_max_mcap_usd - 8000.0)
    ext_mcap = 40.0 * max(0.0, min(1.0, (mcap_usd - 8000.0) / mc_span))
    eff_exp = max(watch_expansion, 1.0 + max(0.0, price_change_5m) / 100.0)
    ext_exp = 30.0 * max(0.0, min(1.0, (eff_exp - 1.15) / 0.85))
    ext_5m = 20.0 * max(0.0, min(1.0, (price_change_5m - 30.0) / 60.0))
    ext_1h = 10.0 * max(0.0, min(1.0, (price_change_1h - 45.0) / 70.0))
    extension_risk = round(
        max(0.0, min(100.0, ext_mcap + ext_exp + ext_5m + ext_1h)),
        1,
    )

    return RevivalScoreBreakdown(
        dormancy_pts=round(compression_pts, 1),
        buyers_pts=round(buyers_pts, 1),
        skew_pts=round(skew_pts, 1),
        catalyst_pts=0.0,
        total_score=total,
        label="COILED BREAKOUT",
        inflow_pts=round(inflow_pts, 1),
        velocity_pts=round(velocity_pts, 1),
        mcap_pts=round(mcap_pts, 1),
        community_pts=round(community_pts, 1),
        quality_score=quality_score,
        extension_risk=extension_risk,
    )
