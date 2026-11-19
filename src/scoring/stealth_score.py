from __future__ import annotations

import math

from src.scoring.revival_score import RevivalScoreBreakdown


def compute_stealth_accumulation_score(
    *,
    mcap_usd: float,
    liquidity_usd: float,
    is_graduated_amm: bool,
    net_buy_1h_usd: float,
    buy_vol_5m_usd: float,
    buy_vol_6h_usd: float = 0.0,
    sell_vol_6h_usd: float = 0.0,
    buy_skew_1h: float = 0.70,
    effective_buyers_1h: int = 10,
    num_net_buyers_6h: int = 0,
    price_change_1h: float = 5.0,
    active_5m_buckets: int = 3,
    retention_ratio: float = 0.78,
    holder_count: int = 0,
    holder_delta: int = 0,
) -> RevivalScoreBreakdown:
    """
    MCap-Neutral Pre-Breakout Stealth Accumulation Score (0-100), calibrated to [65.0, 84.9]
    across $5k-$250k MCap:
      - Supply-Absorption Divergence (dormancy_pts, 0..16.5): Tight 1h floor [-3%, +12%] while absorbing supply
      - Relative Float Absorption (inflow_pts, 0..21.0): 1h net buy / MCap (0..17.5) + 6h persistence (0..3.5)
      - Retained Cohort Breadth (buyers_pts, 0..18.5): 1h buyers (0..11.5) + tape retention bonus (0..7.0)
      - Spaced DCA Cadence (velocity_pts, 0..11.0): Active 5m buy buckets (0..7.5) + live 5m bidding (0..3.5)
      - 1h Buy Dominance (skew_pts, 0..7.5): Mapped above 60% 1h skew
      - Pool Liquidity Health (mcap_pts, -4..+5.0): Rewards AMM LP depth without penalizing $50k-$250k MCap
      - Sticky Community & Holder Growth (community_pts, 0..5.0): Base holders + watchlist holder_delta
    """
    if -3.0 <= price_change_1h <= 12.0:
        divergence_pts = 16.5
    elif price_change_1h > 12.0:
        divergence_pts = max(8.0, 16.5 - 8.5 * min(1.0, (price_change_1h - 12.0) / 13.0))
    else:
        divergence_pts = max(8.0, 16.5 - 8.5 * min(1.0, (-3.0 - price_change_1h) / 6.0))

    norm_mc = max(8000.0, mcap_usd)
    abs_1h_ratio = max(0.0, net_buy_1h_usd) / norm_mc
    inflow_1h_pts = 17.5 * min(1.0, math.sqrt(abs_1h_ratio / 0.085))

    persist_6h_pts = 0.0
    if buy_vol_6h_usd > sell_vol_6h_usd * 1.05 and buy_vol_6h_usd > 0.0:
        persist_6h_pts += 2.0
    if num_net_buyers_6h > effective_buyers_1h:
        persist_6h_pts += 1.5
    inflow_pts = inflow_1h_pts + persist_6h_pts

    target_1h_buyers = 11.0 if mcap_usd <= 35000.0 else (15.0 if mcap_usd <= 100000.0 else 19.0)
    breadth_pts = 11.5 * min(1.0, max(0, effective_buyers_1h) / target_1h_buyers)
    ret_bonus = 7.0 * min(1.0, max(0.0, (retention_ratio - 0.68) / 0.24))
    buyers_pts = breadth_pts + ret_bonus

    bucket_pts = 7.5 * min(1.0, max(0, active_5m_buckets) / 4.5)
    live_bid_target = max(220.0, 0.008 * mcap_usd)
    live_bid_pts = 3.5 * min(1.0, max(0.0, buy_vol_5m_usd) / live_bid_target)
    velocity_pts = bucket_pts + live_bid_pts

    skew_pts = 7.5 * max(0.0, min(1.0, (buy_skew_1h - 0.60) / 0.28))

    if is_graduated_amm:
        liq_ratio = liquidity_usd / max(1.0, mcap_usd)
        if liquidity_usd >= 25000.0 or liq_ratio >= 0.18:
            mcap_pts = 5.0
        elif liq_ratio >= 0.12:
            mcap_pts = 3.0 + 2.0 * ((liq_ratio - 0.12) / 0.06)
        elif liq_ratio >= 0.08:
            mcap_pts = 1.5 + 1.5 * ((liq_ratio - 0.08) / 0.04)
        else:
            mcap_pts = -4.0 * min(1.0, (0.08 - liq_ratio) / 0.05)
    else:
        if mcap_usd <= 15000.0:
            mcap_pts = 4.5
        elif mcap_usd <= 25000.0:
            mcap_pts = 2.0 + 2.5 * (1.0 - (mcap_usd - 15000.0) / 10000.0)
        else:
            mcap_pts = -3.0 * min(1.0, (mcap_usd - 25000.0) / 8000.0)

    base_comm = 3.5 * min(1.0, max(0, holder_count - 40) / 260.0) if holder_count > 40 else 0.0
    delta_comm = 1.5 * min(1.0, max(0, holder_delta) / 10.0) if holder_delta > 0 else 0.0
    community_pts = base_comm + delta_comm

    raw_total = (
        divergence_pts
        + inflow_pts
        + buyers_pts
        + velocity_pts
        + skew_pts
        + mcap_pts
        + community_pts
    )
    total = round(max(0.0, min(100.0, raw_total)), 1)

    return RevivalScoreBreakdown(
        dormancy_pts=round(divergence_pts, 1),
        buyers_pts=round(buyers_pts, 1),
        skew_pts=round(skew_pts, 1),
        catalyst_pts=0.0,
        total_score=total,
        label="STEALTH ACCUMULATION",
        inflow_pts=round(inflow_pts, 1),
        velocity_pts=round(velocity_pts, 1),
        mcap_pts=round(mcap_pts, 1),
        community_pts=round(community_pts, 1),
    )
