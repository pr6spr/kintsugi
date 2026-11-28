from __future__ import annotations

from dataclasses import dataclass
import math


@dataclass(slots=True)
class RevivalScoreBreakdown:
    dormancy_pts: float
    buyers_pts: float
    skew_pts: float
    catalyst_pts: float
    total_score: float
    label: str
    inflow_pts: float = 0.0
    velocity_pts: float = 0.0
    mcap_pts: float = 0.0
    community_pts: float = 0.0
    quality_score: float = 0.0
    extension_risk: float = 0.0


def compute_revival_score(
    silence_minutes: float,
    organic_buyers_5m: int,
    buy_skew_5m: float,
    catalyst_echo: bool,
    mcap_usd: float = 4500.0,
    net_buy_5m_usd: float = 500.0,
    og_rank: int | None = None,
    holder_count: int = 0,
    price_change_5m: float = 30.0,
    price_change_1h: float = 0.0,
    watch_expansion: float = 1.0,
    lane_max_mcap_usd: float = 14500.0,
    median_buyer_sol: float = 0.0,
    terminal_diversity: int = 0,
    alpha_wallet_hits: int = 0,
    paid_cto_fresh: bool = False,
) -> RevivalScoreBreakdown:
    """
    Econometrically Calibrated v4 Revival Conviction Score (0-100):
      - Dormancy Sweet-Spot (0..10):  Peaks at 1h-24h flatline (10 pts), tapers on >7d bagholder relics
      - 5m Net Dollar Inflow (0..28): 28 * min(1, sqrt(max(0, net_buy_5m_usd) / 1500))  [OLS t=+2.54]
      - 5m Price Velocity (0..20):    20 * min(1, max(0, price_change_5m) / 70)         [OLS t=+3.70]
      - Accumulating Buyers (0..22):  22 * min(1, organic_buyers_5m / 9)
      - Buy Skew Above 50% (0..8):    8 * clamp((buy_skew_5m - 0.50) / 0.45, 0, 1)
      - Early Curve MCap (-10..+6):   +6 at <=$5k, 0 at $8k, down to -10 at >=$13.5k    [OLS t=+1.82]
      - Catalyst & Community (0..12):
          * Catalyst OG: +8.0 (OG #1-#3), +5.5 (OG #4-#8), +3.5 (other) + 0..4 community pts
          * Organic:     0..8.0 pts from sticky community holder base ((holders - 40) / 180)
    """
    s = max(1.0, silence_minutes)
    if s < 30.0:
        dormancy_pts = 5.0 * (s / 30.0)
    elif s < 60.0:
        dormancy_pts = 5.0 + 5.0 * ((s - 30.0) / 30.0)
    elif s <= 1440.0:
        dormancy_pts = 10.0
    elif s <= 10080.0:
        dormancy_pts = 10.0 - 3.0 * ((s - 1440.0) / (10080.0 - 1440.0))
    else:
        dormancy_pts = max(4.0, 7.0 - 3.0 * min(1.0, (s - 10080.0) / (30.0 * 1440.0)))

    inflow_pts = 28.0 * min(1.0, math.sqrt(max(0.0, net_buy_5m_usd) / 1500.0))

    pc = max(0.0, price_change_5m)
    if pc <= 220.0:
        velocity_pts = 20.0 * min(1.0, pc / 70.0)
    else:
        velocity_pts = max(10.0, 20.0 - 10.0 * min(1.0, (pc - 220.0) / 150.0))

    buyers_pts = 22.0 * min(1.0, max(0, organic_buyers_5m) / 9.0)
    skew_pts = 8.0 * max(0.0, min(1.0, (buy_skew_5m - 0.50) / 0.45))

    if mcap_usd <= 5000.0:
        mcap_pts = 6.0
    elif mcap_usd <= 8000.0:
        mcap_pts = 6.0 * (1.0 - (mcap_usd - 5000.0) / 3000.0)
    else:
        mcap_pts = -8.0 * min(1.0, (mcap_usd - 8000.0) / 5500.0)
        # Deep-community revivals (>=500 sticky holders, e.g. SI 730h / Optimistic 1,853h)
        # naturally hold a $10k-$16k residual floor rather than a late bonding-curve chase:
        if not catalyst_echo and holder_count >= 500:
            mcap_pts *= 0.35

    if catalyst_echo:
        if og_rank is not None and og_rank <= 3:
            catalyst_pts = 8.0
        elif og_rank is not None and og_rank <= 8:
            catalyst_pts = 5.5
        else:
            catalyst_pts = 3.5
        community_pts = (
            4.0 * min(1.0, (holder_count - 15) / 150.0) if holder_count > 15 else 0.0
        )
    else:
        catalyst_pts = 0.0
        community_pts = (
            1.0 + 7.0 * min(1.0, (holder_count - 10) / 180.0)
            if holder_count >= 10
            else 0.0
        )

    raw_total = (
        dormancy_pts
        + buyers_pts
        + skew_pts
        + inflow_pts
        + velocity_pts
        + mcap_pts
        + catalyst_pts
        + community_pts
    )
    total = round(max(0.0, min(100.0, raw_total)), 1)

    # v7.0 2D Scoring:
    # 1) `quality_score` (0..100, strictly monotonic — NO upper cap):
    #    Dormancy (0..10) + Inflow (0..24) + Buyers (0..22) + Skew (0..8)
    #    + Holders/Community (0..12) + Buyer SOL & Terminal Diversity (0..10)
    #    + Alpha-wallet / Paid-CTO / OG Catalyst Bonus (0..14)
    q_inflow = 24.0 * min(1.0, math.sqrt(max(0.0, net_buy_5m_usd) / 1500.0))
    q_community = (
        min(12.0, 2.0 + 10.0 * min(1.0, max(0, holder_count - 20) / 220.0))
        if holder_count >= 20
        else 0.0
    )
    # Strictly monotonic SOL & terminal sub-scores: neutral baseline (1.5 each) when RPC
    # telemetry has not yet been fetched so observing real non-burner buyers (>= 0.35 SOL)
    # or >= 1 retail terminal NEVER reduces quality_score below the pre-RPC baseline.
    if median_buyer_sol <= 0.0:
        q_sol = 1.5
    elif median_buyer_sol < 0.35:
        q_sol = 1.5 * (median_buyer_sol / 0.35)
    else:
        q_sol = 1.5 + 3.5 * min(1.0, (median_buyer_sol - 0.35) / 2.15)
    if terminal_diversity <= 0:
        q_term = 1.5
    else:
        q_term = min(5.0, 1.5 + 3.5 * min(1.0, terminal_diversity / 3.0))
    q_bonus = min(
        14.0,
        min(8.0, max(0, alpha_wallet_hits) * 4.0)
        + (6.0 if paid_cto_fresh else 0.0)
        + (catalyst_pts * 0.75),
    )
    quality_score = round(
        max(
            0.0,
            min(
                100.0,
                dormancy_pts
                + q_inflow
                + buyers_pts
                + skew_pts
                + q_community
                + q_sol
                + q_term
                + q_bonus,
            ),
        ),
        1,
    )

    # 2) `extension_risk` (0..100, hard gate <= 65.0):
    #    MCap vs lane ceiling (0..40) + Watch/5m expansion (0..30)
    #    + 5m over-extension (0..20 + parabolic >95% spike guard) + 1h pre-pump (0..10)
    mc_span = max(1000.0, lane_max_mcap_usd - 5500.0)
    ext_mcap = 40.0 * max(0.0, min(1.0, (mcap_usd - 5500.0) / mc_span))
    eff_exp = max(watch_expansion, 1.0 + max(0.0, price_change_5m) / 100.0)
    ext_exp = 30.0 * max(0.0, min(1.0, (eff_exp - 1.15) / 1.10))
    ext_5m = 20.0 * max(0.0, min(1.0, (price_change_5m - 35.0) / 65.0))
    if price_change_5m > 95.0:
        ext_5m += min(18.0, (price_change_5m - 95.0) * 1.8)
    ext_1h = 10.0 * max(0.0, min(1.0, (price_change_1h - 45.0) / 90.0))
    extension_risk = round(
        max(0.0, min(100.0, ext_mcap + ext_exp + ext_5m + ext_1h)),
        1,
    )

    if catalyst_echo and total >= 72.0:
        label = "HIGH CONVICTION CATALYST"
    elif catalyst_echo:
        label = "CATALYST REVIVAL"
    elif total >= 70.0:
        label = "HIGH CONVICTION REVIVAL"
    elif total >= 62.0:
        label = "STRONG ORGANIC REVIVAL"
    else:
        label = "EARLY REVIVAL WAKEUP"

    return RevivalScoreBreakdown(
        dormancy_pts=round(dormancy_pts, 1),
        buyers_pts=round(buyers_pts, 1),
        skew_pts=round(skew_pts, 1),
        catalyst_pts=round(catalyst_pts, 1),
        total_score=total,
        label=label,
        inflow_pts=round(inflow_pts, 1),
        velocity_pts=round(velocity_pts, 1),
        mcap_pts=round(mcap_pts, 1),
        community_pts=round(community_pts, 1),
        quality_score=quality_score,
        extension_risk=extension_risk,
    )
