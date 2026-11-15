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
    )
