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
) -> RevivalScoreBreakdown:
    """
    Data-Calibrated v3 Sniper Revival Conviction Score (0-100):
      - Dormancy Depth (0..22):       22 * min(1, log10(max(1, silence_min)) / 4.5)
      - Buyer Breadth (0..26):        26 * min(1, organic_buyers_5m / 8)
      - Buy Skew (0..14):             14 * clamp(buy_skew_5m, 0, 1)
      - Net 5m Inflow (0..16):        16 * min(1, max(0, net_buy_5m_usd) / 1500)
      - Early MCap Edge (-10..+6):    +6 at <=$5k, 0 at $7.5k, down to -10 at >=$15k
      - Catalyst / Community (0..16):
          * Catalyst OG: +16 (OG #1-#3), +12 (OG #4-#8), +8 (other)
          * Organic:     0..15 pts from sticky community holder base ((holders - 40) / 260)
    """
    safe_silence = max(1.0, silence_minutes)
    dormancy_pts = 22.0 * min(1.0, math.log10(safe_silence) / 4.5)
    buyers_pts = 26.0 * min(1.0, max(0, organic_buyers_5m) / 8.0)
    skew_pts = 14.0 * max(0.0, min(1.0, buy_skew_5m))
    inflow_pts = 16.0 * min(1.0, max(0, net_buy_5m_usd) / 1500.0)

    if mcap_usd <= 5000.0:
        mcap_pts = 6.0
    elif mcap_usd <= 7500.0:
        mcap_pts = 6.0 * (1.0 - (mcap_usd - 5000.0) / 2500.0)
    else:
        mcap_pts = -10.0 * min(1.0, (mcap_usd - 7500.0) / 7500.0)

    community_pts = 0.0
    if not catalyst_echo:
        catalyst_pts = 0.0
        if holder_count > 40:
            community_pts = 15.0 * min(1.0, (holder_count - 40) / 260.0)
    elif og_rank is not None and og_rank <= 3:
        catalyst_pts = 16.0
    elif og_rank is not None and og_rank <= 8:
        catalyst_pts = 12.0
    else:
        catalyst_pts = 8.0

    raw_total = (
        dormancy_pts
        + buyers_pts
        + skew_pts
        + inflow_pts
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
        catalyst_pts=catalyst_pts,
        total_score=total,
        label=label,
        inflow_pts=round(inflow_pts, 1),
        mcap_pts=round(mcap_pts, 1),
        community_pts=round(community_pts, 1),
    )
