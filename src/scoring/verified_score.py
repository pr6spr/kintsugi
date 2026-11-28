from __future__ import annotations

import math

from src.scoring.revival_score import RevivalScoreBreakdown


def compute_pump_verified_score(
    *,
    mcap_usd: float,
    net_buy_5m_usd: float,
    organic_buyers_5m: int,
    buy_skew_5m: float,
    price_change_5m: float,
    silence_minutes: float = 0.0,
    holder_count: int = 0,
    pump_ath_mcap: float = 0.0,
    verified_age_minutes: float | None = None,
) -> RevivalScoreBreakdown:
    """
    Calibrated Pump.fun Green-Checkmark (`verified: true`) Conviction Score (0-100):
      - Lands valid buyer-confirmed setups ($450+ net buy, >=5 buyers, <=$45k MCap) inside
        [64.0, 84.9] across both fresh flips (<60m) and waking sleepers (>24h), while pushing
        >100% exhaustion blowoffs >= 85.0 (`score_above_sniper_max`).
    """
    if verified_age_minutes is not None and 0.0 <= verified_age_minutes <= 60.0:
        fresh_pts = 20.0
    elif verified_age_minutes is not None and 0.0 <= verified_age_minutes <= 1440.0:
        fresh_pts = 19.0
    else:
        fresh_pts = 18.5

    if pump_ath_mcap >= 40_000.0:
        ath_pts = 2.0 * min(
            1.0, math.log10(max(1.0, pump_ath_mcap / 40_000.0)) / math.log10(50.0)
        )
    else:
        ath_pts = 0.0
    catalyst_pts = fresh_pts + ath_pts

    dormancy_pts = 9.8 + 1.0 * min(1.0, max(0.0, silence_minutes) / 90.0)

    nb = max(0.0, net_buy_5m_usd)
    if nb >= 400.0:
        inflow_pts = 15.5 + 3.0 * min(1.0, math.sqrt((nb - 400.0) / 1400.0))
    else:
        inflow_pts = 15.5 * (nb / 400.0)

    b = max(0, organic_buyers_5m)
    buyers_pts = 10.0 * min(1.0, b / 5.0) + 2.5 * min(1.0, max(0, b - 5) / 10.0)

    if buy_skew_5m >= 0.65:
        skew_pts = 5.5 + 1.2 * min(1.0, (buy_skew_5m - 0.65) / 0.25)
    else:
        skew_pts = 5.5 * max(0.0, (buy_skew_5m - 0.40) / 0.25)

    pc = max(0.0, price_change_5m)
    if pc >= 8.0:
        velocity_pts = 4.0 + 3.0 * min(1.0, (pc - 8.0) / 65.0)
        if pc > 100.0:
            velocity_pts += 7.5 * min(1.0, (pc - 100.0) / 20.0)
    else:
        velocity_pts = 4.0 * (pc / 8.0)

    if mcap_usd <= 16_000.0:
        mcap_pts = 1.5
    elif mcap_usd <= 30_000.0:
        mcap_pts = 1.5 * (1.0 - (mcap_usd - 16_000.0) / 14_000.0)
    else:
        mcap_pts = -2.0 * min(1.0, (mcap_usd - 30_000.0) / 15_000.0)

    community_pts = (
        2.0 * min(1.0, max(0, holder_count - 25) / 500.0) if holder_count > 25 else 0.0
    )

    raw_total = (
        dormancy_pts
        + inflow_pts
        + buyers_pts
        + skew_pts
        + velocity_pts
        + mcap_pts
        + catalyst_pts
        + community_pts
    )
    total = round(max(0.0, min(100.0, raw_total)), 1)

    return RevivalScoreBreakdown(
        dormancy_pts=round(dormancy_pts, 1),
        buyers_pts=round(buyers_pts, 1),
        skew_pts=round(skew_pts, 1),
        catalyst_pts=round(catalyst_pts, 1),
        total_score=total,
        label="PUMP VERIFIED",
        inflow_pts=round(inflow_pts, 1),
        velocity_pts=round(velocity_pts, 1),
        mcap_pts=round(mcap_pts, 1),
        community_pts=round(community_pts, 1),
    )
