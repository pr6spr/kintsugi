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


def compute_revival_score(
    silence_minutes: float,
    organic_buyers_5m: int,
    buy_skew_5m: float,
    catalyst_echo: bool,
) -> RevivalScoreBreakdown:
    """
    Computes the 0-100 Composite Revival Conviction Score:
      S = 25 * min(1, log10(max(1, silence_min)) / 5)
        + 30 * min(1, organic_buyers_5m / 8)
        + 25 * clamp(buy_skew_5m, 0, 1)
        + 20 * (1 if catalyst_echo else 0)
    """
    safe_silence = max(1.0, silence_minutes)
    dormancy_pts = 25.0 * min(1.0, math.log10(safe_silence) / 5.0)
    buyers_pts = 30.0 * min(1.0, max(0, organic_buyers_5m) / 8.0)
    skew_pts = 25.0 * max(0.0, min(1.0, buy_skew_5m))
    catalyst_pts = 20.0 if catalyst_echo else 0.0

    total = round(dormancy_pts + buyers_pts + skew_pts + catalyst_pts, 1)

    if catalyst_echo and total >= 70.0:
        label = "HIGH CONVICTION CATALYST"
    elif catalyst_echo:
        label = "CATALYST REVIVAL"
    elif total >= 68.0:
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
    )
