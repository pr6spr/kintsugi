from __future__ import annotations

from pathlib import Path
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector, extract_keywords
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown, compute_revival_score
from src.state import StateStore
from src.watcher import RevivalWatcher


def test_expanded_stopwords_and_ordinals_filtered() -> None:
    kws = extract_keywords(
        "51ST",
        "The Actual Named State Followed By Founder Artist 100x Whiskers",
    )
    assert kws == {"whiskers"}


def test_v2_score_elevates_organic_net_inflow_and_penalizes_late_mcap() -> None:
    # 1) $Rex-style organic monster (no catalyst, 8 buyers, +$1,450 net inflow, $4,800 MC)
    rex_score = compute_revival_score(
        silence_minutes=240.0,
        organic_buyers_5m=8,
        buy_skew_5m=0.82,
        catalyst_echo=False,
        mcap_usd=4800.0,
        net_buy_5m_usd=1450.0,
    )
    assert rex_score.total_score >= 70.0
    assert rex_score.label == "HIGH CONVICTION REVIVAL"

    # 2) Early $3.2k OG #2 vs Late $13.8k OG #12 on identical flow
    early_og = compute_revival_score(
        silence_minutes=1440.0,
        organic_buyers_5m=6,
        buy_skew_5m=0.72,
        catalyst_echo=True,
        mcap_usd=3200.0,
        net_buy_5m_usd=650.0,
        og_rank=2,
    )
    late_chaser = compute_revival_score(
        silence_minutes=1440.0,
        organic_buyers_5m=6,
        buy_skew_5m=0.72,
        catalyst_echo=True,
        mcap_usd=13800.0,
        net_buy_5m_usd=650.0,
        og_rank=12,
    )
    assert early_og.total_score - late_chaser.total_score >= 18.0


@pytest.mark.asyncio
async def test_dynamic_cu_pacing_accelerates_to_95s_with_headroom(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "pace.sqlite")
    await store.open()
    gov = BirdeyeCuGovernor(store, daily_total_cap=80000, screener_cap=55000)

    # 14:00 UTC (36,000s left in day) with 52,000 screener CUs remaining (520 sweeps) -> 95.0s!
    mid_day_utc = 1_763_042_400.0  # 14:00 UTC
    await store.add_daily_cu_usage(gov._utc_day(mid_day_utc), "screener", 3000)
    interval = await gov.recommended_cruise_interval_sec(
        base_interval_sec=95.0, now_ts=mid_day_utc
    )
    assert interval == 95.0
    await store.close()


@pytest.mark.asyncio
async def test_warm_tier_staggers_across_4_shards_and_caps_same_keyword_bursts(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(
        db_path=tmp_path / "stagger.sqlite",
        watch_poll_interval_sec=3.0,
        watch_warm_poll_interval_sec=12.0,
    )
    store = StateStore(cfg.db_path)
    await store.open()

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    alerted: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        alerted.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_794_575_000.0

    # Enroll 40 idle proactive OGs; advance past 90s idle Hot lease so all 40 sit in Warm Tier
    for i in range(40):
        s = TokenSnapshot(
            mint=f"WarmCoin_{i:02d}",
            symbol="WARM",
            name=f"Warm {i}",
            mcap=2400.0,
            liquidity=2500.0,
            usd_price=0.0000024,
            created_at_ts=t0 - 10 * 86400.0,
            launchpad="pump.fun",
        )
        await watcher.enroll_candidate(
            s,
            age_minutes=14400.0,
            source_tag="catalyst:warm",
            is_proactive_dormant=True,
            forced_keyword="warm",
            forced_burst_count=5,
            now_ts=t0,
        )

    polled_sizes: list[int] = []

    async def fake_get_by_mints(mints: list[str]) -> dict[str, TokenSnapshot]:
        polled_sizes.append(len(mints))
        return {}

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    t_warm = t0 + 120.0  # past 90s idle hot window -> all 40 are Warm!
    for step in range(4):
        await watcher.poll_once(now_ts=t_warm + step * 3.0)

    # Instead of dumping 40, 0, 0, 0, Warm polling smoothly polls 10, 10, 10, 10!
    assert polled_sizes == [10, 10, 10, 10]

    # Now test per-keyword burst cap: 3 'cuba' CTO coins waking within 60s -> only #1 ($4.2k) alerts,
    # while #2 ($10.3k) and #3 ($7.7k) within 3m are suppressed!
    cuba_snaps = [
        ("CubaCTO_1", 4205.0, 2, t_warm + 200.0),
        ("CubaCTO_2", 10346.0, 3, t_warm + 217.0),
        ("CubaCTO_3", 7745.0, None, t_warm + 260.0),
    ]
    for mint, mcap, ogr, ts_alert in cuba_snaps:
        snap = TokenSnapshot(
            mint=mint,
            symbol="CTO",
            name="Cuba CTO",
            mcap=mcap,
            liquidity=3800.0,
            usd_price=mcap / 1e9,
            created_at_ts=t0 - 5 * 86400.0,
            launchpad="pump.fun",
            vol_5m=680.0,
            buy_vol_5m=560.0,
            sell_vol_5m=120.0,
            vol_1h=680.0,
            vol_24h=680.0,
            num_organic_buyers_5m=5,
            price_change_5m=45.0,
        )
        await watcher.enroll_candidate(
            snap,
            age_minutes=7200.0,
            source_tag="catalyst:cuba",
            is_proactive_dormant=False,
            forced_keyword="cuba",
            forced_burst_count=5,
            og_rank=ogr,
            now_ts=ts_alert,
        )

    assert alerted == ["CubaCTO_1"]

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()
