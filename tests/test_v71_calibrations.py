from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import pytest
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.watcher import RevivalWatcher


def _make_watcher(cfg: ScannerConfig, store: StateStore) -> tuple[RevivalWatcher, BirdeyeClient, list[str]]:
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)
    fired: list[str] = []

    async def on_alert(wc: WatchedCandidate, _s: TokenSnapshot, _bd: RevivalScoreBreakdown) -> bool:
        fired.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    return watcher, be, fired


def _dummy_bd(score: float = 74.0, q_score: float = 72.5, ext: float = 28.0) -> RevivalScoreBreakdown:
    return RevivalScoreBreakdown(
        total_score=score,
        quality_score=q_score,
        extension_risk=ext,
        label="HIGH CONVICTION REVIVAL",
        dormancy_pts=10.0,
        buyers_pts=18.0,
        skew_pts=8.0,
        inflow_pts=18.0,
        velocity_pts=10.0,
        mcap_pts=4.0,
        catalyst_pts=0.0,
        community_pts=6.0,
    )


@pytest.mark.asyncio
async def test_v71_multi_hour_consolidation_reanchoring(tmp_path: Path) -> None:
    db_file = tmp_path / "v71_reanchor.sqlite"
    cfg = ScannerConfig(db_path=db_file, avoid_meteora=False)
    store = StateStore(db_file)
    await store.open()
    watcher, _be, _fired = _make_watcher(cfg, store)
    assert watcher.SCORE_VERSION == "v7.2"

    t0 = 1_850_000_000.0
    # 1) Short-term (< 60m) watch must NOT re-anchor upward (blocks rapid stair-steps)
    wc_short = WatchedCandidate(
        mint="ShortWatchMint",
        symbol="SHORT",
        name="Short Watch",
        age_minutes=300.0,
        enrolled_at=t0 - 1800.0,  # 30m < 60m
        expires_at=t0 + 7200.0,
        entry_mcap=5000.0,
        silence_minutes=60.0,
    )
    snap_break = TokenSnapshot(
        mint="ShortWatchMint",
        symbol="SHORT",
        name="Short Watch",
        mcap=11500.0,
        liquidity=6500.0,
        usd_price=0.0000115,
        price_change_5m=25.0,
        price_change_1h=37.5,  # pre_55m = +10.0%
    )
    assert watcher._maybe_reanchor_consolidated_base(wc_short, snap_break, t0, 30000.0) is False
    assert wc_short.entry_mcap == pytest.approx(5000.0)

    # 2) Long-watched (>= 60m) with uncompressed prior-55m run-up (pre_55m = +36% > +18%) must NOT re-anchor
    wc_uncomp = replace(wc_short, mint="UncompMint", enrolled_at=t0 - 7200.0)
    snap_uncomp = replace(snap_break, mint="UncompMint", price_change_5m=20.0, price_change_1h=63.2)
    assert watcher._maybe_reanchor_consolidated_base(wc_uncomp, snap_uncomp, t0, 30000.0) is False
    assert wc_uncomp.entry_mcap == pytest.approx(5000.0)

    # 3) Long-watched (>= 60m) breaking out from a tight 55m box (pre_55m = +10.0% in [-8%, +18%])
    #    re-anchors entry_mcap to implied_box ($11,500 / 1.25 = $9,200) -> expansion = 1.25x <= 1.85x!
    wc_long = replace(wc_short, mint="LongShelfMint", enrolled_at=t0 - 7200.0)
    snap_long = replace(snap_break, mint="LongShelfMint")
    assert watcher._maybe_reanchor_consolidated_base(wc_long, snap_long, t0, 30000.0) is True
    assert wc_long.entry_mcap == pytest.approx(9200.0)

    await store.close()


@pytest.mark.asyncio
async def test_v71_bump_bot_wash_bypass_and_dominant_og_rank_4_5(tmp_path: Path) -> None:
    db_file = tmp_path / "v71_bump_og.sqlite"
    cfg = ScannerConfig(db_path=db_file, avoid_meteora=False)
    store = StateStore(db_file)
    await store.open()
    watcher, _be, _fired = _make_watcher(cfg, store)

    t0 = 1_850_000_000.0
    bd = _dummy_bd(score=76.0, q_score=74.0, ext=35.0)

    # 1) Thin buyer count (6 buyers) with high txs/trader (60 / 7 = 8.57 > 5.5) STILL blocked as wash_bot_volume
    wc_thin = WatchedCandidate(
        mint="ThinWashMint",
        symbol="WASH",
        name="Wash Coin",
        age_minutes=240.0,
        enrolled_at=t0 - 600.0,
        expires_at=t0 + 7200.0,
        entry_mcap=5000.0,
        silence_minutes=90.0,
        silence_verified=True,
    )
    snap_thin = TokenSnapshot(
        mint="ThinWashMint",
        symbol="WASH",
        name="Wash Coin",
        mcap=7400.0,
        liquidity=5200.0,
        usd_price=0.0000074,
        holder_count=85,
        top_holders_pct=25.0,
        vol_5m=1300.0,
        buy_vol_5m=1150.0,
        sell_vol_5m=150.0,  # skew = 88.5%
        num_organic_buyers_5m=6,
        num_traders_5m=7,
        num_net_buyers_5m=6,
        num_buys_5m=55,
        num_sells_5m=5,
        price_change_5m=45.0,
        price_change_1h=45.0,
    )
    assert (
        watcher._evaluate_sniper_gates(wc_thin, snap_thin, bd, 1000.0, 6, 1.48)
        == "wash_bot_volume"
    )

    # 2) `pode`/`GIVEST` profile: 12 verified buyers & >=80% skew passes pre-gate despite $0.01 bump-bot txs
    snap_pode = replace(snap_thin, num_organic_buyers_5m=12, num_traders_5m=13, num_buys_5m=85)
    assert watcher._evaluate_sniper_gates(wc_thin, snap_pode, bd, 1000.0, 12, 1.48) is None

    # 3) `Pompom` profile: OG #4 + 19-buyer stampede (68.3% skew, $1,116 net) + dead rivals (100% share)
    wc_og1_dead = WatchedCandidate(
        mint="DeadOg1Mint",
        symbol="POM",
        name="Pompompurin",
        age_minutes=20000.0,
        enrolled_at=t0 - 600.0,
        expires_at=t0 + 7200.0,
        entry_mcap=2500.0,
        silence_minutes=1000.0,
        catalyst_echo=True,
        matched_keyword="pompompurin",
        og_rank=1,
        last_snapshot=replace(snap_thin, mint="DeadOg1Mint", mcap=2500.0, buy_vol_5m=0.0),
    )
    wc_pompom = WatchedCandidate(
        mint="PompomOg4Mint",
        symbol="POMPOM",
        name="Pompompurin",
        age_minutes=468.0,
        enrolled_at=t0 - 300.0,
        expires_at=t0 + 7200.0,
        entry_mcap=3800.0,
        silence_minutes=55.0,
        catalyst_echo=True,
        matched_keyword="pompompurin",
        og_rank=4,
        silence_verified=True,
    )
    watcher._ring[wc_og1_dead.mint] = wc_og1_dead
    watcher._ring[wc_pompom.mint] = wc_pompom

    snap_pompom = TokenSnapshot(
        mint="PompomOg4Mint",
        symbol="POMPOM",
        name="Pompompurin",
        mcap=5800.0,
        liquidity=4800.0,
        usd_price=0.0000058,
        holder_count=48,
        top_holders_pct=26.4,
        vol_5m=3058.0,
        buy_vol_5m=2087.0,
        sell_vol_5m=971.0,  # skew = 68.25%, net = $1,116
        num_organic_buyers_5m=19,
        num_traders_5m=22,
        num_net_buyers_5m=16,
        num_buys_5m=140,
        num_sells_5m=20,
        price_change_5m=52.0,
        price_change_1h=90.0,
    )
    assert watcher._evaluate_sniper_gates(wc_pompom, snap_pompom, bd, 1116.0, 19, 1.52) is None

    # If OG #1 ALSO has $600 buy vol -> Pompom share drops to 2087 / 2687 = 77.7% < 85% -> rejected as og_rank_too_deep!
    wc_og1_dead.last_snapshot = replace(wc_og1_dead.last_snapshot, buy_vol_5m=600.0)  # type: ignore[arg-type]
    assert (
        watcher._evaluate_sniper_gates(wc_pompom, snap_pompom, bd, 1116.0, 19, 1.52)
        == "og_rank_too_deep"
    )

    # Verify OG #4 survives SQLite hydration across restarts
    await store.upsert_watched_candidate(wc_pompom)
    watcher2, _be2, _f2 = _make_watcher(cfg, store)
    hydrated = await watcher2.hydrate_from_store(now_ts=t0)
    assert hydrated == 1
    assert "PompomOg4Mint" in watcher2._ring

    await store.close()


@pytest.mark.asyncio
async def test_v71_coiled_buyer_tape_fallback_and_ancient_community_trending(tmp_path: Path) -> None:
    db_file = tmp_path / "v71_coiled_wang.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        avoid_meteora=False,
        sniper_confirm_hold_seconds=0.0,
    )
    store = StateStore(db_file)
    await store.open()
    watcher, be, fired = _make_watcher(cfg, store)

    t0 = 1_850_000_000.0
    bd = _dummy_bd(score=75.0, q_score=74.0, ext=30.0)

    # 1) Ancient sticky-community revival (`旺旺` profile: 144d old, 1,042 holders, jup_toptrending_5m at $11.9k)
    wc_wang = WatchedCandidate(
        mint="WangWangMint",
        symbol="WANG",
        name="Justice for Wang Wang",
        age_minutes=144.0 * 1440.0,
        enrolled_at=t0 - 300.0,
        expires_at=t0 + 7200.0,
        entry_mcap=8887.0,
        silence_minutes=120.0,
        source_tag="jup_toptrending_5m",
        silence_verified=True,
    )
    snap_wang_rev = TokenSnapshot(
        mint="WangWangMint",
        symbol="WANG",
        name="Justice for Wang Wang",
        mcap=11870.0,
        liquidity=7800.0,
        usd_price=0.00001187,
        holder_count=1042,
        top_holders_pct=22.0,
        vol_5m=1697.0,
        buy_vol_5m=1300.0,
        sell_vol_5m=397.0,  # skew = 76.6%
        num_organic_buyers_5m=9,
        price_change_5m=24.0,
        price_change_1h=62.0,
    )
    assert (
        watcher._evaluate_sniper_gates(
            wc_wang, snap_wang_rev, bd, 903.0, 9, 11870.0 / 8887.0
        )
        is None
    )

    # Contrast: Young 4h / 90-holder token from jup_toptrending_5m at $11.8k STILL blocked!
    wc_young_trend = replace(wc_wang, mint="YoungTrendMint", age_minutes=240.0)
    snap_young_trend = replace(snap_wang_rev, mint="YoungTrendMint", holder_count=90)
    assert (
        watcher._evaluate_sniper_gates(
            wc_young_trend, snap_young_trend, bd, 903.0, 9, 11870.0 / 8887.0
        )
        == "crowded_trending_source"
    )

    # 2) Coiled Breakout with lagging Jupiter `num_organic_buyers_5m=3` while `num_traders_5m=14`
    #    polls `count_recent_unique_buyers()`, verifies 12 swap-tape buyers, AND still runs absorption tape!
    swaps_1h = [
        SwapEvent(f"tx_{i}", t0 - 60.0 - (i * 55.0), 140.0 + i * 7.0, "buy", f"AccumW_{i}", 0.0000125)
        for i in range(14)
    ]
    # Ensure >=12 buyers are inside the 5m window (last 300s) AND total span >= 720s across 14 buyers
    for i in range(12):
        swaps_1h[i] = SwapEvent(f"tx5_{i}", t0 - 15.0 * (i + 1), 135.0 + i * 9.0, "buy", f"AccumW_{i}", 0.0000125)
    swaps_1h[12] = SwapEvent("tx_early_1", t0 - 900.0, 220.0, "buy", "AccumW_12", 0.0000105)
    swaps_1h[13] = SwapEvent("tx_early_2", t0 - 1200.0, 260.0, "buy", "AccumW_13", 0.0000102)

    async def fake_swaps(_m: str, limit: int = 50, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        return swaps_1h[:limit], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    wc_coil = WatchedCandidate(
        mint="CoiledLaggingJupMint",
        symbol="COIL",
        name="Coiled Runner",
        age_minutes=1500.0,
        enrolled_at=t0 - 900.0,
        expires_at=t0 + 7200.0,
        entry_mcap=9800.0,
        silence_minutes=0.0,
        coiled_candidate=True,
        initial_holders=220,
        initial_top_holders_pct=21.0,
    )
    watcher._ring[wc_coil.mint] = wc_coil
    snap_coil = TokenSnapshot(
        mint="CoiledLaggingJupMint",
        symbol="COIL",
        name="Coiled Runner",
        mcap=12500.0,
        liquidity=6800.0,
        usd_price=0.0000125,
        graduated_pool="RayPool1",
        holder_count=240,
        top_holders_pct=21.5,
        vol_5m=2050.0,
        buy_vol_5m=1550.0,
        sell_vol_5m=500.0,  # skew = 75.6%, net = $1,050
        vol_1h=3800.0,
        buy_vol_1h=2800.0,
        sell_vol_1h=1000.0,  # net_1h = $1,800, skew_1h = 73.7%, prior_55m_buy = $1,250
        num_organic_buyers_5m=3,  # Lagging Jupiter counter!
        num_net_buyers_5m=3,
        num_traders_5m=14,
        num_buys_5m=16,
        num_organic_buyers_1h=18,
        num_net_buyers_1h=14,
        price_change_5m=22.0,
        price_change_1h=38.0,
    )
    ok = await watcher._evaluate_coiled_breakout(wc_coil, snap_coil, t0)
    assert ok is True
    assert wc_coil.tape_unique_buyers >= 12
    assert "CoiledLaggingJupMint" in fired

    await store.close()
