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
from src.models import TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.watcher import RevivalWatcher


def _make_watcher(cfg: ScannerConfig, store: StateStore) -> RevivalWatcher:
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    async def on_alert(_wc, _s, _bd) -> bool:
        return True

    return RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)


@pytest.mark.asyncio
async def test_sprint1_post_arm_cap_coiled_containment_and_jup_trending_demotion(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "sprint1.sqlite"
    cfg = ScannerConfig(db_path=db_file)
    assert cfg.sniper_armed_max_mcap_usd == 14500.0
    assert cfg.coiled_max_watch_mcap_expansion == 1.85
    assert cfg.coiled_max_top_holders_delta_pct == 3.0
    assert cfg.demote_jup_toptrending_5m is True
    assert cfg.birdeye_turbo_daily_cu == 7000
    assert cfg.birdeye_turbo_hourly_cap == 400
    assert cfg.birdeye_txs_daily_cu == 38000
    assert cfg.robinhood_mode is False

    store = StateStore(db_file)
    await store.open()
    watcher = _make_watcher(cfg, store)

    t0 = 1_810_000_000.0
    bd = RevivalScoreBreakdown(
        total_score=74.0,
        label="ORGANIC REVIVAL",
        dormancy_pts=10.0,
        buyers_pts=18.0,
        skew_pts=10.0,
        inflow_pts=16.0,
        velocity_pts=8.0,
        mcap_pts=6.0,
        catalyst_pts=0.0,
        community_pts=6.0,
    )

    # 1) Post-arm drift above $14,500 is now rejected (`mcap_above_sniper_cap`)
    wc_rev = WatchedCandidate(
        mint="PostArmDriftMint",
        symbol="DRIFT",
        name="Drift Coin",
        age_minutes=300.0,
        enrolled_at=t0 - 120.0,
        expires_at=t0 + 3600.0,
        entry_mcap=7000.0,
        silence_minutes=120.0,
        source_tag="birdeye_screener:volume_5m_usd",
        silence_verified=True,
        armed_at_ts=t0 - 46.0,
        armed_mcap=12500.0,
        armed_peak_mcap=15800.0,
    )
    snap_drift = TokenSnapshot(
        mint="PostArmDriftMint",
        symbol="DRIFT",
        name="Drift Coin",
        mcap=15500.0,
        liquidity=6500.0,
        usd_price=0.0000155,
        holder_count=90,
        top_holders_pct=22.0,
        vol_5m=2000.0,
        buy_vol_5m=1650.0,
        sell_vol_5m=350.0,
        num_organic_buyers_5m=9,
        price_change_5m=35.0,
        price_change_1h=40.0,
    )
    assert (
        watcher._evaluate_sniper_gates(
            wc_rev, snap_drift, bd, 1300.0, 9, 15500.0 / 7000.0, is_armed_window=True
        )
        == "mcap_above_sniper_cap"
    )
    snap_ok_arm = replace(snap_drift, mcap=14400.0, usd_price=0.0000144)
    assert (
        watcher._evaluate_sniper_gates(
            wc_rev, snap_ok_arm, bd, 1300.0, 9, 14400.0 / 7000.0, is_armed_window=True
        )
        is None
    )

    # 2) `jup_toptrending_5m` demotion: blocked when mcap > $9k OR expansion > 1.35x, allowed early
    wc_jup = WatchedCandidate(
        mint="JupTrendingMint",
        symbol="CROWD",
        name="Crowded Trending",
        age_minutes=300.0,
        enrolled_at=t0 - 120.0,
        expires_at=t0 + 3600.0,
        entry_mcap=7000.0,
        silence_minutes=120.0,
        source_tag="jup_toptrending_5m",
        silence_verified=True,
    )
    snap_jup_high_mc = replace(snap_ok_arm, mint="JupTrendingMint", mcap=9500.0)
    assert (
        watcher._evaluate_sniper_gates(
            wc_jup, snap_jup_high_mc, bd, 1300.0, 9, 1.25, is_armed_window=False
        )
        == "crowded_trending_source"
    )
    snap_jup_extended = replace(snap_ok_arm, mint="JupTrendingMint", mcap=8500.0)
    assert (
        watcher._evaluate_sniper_gates(
            wc_jup, snap_jup_extended, bd, 1300.0, 9, 1.40, is_armed_window=False
        )
        == "crowded_trending_source"
    )
    snap_jup_early = replace(snap_ok_arm, mint="JupTrendingMint", mcap=8200.0)
    assert (
        watcher._evaluate_sniper_gates(
            wc_jup, snap_jup_early, bd, 1300.0, 9, 1.20, is_armed_window=False
        )
        is None
    )

    # 3) Coiled containment: blocks watch expansion > 1.85x (`coiled_overextended_from_base`)
    wc_coiled = WatchedCandidate(
        mint="CoiledAnsemMint",
        symbol="ANSEM",
        name="Ansem Coil",
        age_minutes=600.0,
        enrolled_at=t0 - 1800.0,
        expires_at=t0 + 3600.0,
        entry_mcap=8000.0,
        silence_minutes=0.0,
        coiled_candidate=True,
        initial_holders=120,
        initial_top_holders_pct=21.0,
        observed_peak_mcap=15500.0,
    )
    snap_coiled_ext = TokenSnapshot(
        mint="CoiledAnsemMint",
        symbol="ANSEM",
        name="Ansem Coil",
        mcap=16000.0,  # 2.0x above $8k watch base > 1.85x
        liquidity=7500.0,
        usd_price=0.000016,
        graduated_pool="pool1",
        holder_count=150,
        top_holders_pct=22.0,
        vol_5m=2200.0,
        buy_vol_5m=1800.0,
        sell_vol_5m=400.0,
        vol_1h=4500.0,
        buy_vol_1h=3400.0,
        sell_vol_1h=1100.0,
        num_organic_buyers_5m=14,
        price_change_5m=22.0,
        price_change_1h=35.0,
    )
    assert (
        watcher._evaluate_coiled_sniper_gates(
            wc_coiled, snap_coiled_ext, bd, vol_accel=2.5, eff_buyers_5m=14
        )
        == "coiled_overextended_from_base"
    )

    # 4) Coiled holder concentration rising (> +3.0% delta -> `coiled_concentration_rising`)
    snap_coiled_conc = replace(
        snap_coiled_ext, mcap=13500.0, top_holders_pct=25.5  # +4.5% > 3.0%
    )
    assert (
        watcher._evaluate_coiled_sniper_gates(
            wc_coiled, snap_coiled_conc, bd, vol_accel=2.5, eff_buyers_5m=14
        )
        == "coiled_concentration_rising"
    )

    # Clean coiled within box & steady concentration passes
    snap_coiled_clean = replace(
        snap_coiled_ext, mcap=13500.0, top_holders_pct=22.5  # +1.5% <= 3.0%
    )
    assert (
        watcher._evaluate_coiled_sniper_gates(
            wc_coiled, snap_coiled_clean, bd, vol_accel=2.5, eff_buyers_5m=14
        )
        is None
    )

    # 5) Verify `initial_top_holders_pct` & `observed_peak_mcap` persist across SQLite reload
    await store.upsert_watched_candidate(wc_coiled)
    loaded = await store.load_watched_candidates(now_ts=t0)
    assert len(loaded) == 1
    assert loaded[0].initial_top_holders_pct == pytest.approx(21.0)
    assert loaded[0].observed_peak_mcap == pytest.approx(15500.0)

    await store.close()
