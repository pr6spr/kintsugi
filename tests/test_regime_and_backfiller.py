from __future__ import annotations

from pathlib import Path
import pytest
from pydantic import SecretStr

from scripts.audit_performance import compute_gate_ev_summary
from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.clients.wallet_intelligence import WalletIntelligenceEngine
from src.config import ScannerConfig
from src.models import MigrationEvent, SwapEvent, TokenSnapshot, WatchedCandidate
from src.outcome_backfiller import OutcomeBackfiller
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.regime import SOL_MINT, MarketRegimeGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_market_regime_governor_classifications_and_watcher_multipliers(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "regime.sqlite"
    cfg = ScannerConfig(db_path=db_file)
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr(""), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    t0 = 1_860_000_000.0
    regime = MarketRegimeGovernor(jupiter=jup, store=store, started_at=t0 - 1800.0)

    # 1) RISK_OFF when SOL 1h <= -2.5%
    async def fake_sol_dump(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {SOL_MINT: TokenSnapshot(SOL_MINT, "SOL", "Solana", 8e10, 1e9, 150.0, price_change_1h=-3.2)}

    jup.get_by_mints = fake_sol_dump  # type: ignore[method-assign]
    st_off = await regime.refresh(now_ts=t0)
    assert st_off["regime"] == "RISK_OFF"
    assert regime.mcap_cap_mult == pytest.approx(0.80)
    assert regime.buyer_floor_delta == 2

    # Verify RevivalWatcher enforces tightened RISK_OFF cap ($14,500 * 0.80 = $11,600) & +2 buyers (5 + 2 = 7)
    async def _noop(_wc, _s, _bd) -> bool:
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=_noop, regime_governor=regime
    )
    wc = WatchedCandidate("RegimeMint", "REG", "Regime", 300.0, t0 - 100, t0 + 3600, 7000.0, 120.0)
    bd = RevivalScoreBreakdown(10.0, 18.0, 7.0, 0.0, 72.0, "HIGH CONVICTION REVIVAL", quality_score=74.0, extension_risk=30.0)
    snap_12k = TokenSnapshot(
        "RegimeMint", "REG", "Regime", 12200.0, 5000.0, 0.0000122,
        holder_count=90, top_holders_pct=22.0, vol_5m=1600.0, buy_vol_5m=1400.0,
        sell_vol_5m=200.0, num_organic_buyers_5m=8, price_change_5m=25.0, price_change_1h=25.0,
    )
    assert watcher._evaluate_sniper_gates(wc, snap_12k, bd, 1200.0, 8, 1.5) == "mcap_above_sniper_cap"

    snap_8k_6b = TokenSnapshot(
        "RegimeMint", "REG", "Regime", 8200.0, 5000.0, 0.0000082,
        holder_count=90, top_holders_pct=22.0, vol_5m=1400.0, buy_vol_5m=1200.0,
        sell_vol_5m=200.0, num_organic_buyers_5m=6, price_change_5m=25.0, price_change_1h=25.0,
    )
    # 6 buyers < 5 + 2 (RISK_OFF floor) -> rejected
    assert watcher._evaluate_sniper_gates(wc, snap_8k_6b, bd, 1000.0, 6, 1.2) == "insufficient_buyers"
    # 7 buyers passes
    assert watcher._evaluate_sniper_gates(wc, snap_8k_6b, bd, 1000.0, 7, 1.2) is None

    # 2) RISK_ON when SOL 1h >= +1.5% AND migrations/hr >= 25
    for i in range(26):
        await regime.record_migration(MigrationEvent(f"Mig_{i}", f"Pool_{i}", t0 - 60.0 + i))

    async def fake_sol_pump(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {SOL_MINT: TokenSnapshot(SOL_MINT, "SOL", "Solana", 8e10, 1e9, 160.0, price_change_1h=2.4)}

    jup.get_by_mints = fake_sol_pump  # type: ignore[method-assign]
    st_on = await regime.refresh(now_ts=t0 + 10.0)
    assert st_on["regime"] == "RISK_ON"
    assert regime.mcap_cap_mult == pytest.approx(1.10)
    assert regime.buyer_floor_delta == 0

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_outcome_backfiller_updates_alert_log_wallet_intel_and_gate_ev(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "backfiller.sqlite"
    store = StateStore(db_file)
    await store.open()
    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()

    t0 = 1_870_000_000.0
    # Seed AlphaGuy across 3 tokens so winning 2x on 2 tokens promotes him to `alpha`
    for m_hist in ("PrevWin1", "PrevWin2", "WinnerMint"):
        await intel.ingest_swaps(
            m_hist,
            [SwapEvent(f"tx_{m_hist}", t0 - 300.0, 220.0, "buy", "AlphaGuy777", 0.000006)],
            mcap_usd=6000.0,
            now_ts=t0 - 290.0,
        )
    await intel.recompute_reputation_from_outcomes("PrevWin1", peak_mult=3.0, now_ts=t0 - 100.0)

    wc_win = WatchedCandidate("WinnerMint", "WIN", "Winner", 300.0, t0 - 60, t0 + 3600, 6000.0, 120.0)
    snap_win_entry = TokenSnapshot("WinnerMint", "WIN", "Winner", 6000.0, 4500.0, 0.000006)
    bd = RevivalScoreBreakdown(10.0, 18.0, 7.0, 0.0, 75.0, "HIGH CONVICTION REVIVAL", quality_score=78.0, extension_risk=25.0)
    await store.record_alert_call(
        wc_win, snap_win_entry, bd, 8, now_ts=t0, score_version="v7.0", dispatched=True
    )

    wc_sup = WatchedCandidate("SavedLossMint", "RUG", "Saved Loss", 300.0, t0 - 60, t0 + 3600, 16000.0, 120.0)
    snap_sup_entry = TokenSnapshot("SavedLossMint", "RUG", "Saved Loss", 16000.0, 5000.0, 0.000016)
    await store.record_alert_call(
        wc_sup,
        snap_sup_entry,
        bd,
        6,
        now_ts=t0,
        score_version="v7.0",
        dispatched=False,
        suppressed_reason="extension_risk_too_high",
    )

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    backfiller = OutcomeBackfiller(store=store, jupiter=jup, wallet_intel=intel)

    # T + 1h10m: WinnerMint hits 3.0x ($18k), SavedLossMint bleeds to 0.5x ($8k)
    async def fake_1h(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "WinnerMint": TokenSnapshot("WinnerMint", "WIN", "Winner", 18000.0, 9000.0, 0.000018),
            "SavedLossMint": TokenSnapshot("SavedLossMint", "RUG", "Saved Loss", 8000.0, 3500.0, 0.000008),
        }

    jup.get_by_mints = fake_1h  # type: ignore[method-assign]
    updated_1h = await backfiller.run_once(now_ts=t0 + 3700.0)
    assert updated_1h == 2

    # AlphaGuy777 now has 2 wins_2x across 3 tokens -> automatically promoted to `alpha`!
    prof = intel.classify_buyers({"AlphaGuy777"})
    assert prof.alpha_wallets == ["AlphaGuy777"]

    # T + 6h05m: finalize rows & check close_3h_x and outcome_finalized=1
    async def fake_6h(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "WinnerMint": TokenSnapshot("WinnerMint", "WIN", "Winner", 15000.0, 8000.0, 0.000015),
            "SavedLossMint": TokenSnapshot("SavedLossMint", "RUG", "Saved Loss", 4000.0, 2000.0, 0.000004),
        }

    jup.get_by_mints = fake_6h  # type: ignore[method-assign]
    updated_6h = await backfiller.run_once(now_ts=t0 + 6 * 3600.0 + 300.0)
    assert updated_6h == 2

    # Next run finds 0 pending rows since both are finalized
    assert await backfiller.run_once(now_ts=t0 + 6 * 3600.0 + 600.0) == 0

    # Verify `--gate-ev` summary accurately reports 100% saved-loss precision for `extension_risk_too_high`
    ev_summary = compute_gate_ev_summary(db_file, version="v7.0")
    assert len(ev_summary) == 1
    assert ev_summary[0]["reason"] == "extension_risk_too_high"
    assert ev_summary[0]["saved_losses"] == 1
    assert ev_summary[0]["missed_2x"] == 0
    assert ev_summary[0]["precision_saved_pct"] == 100.0

    await jup.close()
    await store.close()


@pytest.mark.asyncio
async def test_regime_partial_hour_scaling_and_close_3h_window_isolation(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "regime_scale.sqlite"
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    t0 = 1_880_000_000.0

    # 1) At t=15m after startup, 6 migrations = 24/hr -> MUST stay NEUTRAL (not false RISK_OFF!)
    regime_ok = MarketRegimeGovernor(jupiter=jup, store=store, started_at=t0 - 900.0)
    for i in range(6):
        await regime_ok.record_migration(MigrationEvent(f"M_{i}", f"P_{i}", t0 - 800.0 + i * 100.0))

    async def fake_flat_sol(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {SOL_MINT: TokenSnapshot(SOL_MINT, "SOL", "Solana", 8e10, 1e9, 150.0, price_change_1h=-0.3)}

    jup.get_by_mints = fake_flat_sol  # type: ignore[method-assign]
    st_ok = await regime_ok.refresh(now_ts=t0)
    assert st_ok["regime"] == "NEUTRAL"
    assert st_ok["migrations_per_hour"] == 6
    assert st_ok["migrations_rate_per_hour"] == 24

    # Only 1 migration in 15m = 4/hr (< 8/hr) -> DOES trigger RISK_OFF!
    regime_dead = MarketRegimeGovernor(jupiter=jup, store=store, started_at=t0 - 900.0)
    await regime_dead.record_migration(MigrationEvent("M_only", "P_only", t0 - 400.0))
    st_dead = await regime_dead.refresh(now_ts=t0)
    assert st_dead["regime"] == "RISK_OFF"
    assert st_dead["migrations_rate_per_hour"] == 4

    # 2) OutcomeBackfiller records close_3h_x inside [3h, 3.5h], NOT when first observed at 6.5h!
    wc_late = WatchedCandidate("LateSeenMint", "LATE", "Late Seen", 300.0, t0 - 60, t0 + 3600, 5000.0, 120.0)
    snap_entry = TokenSnapshot("LateSeenMint", "LATE", "Late Seen", 5000.0, 4500.0, 0.000005)
    bd = RevivalScoreBreakdown(10.0, 18.0, 7.0, 0.0, 75.0, "HIGH CONVICTION REVIVAL", quality_score=75.0, extension_risk=25.0)
    await store.record_alert_call(wc_late, snap_entry, bd, 7, now_ts=t0, score_version="v7.0", dispatched=True)

    wc_on_time = WatchedCandidate("OnTime3hMint", "ONTM", "On Time", 300.0, t0 - 60, t0 + 3600, 5000.0, 120.0)
    snap_entry2 = TokenSnapshot("OnTime3hMint", "ONTM", "On Time", 5000.0, 4500.0, 0.000005)
    await store.record_alert_call(wc_on_time, snap_entry2, bd, 7, now_ts=t0 + 3.2 * 3600.0, score_version="v7.0", dispatched=True)

    async def fake_prices(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "LateSeenMint": TokenSnapshot("LateSeenMint", "LATE", "Late Seen", 12000.0, 6000.0, 0.000012),
            "OnTime3hMint": TokenSnapshot("OnTime3hMint", "ONTM", "On Time", 9000.0, 5000.0, 0.000009),
        }

    jup.get_by_mints = fake_prices  # type: ignore[method-assign]
    bf = OutcomeBackfiller(store=store, jupiter=jup)
    # Run at t0 + 6.4h -> LateSeenMint is 6.4h old (missed 3h window -> close_3h_x MUST remain NULL),
    # while OnTime3hMint is 3.2h old (inside [3h, 3.5h] -> close_3h_x = 1.8x)!
    await bf.run_once(now_ts=t0 + 6.4 * 3600.0)

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, close_3h_x, outcome_finalized FROM alert_call_log"
    ) as cur:
        res = {r[0]: (r[1], r[2]) for r in await cur.fetchall()}

    assert res["LateSeenMint"] == (None, 1)
    assert res["OnTime3hMint"][0] == pytest.approx(1.8, abs=0.01)
    assert res["OnTime3hMint"][1] == 0

    await jup.close()
    await store.close()
