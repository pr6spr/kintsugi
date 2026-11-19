from __future__ import annotations

from pathlib import Path
from typing import Any
import httpx
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.discovery import DiscoveryEngine
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.watcher import RevivalWatcher, analyze_silence_gap


@pytest.mark.asyncio
async def test_birdeye_sweep_uses_server_side_age_cutoff_and_null_fallback(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "be.sqlite", revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    captured_params: list[dict[str, str]] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/v3/token/list":
            captured_params.append(dict(request.url.params))
            return httpx.Response(200, json={"data": {"items": []}})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("test_key"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    async def noop_alert(
        _wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=noop_alert)
    disc = DiscoveryEngine(cfg, store, jup, be, cat, watcher, http_client=http_client)

    for _ in range(4):
        await disc.run_birdeye_sweep_once()

    assert len(captured_params) == 4
    # All 4 sweeps request 100 items at min_liquidity=500 for the same 100 CU cost
    assert all(p["limit"] == "100" for p in captured_params)
    assert all(p["min_liquidity"] == "500" for p in captured_params)
    # First 3 sweeps filter out <90m Pump.fun slop server-side via max_recent_listing_time
    assert "max_recent_listing_time" in captured_params[0]
    assert "max_recent_listing_time" in captured_params[1]
    assert "max_recent_listing_time" in captured_params[2]
    # Every 4th sweep omits max_recent_listing_time to catch ancient null-listing-time OGs
    assert "max_recent_listing_time" not in captured_params[3]

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_paperchan_scalper_compressed_skew_fires_at_4k_while_wash_chop_rejected(
    tmp_path: Path,
) -> None:
    """
    Reproduces exact $PAPERCHAN (CniSKo32C6tUXS6N4pXGo6KwVgQUhdhArgiL777b5PHv) 15:14:09 state:
      - MCap $4,219 (entry baseline $3,197 -> 1.32x expansion, +32% 5m)
      - 5m Buy Vol $1,864 / 5m Sell Vol $1,167 -> 61.5% gross skew due to MEV scalper churn,
        with +$697 net buy inflow and 13 unique human buyers after 120m silence!
    Verifies immediate alert at $4,219 while rejecting low-expansion wash trading at 61.5% skew.
    """
    cfg = ScannerConfig(db_path=tmp_path / "paperchan.sqlite", sniper_mode=False, revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr("be_key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    now = 1_794_572_049.0
    mint = "CniSKo32C6tUXS6N4pXGo6KwVgQUhdhArgiL777b5PHv"

    async def fake_swaps(_mint: str, limit: int = 30) -> tuple[list[SwapEvent], bool]:
        # 30 rapid swaps saturating 1 Birdeye page (<180s apart) with 13 distinct buyers
        return (
            [
                SwapEvent(
                    f"tx{i}",
                    now - i * 4.0,
                    65.0,
                    "buy" if i % 2 == 0 else "sell",
                    f"Buyer{i % 13}" if i % 2 == 0 else f"Scalper{i % 3}",
                )
                for i in range(30)
            ],
            True,
        )

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    alerts: list[tuple[str, float]] = []

    async def on_alert(
        wc: WatchedCandidate, snap: TokenSnapshot, _score: RevivalScoreBreakdown
    ) -> bool:
        alerts.append((wc.mint, snap.mcap))
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    # 1) Wash-traded chop (61.5% skew, only +4% mcap move) -> MUST NOT ALERT
    wash_snap = TokenSnapshot(
        mint="WashChopMint111111111111111111111111111111",
        symbol="WASH",
        name="Wash Chop",
        mcap=4160.0,
        liquidity=3500.0,
        usd_price=0.00000416,
        created_at_ts=now - 30 * 86400.0,
        launchpad="pump.fun",
        vol_5m=3031.0,
        buy_vol_5m=1864.0,
        sell_vol_5m=1167.0,
        vol_1h=3031.0,
        vol_24h=3031.0,
        num_traders_5m=13,
        num_organic_buyers_5m=0,
        price_change_5m=4.0,
    )
    await watcher.enroll_candidate(wash_snap, age_minutes=43200.0, now_ts=now)
    assert alerts == []

    # 2) Exact $PAPERCHAN 15:14:09 snapshot ($4,219 MC, +32% 5m, +$697 net buy inflow, 61.5% skew)
    paperchan_snap = TokenSnapshot(
        mint=mint,
        symbol="PAPERCHAN",
        name="paper-chan",
        mcap=4219.0,
        liquidity=2100.0,
        usd_price=0.000004219,
        created_at_ts=now - 48720.0 * 60.0,
        launchpad="pump.fun",
        vol_5m=3031.0,
        buy_vol_5m=1864.0,
        sell_vol_5m=1167.0,
        vol_1h=3031.0,
        vol_24h=3031.0,
        num_traders_5m=13,
        num_organic_buyers_5m=0,
        price_change_5m=32.0,
    )
    ok = await watcher.enroll_candidate(paperchan_snap, age_minutes=48720.0, now_ts=now)
    assert ok is True
    # Fires IMMEDIATELY upon enrollment at $4,219 instead of waiting until $13,463!
    assert alerts == [(mint, 4219.0)]

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_persisted_silence_verified_never_re_fails_after_restart_nor_crowds_out_of_hot(
    tmp_path: Path,
) -> None:
    """
    Verifies two critical fixes together:
      1) Active volume candidates (`vol_5m >= $25`) are NEVER crowded out of the 3s Hot Tier
         even when 240 idle $0-volume catalyst OGs flood into the watchlist.
      2) After a service restart (`hydrate_from_store`), an already `silence_verified` candidate
         whose Jupiter `num_organic_buyers_5m` lags at 0 refreshes recent buyer count via
         `count_recent_unique_buyers` and does NOT fail `silence_gap_too_short` due to its own
         earlier watchlist trades!
    """
    db_file = tmp_path / "hot_persist.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        watch_hot_max_candidates=50,
        sniper_mode=False,
        revival_mode=True,
    )
    store = StateStore(db_file)
    await store.open()

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr("be_key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    t0 = 1_794_572_000.0
    target_mint = "VerifiedMoverMint11111111111111111111111111"

    # Initial enrollment: verified 180m flatline with 1 initial scout buyer ($80 -> doesn't alert yet)
    async def initial_swaps(_m: str, limit: int = 30) -> tuple[list[SwapEvent], bool]:
        return (
            [
                SwapEvent("s1", t0 - 2.0, 80.0, "buy", "Scout1"),
                SwapEvent("old", t0 - 180 * 60.0, 50.0, "sell", "Ancient"),
            ],
            True,
        )

    be.get_recent_swaps = initial_swaps  # type: ignore[method-assign]

    fired_mints: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        fired_mints.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    scout_snap = TokenSnapshot(
        mint=target_mint,
        symbol="MOVER",
        name="Verified Mover",
        mcap=3100.0,
        liquidity=2200.0,
        usd_price=0.0000031,
        created_at_ts=t0 - 10 * 86400.0,
        launchpad="pump.fun",
        vol_5m=80.0,
        buy_vol_5m=80.0,
        vol_1h=80.0,
        vol_24h=80.0,
        num_buys_5m=1,
        num_traders_5m=1,
        num_organic_buyers_5m=0,
        price_change_5m=4.0,
    )
    assert await watcher.enroll_candidate(scout_snap, age_minutes=14400.0, now_ts=t0) is True
    assert fired_mints == []

    # Simulate service restart 10 minutes later AND 80 brand-new $0-volume catalyst OGs flooding in
    await watcher.flush_to_store()
    await store.close()

    store2 = StateStore(db_file)
    await store2.open()
    watcher2 = RevivalWatcher(cfg, store2, jup, be, rpc, cat, on_alert=on_alert)
    t_restart = t0 + 600.0
    assert await watcher2.hydrate_from_store(now_ts=t_restart) == 1

    # Flood 80 $0-volume catalyst OGs AFTER t_restart (exceeding watch_hot_max_candidates=50!)
    for i in range(80):
        idle_og = TokenSnapshot(
            mint=f"IdleCatalystOg_{i:03d}",
            symbol="IDLE",
            name=f"Idle {i}",
            mcap=2400.0,
            liquidity=2000.0,
            usd_price=0.0000024,
            created_at_ts=t0 - 20 * 86400.0,
            launchpad="pump.fun",
            vol_5m=0.0,
        )
        await watcher2.enroll_candidate(
            idle_og,
            age_minutes=28800.0,
            source_tag="catalyst:idle",
            is_proactive_dormant=True,
            forced_keyword="idle",
            forced_burst_count=6,
            now_ts=t_restart + 10.0,
        )

    # Give target_mint live 5m volume on Warm/Hot poll and verify it stays pinned in 3s Hot polls!
    polled_batches: list[list[str]] = []
    rally_snap = TokenSnapshot(
        mint=target_mint,
        symbol="MOVER",
        name="Verified Mover",
        mcap=4800.0,
        liquidity=3800.0,
        usd_price=0.0000048,
        created_at_ts=t0 - 10 * 86400.0,
        launchpad="pump.fun",
        vol_5m=620.0,
        buy_vol_5m=520.0,
        sell_vol_5m=100.0,
        # Notice vol_1h is now $4,500 because it traded while watched — previously this broke silence re-audit!
        vol_1h=4500.0,
        vol_24h=4500.0,
        num_buys_5m=8,
        num_traders_5m=6,
        num_organic_buyers_5m=0,  # Jupiter organic buyers still lagging at 0!
        price_change_5m=54.8,
    )

    async def active_rally_swaps(_m: str, limit: int = 30) -> tuple[list[SwapEvent], bool]:
        # 30 active trades spanning the last 12 minutes (would fail analyze_silence_gap if re-audited!)
        t_now = t_restart + 15.0
        return (
            [
                SwapEvent(f"r{i}", t_now - i * 24.0, 55.0, "buy", f"Buyer{i % 5}")
                for i in range(30)
            ],
            True,
        )

    be.get_recent_swaps = active_rally_swaps  # type: ignore[method-assign]

    async def fake_get_by_mints(mints: list[str]) -> dict[str, TokenSnapshot]:
        polled_batches.append(list(mints))
        out: dict[str, TokenSnapshot] = {}
        if target_mint in mints:
            out[target_mint] = rally_snap
        return out

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    # Poll 1 (t_restart + 12s): Warm + Hot poll runs -> refreshes `last_snapshot.vol_5m = $620`,
    # counts 5 recent unique buyers without re-failing silence, and FIRES IMMEDIATELY!
    fired = await watcher2.poll_once(now_ts=t_restart + 15.0)
    assert fired == 1
    assert fired_mints == [target_mint]

    await jup.close()
    await be.close()
    await rpc.close()
    await store2.close()


def test_scout_precluster_does_not_mask_true_flatline() -> None:
    cfg = ScannerConfig()
    now = 1_794_572_000.0
    created_at = now - 30 * 86400.0

    # 4 buyers ape $340 now, 1 tiny $18 scout buy happened 8m ago, and prior trade was 5 hours ago!
    swaps = [
        SwapEvent("b1", now - 2.0, 95.0, "buy", "W1"),
        SwapEvent("b2", now - 5.0, 85.0, "buy", "W2"),
        SwapEvent("b3", now - 9.0, 80.0, "buy", "W3"),
        SwapEvent("b4", now - 12.0, 80.0, "buy", "W4"),
        SwapEvent("scout", now - 8 * 60.0, 18.0, "buy", "ScoutW"),
        SwapEvent("ancient", now - 300 * 60.0, 90.0, "sell", "OldSeller"),
    ]
    res = analyze_silence_gap(swaps, created_at, age_minutes=43200.0, cfg=cfg, now_ts=now)
    assert res.passed is True
    assert abs(res.silence_minutes - 292.0) < 0.2
    assert res.wakeup_unique_buyers == 5
