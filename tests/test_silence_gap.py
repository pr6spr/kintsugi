from __future__ import annotations

from pathlib import Path
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.watcher import RevivalWatcher, analyze_silence_gap


def test_silence_gap_ignores_bump_bot_dust_and_catches_chop() -> None:
    cfg = ScannerConfig()
    now = 1_760_050_000.0
    created_at = now - 180 * 60.0  # 3 hours old

    # Wakeup cluster in last 40s + a $1.20 bump-bot dust swap 15m ago + real trade 95m ago
    swaps = [
        SwapEvent("tx1", now - 10, 140.0, "buy", "BuyerA"),
        SwapEvent("tx2", now - 25, 110.0, "buy", "BuyerB"),
        SwapEvent("tx3", now - 40, 95.0, "buy", "BuyerC"),
        SwapEvent("dust1", now - 15 * 60, 1.20, "buy", "BumpBot"),  # < $5 dust ignored!
        SwapEvent("old1", now - 95 * 60, 80.0, "sell", "SellerZ"),
    ]

    res = analyze_silence_gap(swaps, created_at, age_minutes=180.0, cfg=cfg, now_ts=now)
    assert res.passed is True
    assert abs(res.silence_minutes - (95.0 - 40.0 / 60.0)) < 0.2
    assert res.wakeup_unique_buyers == 3

    # Active choppy chart trading every 4 minutes -> REJECTED (< 35m silence)
    choppy_swaps = [
        SwapEvent(f"c{i}", now - i * 240.0, 45.0, "buy" if i % 2 == 0 else "sell", f"W{i}")
        for i in range(15)
    ]
    res_chop = analyze_silence_gap(choppy_swaps, created_at, age_minutes=180.0, cfg=cfg, now_ts=now)
    assert res_chop.passed is False
    assert "silence_gap_too_short" in res_chop.reason


@pytest.mark.asyncio
async def test_multi_og_disambiguation_alerts_only_bid_winner(tmp_path: Path) -> None:
    """
    5 dormant 'PEBBLES' OGs enrolled via keyword burst at $0 volume -> 0 alerts initially.
    When human buyers bid ONLY PEBBLES_2 ($2.4k -> $5.1k MC, 3 organic buyers), ONLY PEBBLES_2 alerts!
    """
    cfg = ScannerConfig(db_path=tmp_path / "test.sqlite", sniper_mode=False, revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 10.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    alerted: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _snap: TokenSnapshot, _score: RevivalScoreBreakdown
    ) -> bool:
        alerted.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    now = 1_760_100_000.0

    # Enroll 5 dormant OGs at $0 volume
    base_snaps: dict[str, TokenSnapshot] = {}
    for i in range(5):
        mint = f"PebblesOG_{i}"
        s = TokenSnapshot(
            mint=mint,
            symbol="PEBBLES",
            name=f"Pebbles {i}",
            mcap=2400.0,
            liquidity=2500.0,
            usd_price=0.0000024,
            created_at_ts=now - (30 + i) * 86400.0,
            launchpad="pump.fun",
            vol_5m=0.0,
            vol_1h=0.0,
            vol_24h=0.0,
        )
        base_snaps[mint] = s
        ok = await watcher.enroll_candidate(
            snap=s,
            age_minutes=(30 + i) * 1440.0,
            source_tag="catalyst:pebbles",
            is_proactive_dormant=True,
            forced_keyword="pebbles",
            forced_burst_count=5,
            now_ts=now,
        )
        assert ok is True

    # None should alert while sitting at $0 volume!
    assert alerted == []
    assert watcher.active_count == 5

    # Simulate trenches choosing PebblesOG_2 and bidding it from $2.4k -> $5.1k MC
    base_snaps["PebblesOG_2"] = TokenSnapshot(
        mint="PebblesOG_2",
        symbol="PEBBLES",
        name="Pebbles 2",
        mcap=5100.0,
        liquidity=5000.0,
        usd_price=0.0000051,
        created_at_ts=now - 32 * 86400.0,
        launchpad="pump.fun",
        vol_5m=480.0,
        buy_vol_5m=430.0,
        sell_vol_5m=50.0,
        vol_1h=480.0,
        vol_24h=480.0,
        num_organic_buyers_5m=3,
        price_change_5m=112.5,
    )

    async def fake_get_by_mints(mints: list[str]) -> dict[str, TokenSnapshot]:
        return {m: base_snaps[m] for m in mints if m in base_snaps}

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    fired = await watcher.poll_once(now_ts=now + 3.0)
    assert fired == 1
    assert alerted == ["PebblesOG_2"]
    assert watcher.active_count == 4  # PebblesOG_2 evicted once 24h cooldown outlives 8h TTL; 4 uncalled OGs remain

    # Re-polling 3s later must NOT fire duplicate alert on PebblesOG_2
    fired_again = await watcher.poll_once(now_ts=now + 6.0)
    assert fired_again == 0

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()
