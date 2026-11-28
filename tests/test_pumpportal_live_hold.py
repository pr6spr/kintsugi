from __future__ import annotations

import asyncio
from dataclasses import replace
import json
from pathlib import Path
import pytest
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.pumpportal import PumpPortalStream
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import (
    LiveTradeEvent,
    MigrationEvent,
    NewLaunchEvent,
    SwapEvent,
    TokenSnapshot,
    WatchedCandidate,
)
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.state import StateStore
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_pumpportal_trade_subscription_lifecycle_migration_and_reconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    launches: list[NewLaunchEvent] = []
    trades: list[LiveTradeEvent] = []
    migrations: list[MigrationEvent] = []
    sent_frames_by_conn: list[list[dict]] = []

    class FakeWs:
        def __init__(self, conn_idx: int) -> None:
            self.conn_idx = conn_idx
            self.sent: list[dict] = []
            sent_frames_by_conn.append(self.sent)
            self._incoming: asyncio.Queue[str | Exception] = asyncio.Queue()
            if conn_idx == 0:
                self._incoming.put_nowait(
                    json.dumps(
                        {
                            "txType": "create",
                            "mint": "MintLaunch1",
                            "symbol": "LNCH",
                            "name": "Launch One",
                            "traderPublicKey": "Dev1",
                        }
                    )
                )
                self._incoming.put_nowait(
                    json.dumps(
                        {
                            "txType": "buy",
                            "mint": "MintLaunch1",  # Same mint as create -> MUST NOT be deduped!
                            "traderPublicKey": "Buyer1",
                            "solAmount": 1.8,
                            "tokenAmount": 1_000_000,
                            "marketCapSol": 45.0,
                            "signature": "sig_buy_1",
                        }
                    )
                )
                self._incoming.put_nowait(
                    json.dumps(
                        {
                            "txType": "migrate",
                            "mint": "MintGrad1",
                            "pool": "PumpSwapPool1",
                        }
                    )
                )

        async def send(self, raw: str) -> None:
            self.sent.append(json.loads(raw))

        async def recv(self) -> str:
            item = await self._incoming.get()
            if isinstance(item, Exception):
                raise item
            return item

        async def __aenter__(self) -> FakeWs:
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

    created_ws: list[FakeWs] = []

    def fake_connect(*_a: object, **_kw: object) -> FakeWs:
        ws = FakeWs(len(created_ws))
        created_ws.append(ws)
        return ws

    monkeypatch.setattr("src.clients.pumpportal.websockets.connect", fake_connect)

    async def _on_launch(e: NewLaunchEvent) -> None:
        launches.append(e)

    async def _on_trade(e: LiveTradeEvent) -> None:
        trades.append(e)

    async def _on_mig(e: MigrationEvent) -> None:
        migrations.append(e)

    stream = PumpPortalStream(
        on_launch=_on_launch,
        on_trade=_on_trade,
        on_migration=_on_mig,
    )
    # Pre-subscribe an armed mint BEFORE connect -> must be auto-subscribed on connect
    stream.subscribe_token_trades("ArmedMintA")

    task = asyncio.create_task(stream.run_forever())
    await asyncio.sleep(0.08)

    assert stream.ws_healthy is True
    assert len(launches) == 1 and launches[0].mint == "MintLaunch1"
    assert len(trades) == 1 and trades[0].mint == "MintLaunch1" and trades[0].sol_amount == 1.8
    assert len(migrations) == 1 and migrations[0].mint == "MintGrad1"

    # Dynamic subscribe & unsubscribe on live WS
    stream.subscribe_token_trades("ArmedMintB")
    await asyncio.sleep(0.05)
    stream.unsubscribe_token_trades("ArmedMintA")
    await asyncio.sleep(0.05)

    methods0 = [(f.get("method"), f.get("keys")) for f in sent_frames_by_conn[0]]
    assert ("subscribeNewToken", None) in methods0
    assert ("subscribeMigration", None) in methods0
    assert ("subscribeTokenTrade", ["ArmedMintA"]) in methods0
    assert ("subscribeTokenTrade", ["ArmedMintB"]) in methods0
    assert ("unsubscribeTokenTrade", ["ArmedMintA"]) in methods0

    # Force disconnect -> verify reconnect auto-resubscribes remaining active mint (`ArmedMintB`)
    created_ws[0]._incoming.put_nowait(RuntimeError("simulated drop"))
    await asyncio.sleep(0.05)
    # Speed up backoff wait by stopping after verifying second connect or checking state
    stream.stop()
    await task

    assert stream.active_trade_subscriptions == ["ArmedMintB"]


@pytest.mark.asyncio
async def test_adaptive_hold_early_abort_early_fire_and_failover_fallback(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "live_hold.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_mode=True,
        sniper_confirm_hold_seconds=45.0,
        adaptive_hold_enabled=True,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []

    async def on_alert(wc: WatchedCandidate, _s: TokenSnapshot, _bd) -> bool:
        dispatched.append(wc.mint)
        return True

    t0 = 1_825_000_000.0

    async def fake_swaps(_mint: str, limit: int = 30, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        return [
            SwapEvent(f"sw_{i}", t0 + i, 200.0, "buy", f"OrganicW_{i}", 0.0000075)
            for i in range(7)
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    async def _noop(_e) -> None:
        return None

    pump_stream = PumpPortalStream(on_launch=_noop)
    pump_stream._ws_connected = True  # Simulate healthy live WS

    watcher = RevivalWatcher(
        cfg,
        store,
        jup,
        be,
        rpc,
        cat,
        on_alert=on_alert,
        pump_stream=pump_stream,
    )

    def make_snap(mint: str, sym: str, mcap: float = 7200.0) -> TokenSnapshot:
        return TokenSnapshot(
            mint=mint,
            symbol=sym,
            name=sym,
            mcap=mcap,
            liquidity=4500.0,
            usd_price=mcap / 1e9,
            created_at_ts=t0 - 8 * 3600.0,
            launchpad="pump.fun",
            holder_count=90,
            top_holders_pct=24.0,
            vol_5m=1250.0,
            buy_vol_5m=1050.0,
            sell_vol_5m=200.0,
            vol_1h=1250.0,
            vol_24h=1250.0,
            num_organic_buyers_5m=7,
            price_change_5m=30.0,
            price_change_1h=32.0,
        )

    # 1) Instant Early-Abort: armed coin whose 2.0 SOL ignition buyer dumps >=50% at +8s -> disarms immediately!
    snap_dump = make_snap("DumpAbortMint", "DUMPR")
    await watcher.enroll_candidate(snap_dump, age_minutes=480.0, now_ts=t0)
    assert watcher._ring["DumpAbortMint"].armed_at_ts == t0
    assert "DumpAbortMint" in pump_stream.active_trade_subscriptions

    await watcher.handle_live_trade(
        LiveTradeEvent("DumpAbortMint", "BigBuyer1", "buy", 2.0, 1000.0, 42.0, "s1", t0 + 2.0)
    )
    await watcher.handle_live_trade(
        LiveTradeEvent("DumpAbortMint", "BigBuyer1", "sell", 1.2, 600.0, 41.0, "s2", t0 + 7.0)
    )

    async def fake_mints_1(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"DumpAbortMint": replace(snap_dump, mcap=7150.0)}

    jup.get_by_mints = fake_mints_1  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 8.0)
    assert watcher._ring["DumpAbortMint"].armed_at_ts == 0.0
    assert "DumpAbortMint" not in pump_stream.active_trade_subscriptions
    assert dispatched == []

    # 2) Adaptive Early-Fire: sub-$10k armed revival gets 3 fresh buyers + >=2.5 SOL net flow, 0 ignition sells -> fires at +20s!
    snap_fast = make_snap("FastFireMint", "FAST")
    await watcher.enroll_candidate(snap_fast, age_minutes=480.0, now_ts=t0 + 10.0)
    assert watcher._ring["FastFireMint"].armed_at_ts == t0 + 10.0

    for idx in range(3):
        await watcher.handle_live_trade(
            LiveTradeEvent(
                "FastFireMint",
                f"FreshHoldBuyer_{idx}",
                "buy",
                1.0,
                500.0,
                44.0 + idx,
                f"sf_{idx}",
                t0 + 12.0 + idx,
            )
        )

    async def fake_mints_2(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"FastFireMint": replace(snap_fast, mcap=7600.0)}

    jup.get_by_mints = fake_mints_2  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 30.0)  # Only 20s elapsed (< 45s) -> fires early!
    assert "FastFireMint" in dispatched
    assert "FastFireMint" not in pump_stream.active_trade_subscriptions

    # 3) Failover fallback: when WS is unhealthy (PumpV3 failover), MUST wait full 45s hold!
    pump_stream._ws_connected = False
    snap_fail = make_snap("FailoverMint", "FAILO")
    await watcher.enroll_candidate(snap_fail, age_minutes=480.0, now_ts=t0 + 100.0)
    for idx in range(4):
        await watcher.handle_live_trade(
            LiveTradeEvent(
                "FailoverMint",
                f"FailBuyer_{idx}",
                "buy",
                1.2,
                500.0,
                44.0,
                f"ff_{idx}",
                t0 + 102.0 + idx,
            )
        )

    async def fake_mints_3(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"FailoverMint": replace(snap_fail, mcap=7500.0)}

    jup.get_by_mints = fake_mints_3  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 125.0)  # +25s -> must NOT early-fire in failover!
    assert "FailoverMint" not in dispatched
    await watcher.poll_once(now_ts=t0 + 146.0)  # +46s -> fires via standard 45s REST hold!
    assert "FailoverMint" in dispatched

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, suppressed_reason FROM alert_call_log WHERE mint = 'DumpAbortMint'"
    ) as cur:
        row = await cur.fetchone()
    assert row is not None and row[1] == "live_ignition_buyer_dump"

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_pumpportal_api_key_rejection_fallback_and_prearm_ignition_wallet_abort(
    tmp_path: Path,
) -> None:
    # 1) Live PumpPortal server rejection on subscribeTokenTrade flips trade_stream_healthy=False
    async def _noop(_e) -> None:
        return None

    stream = PumpPortalStream(on_launch=_noop)
    stream._ws_connected = True
    assert stream.ws_healthy is True
    assert stream.trade_stream_healthy is True

    await stream._handle_ws_message(
        {
            "message": "'subscribeTokenTrade' and 'subscribeAccountTrade' methods are only available when connecting with an API key funded with at least 0.02 SOL."
        }
    )
    assert stream.ws_healthy is True
    assert stream.trade_stream_healthy is False

    # 2) Pre-arm wakeup buyer captured during silence verification triggers early-abort if they dump during hold
    db_file = tmp_path / "prearm_abort.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_mode=True,
        sniper_confirm_hold_seconds=45.0,
        adaptive_hold_enabled=True,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    t0 = 1_826_000_000.0

    async def swaps_with_whale(_m: str, limit: int = 30, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        return [
            SwapEvent("w_big", t0 - 15.0, 900.0, "buy", "PreArmWhale1", 0.000007),
            SwapEvent("w_2", t0 - 14.0, 200.0, "buy", "PreArmBuyer2", 0.000007),
            SwapEvent("w_3", t0 - 13.0, 150.0, "buy", "PreArmBuyer3", 0.000007),
            SwapEvent("w_4", t0 - 12.0, 120.0, "buy", "PreArmBuyer4", 0.000007),
            SwapEvent("w_5", t0 - 11.0, 110.0, "buy", "PreArmBuyer5", 0.000007),
        ], True

    be.get_recent_swaps = swaps_with_whale  # type: ignore[method-assign]
    stream2 = PumpPortalStream(on_launch=_noop)
    stream2._ws_connected = True
    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=lambda *_: asyncio.sleep(0, result=True), pump_stream=stream2)

    snap = TokenSnapshot(
        mint="PreArmAbortMint", symbol="PREAB", name="PreArm",
        mcap=7200.0, liquidity=4500.0, usd_price=0.0000072,
        created_at_ts=t0 - 8 * 3600.0, launchpad="pump.fun",
        holder_count=90, top_holders_pct=22.0,
        vol_5m=1600.0, buy_vol_5m=1480.0, sell_vol_5m=120.0,
        vol_1h=1600.0, vol_24h=1600.0, num_organic_buyers_5m=5,
        price_change_5m=30.0, price_change_1h=30.0,
    )
    await watcher.enroll_candidate(snap, age_minutes=480.0, now_ts=t0)
    wc = watcher._ring["PreArmAbortMint"]
    assert wc.armed_at_ts == t0
    assert wc.ignition_wallets[0] == "PreArmWhale1"

    # PreArmWhale1 sells 1.0 SOL during hold (without buying during hold!) -> instant early abort at +7s!
    await watcher.handle_live_trade(
        LiveTradeEvent("PreArmAbortMint", "PreArmWhale1", "sell", 1.0, 500.0, 40.0, "dump_sig", t0 + 6.0)
    )
    async def fake_m(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"PreArmAbortMint": replace(snap, mcap=7150.0)}

    jup.get_by_mints = fake_m  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 7.0)
    assert watcher._ring["PreArmAbortMint"].armed_at_ts == 0.0

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()
