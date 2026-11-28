from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import sqlite3
import httpx
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.pump_v3 import PumpV3Client, parse_pump_coin_v3, sanitize_pump_ath
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.discovery import DiscoveryEngine
from src.models import TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.scoring.verified_score import compute_pump_verified_score
from src.state import StateStore
from src.telegram import (
    build_alert_html,
    build_pump_verified_info_brief_html,
    build_pump_verified_info_html,
    build_summary_brief_html,
)
from src.watcher import RevivalWatcher


def test_pump_v3_parser_and_ath_sanitization() -> None:
    assert sanitize_pump_ath(6_270_318.0, 8_910.0) == 6_270_318.0
    assert sanitize_pump_ath(83_300_668_158.0, 2_000.0) == 0.0
    assert sanitize_pump_ath(60_000_000.0, 10_000.0) == 0.0

    parsed = parse_pump_coin_v3(
        {
            "mint": "51SfaAyrYaR8FpibXT4TXtxEpnZSNoDwYVRojtKupump",
            "name": "Backed By Belief",
            "symbol": "Nothing",
            "program": "pump",
            "complete": True,
            "created_timestamp": 1793048465000,
            "ath_market_cap": 2520984.19,
            "usd_market_cap": 22099.73,
            "canonical_pool_liquidity_usd": 7261.83,
            "price_usd": 2.262e-5,
            "pump_swap_pool": "GfgxhqZmKF1V2MfS94LdmK8Ckgf7rhzPJdZztTJjZKHQ",
            "verified": True,
            "security_verdict": {
                "verdict": "allow",
                "reasons": ["operator_bypass"],
                "decided_by": "bypass",
                "updated_at": 1795301870042,
            },
        }
    )
    assert parsed is not None
    assert parsed.verified is True
    assert parsed.is_operator_bypass is True
    assert abs(parsed.verified_updated_at_ts - 1795301870.042) < 0.01
    assert parsed.pump_ath_mcap == 2520984.19
    assert parsed.complete is True


@pytest.mark.asyncio
async def test_pump_v3_client_backoff_on_403_and_429() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(429, text="Too Many Requests")

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as http:
        client = PumpV3Client(http_client=http, max_concurrency=2, max_rps=10.0)
        res1 = await client.get_coin_v3("51SfaAyrYaR8FpibXT4TXtxEpnZSNoDwYVRojtKupump")
        assert res1 is None
        assert client.in_backoff() is True
        assert calls == 1

        res2 = await client.get_verified_from_feed()
        res3 = await client.get_coin_v3("7GUnr7krtQhJwd6ASY2VUprd9t4c64zcgCsjdmZepump")
        assert res2 == []
        assert res3 is None
        assert calls == 1


@pytest.mark.asyncio
async def test_v63_zero_bid_false_to_true_checkmark_flip_up_to_250k_and_no_delayed_stage2(
    tmp_path: Path,
) -> None:
    """
    Verifies v6.3 default behavior:
      - Cold-boot baseline indexes both `verified=False` and `verified=True` coins with 0 spam
        (even if an already-verified coin like `backpack` refreshes `security_verdict.updated_at`).
      - The instant a tracked `verified=False` coin flips `False -> True` (both sub-$35k dormant
        OG `Chameleon` at $7.5k AND $172k mid-cap `CHUD` <= $250k) with ZERO bids/trades,
        `[NEW PUMP VERIFIED]` dispatches immediately!
      - Stage 2 delayed wakeup calls on old verified coins stay OFF (`pump_verified_stage2_enabled=False`)
        and Paper stays 100% isolated (`0` `dispatched=1` rows in `alert_call_log`).
    """
    now = 1_795_350_000.0
    db_path = tmp_path / "kintsugi_v63_zero_bid.sqlite"
    assert ScannerConfig(db_path=db_path).pump_verified_mode is False
    assert ScannerConfig(db_path=db_path).pump_verified_info_ping_enabled is False
    cfg = ScannerConfig(
        db_path=db_path,
        pump_verified_mode=True,
        pump_verified_info_ping_enabled=True,
    )
    assert cfg.pump_verified_mode is True
    assert cfg.pump_verified_stage2_enabled is False
    assert cfg.pump_verified_info_max_mcap_usd == 250_000.0

    store = StateStore(db_path)
    await store.open()

    backpack_old_mint = "G6autZruJLEzYKRh84qTsbVhrTvLEbjBYdHnBQH1zitp"
    chud_172k_mint = "21rKrtBzibPAZHAHQRzGiGDSh7XimCKB2a8VgsjZpump"
    cham_7k_mint = "Exv4ix6ZjWXexSkf4ZUvUbMcXCoGMksTp1NDG74wpump"
    pnut_25m_mint = "2qEHjDLDLbuBgRYvsxhc5D6uDWAivNFZGan56P1tpump"

    # Initial state at T=0: backpack & pnut already verified=True; CHUD ($172k) & Chameleon ($7.5k) verified=False!
    coin_db = {
        pnut_25m_mint: {
            "mint": pnut_25m_mint,
            "symbol": "Pnut",
            "name": "Peanut",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 90 * 86400) * 1000),
            "usd_market_cap": 25_500_000.0,
            "ath_market_cap": 2_300_000_000.0,
            "canonical_pool_liquidity_usd": 2_400_000.0,
            "verified": False,
            "security_verdict": {"reasons": ["benign"], "updated_at": int((now - 600) * 1000)},
        },
        backpack_old_mint: {
            "mint": backpack_old_mint,
            "symbol": "backpack",
            "name": "Bear 89 Backpack",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 53 * 86400) * 1000),
            "usd_market_cap": 16_500.0,
            "ath_market_cap": 5_308_662.0,
            "canonical_pool_liquidity_usd": 6_100.0,
            "pump_swap_pool": "BackpackPool",
            "verified": True,
            # Simulate Pump.fun refreshing updated_at on trade even though coin was already verified:
            "security_verdict": {"reasons": ["operator_bypass"], "updated_at": int((now - 10) * 1000)},
        },
        chud_172k_mint: {
            "mint": chud_172k_mint,
            "symbol": "CHUD",
            "name": "Chud",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 30 * 86400) * 1000),
            "usd_market_cap": 172_090.0,
            "ath_market_cap": 4_381_863.0,
            "canonical_pool_liquidity_usd": 38_000.0,
            "pump_swap_pool": "ChudPool",
            "verified": False,
            "security_verdict": {"reasons": ["benign"], "updated_at": int((now - 7200) * 1000)},
        },
        cham_7k_mint: {
            "mint": cham_7k_mint,
            "symbol": "Chameleon",
            "name": "Chameleon",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 20 * 86400) * 1000),
            "usd_market_cap": 7_516.0,
            "ath_market_cap": 889_248.0,
            "canonical_pool_liquidity_usd": 4_100.0,
            "pump_swap_pool": "ChamPool",
            "verified": False,
            "security_verdict": {"reasons": ["benign"], "updated_at": int((now - 7200) * 1000)},
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        path = request.url.path
        if host == "frontend-api-v3.pump.fun":
            if path == "/coins":
                sort_val = request.url.params.get("sort")
                off = int(request.url.params.get("offset", "0"))
                if sort_val == "market_cap":
                    if off in (0, 250):
                        return httpx.Response(
                            200,
                            json=[coin_db[pnut_25m_mint], coin_db[chud_172k_mint], coin_db[backpack_old_mint]],
                        )
                    return httpx.Response(200, json=[])
                return httpx.Response(200, json=[coin_db[backpack_old_mint]])
            if path.startswith("/coins-v3/"):
                m = path.split("/coins-v3/", 1)[1]
                return httpx.Response(200, json=coin_db[m]) if m in coin_db else httpx.Response(404)
        return httpx.Response(200, json=[])

    class EmptyCacheJupiter(JupiterClient):
        async def get_by_mints(self, mints: list[str]) -> dict[str, TokenSnapshot]:
            # Prove 0-bid dead coins fire immediately even if Jupiter has $0 volume / empty cache!
            return {}

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as http:
        jup = EmptyCacheJupiter(SecretStr("test"), AsyncRateGate(4, 10.0), http_client=http)
        be = BirdeyeClient(SecretStr(""), AsyncRateGate(3, 10.0), BirdeyeCuGovernor(store), http_client=http)
        rpc = SolanaRpcFallback(SecretStr(""), AsyncRateGate(2, 5.0), http_client=http)
        pump_v3 = PumpV3Client(http_client=http, max_concurrency=2, max_rps=50.0)
        cat = CatalystDetector(cfg, store)

        pings: list[tuple[str, float]] = []
        stage2_calls: list[str] = []

        async def _on_info(snap: TokenSnapshot, ver_ts: float, ath: float, age_m: float, ts: float) -> bool:
            pings.append((snap.symbol, snap.mcap))
            return True

        async def _on_alert(wc: WatchedCandidate, snap: TokenSnapshot, bd: RevivalScoreBreakdown) -> bool:
            stage2_calls.append(snap.symbol)
            return True

        watcher = RevivalWatcher(
            config=cfg,
            store=store,
            jupiter=jup,
            birdeye=be,
            rpc_fallback=rpc,
            catalyst_detector=cat,
            on_alert=_on_alert,
            dex_http_client=http,
            pump_v3=pump_v3,
            on_verified_info=_on_info,
        )
        discovery = DiscoveryEngine(
            config=cfg,
            store=store,
            jupiter=jup,
            birdeye=be,
            catalyst=cat,
            watcher=watcher,
            http_client=http,
            pump_v3=pump_v3,
        )

        # Enqueue sub-$35k dormant OG `Chameleon` into tracker (`verified_state = -1`)
        await store.enqueue_pump_tracker_mints([cham_7k_mint], default_mcap_usd=7_516.0)

        # Sweep 1 (T=now): baselines market_cap index + baselines `Chameleon` as verified=0 -> 0 alerts!
        await discovery.run_pump_verified_sweep_once(now_ts=now)
        assert pings == []
        assert stage2_calls == []
        assert store.get_pump_tracker_state(chud_172k_mint) == 0
        assert store.get_pump_tracker_state(cham_7k_mint) == 0
        assert store.get_pump_tracker_state(backpack_old_mint) == 1

        # Now Pump.fun operator flips `verified: True` on CHUD ($172k), Chameleon ($7.5k), AND Pnut ($25.5M)
        # with ZERO trades / ZERO buyers!
        for m in (chud_172k_mint, cham_7k_mint, pnut_25m_mint):
            coin_db[m] = {**coin_db[m], "verified": True}

        # Advance past 15m recheck window so dormant `Chameleon` + rotating `market_cap` band both sweep:
        for step in range(6):
            await discovery.run_pump_verified_sweep_once(now_ts=now + 950.0 + step * 10.0)

        # Both CHUD ($172k <= $250k) and Chameleon ($7.5k) fired immediately with 0 bids; Pnut ($25.5M) skipped; backpack never re-fired!
        assert {p[0] for p in pings} == {"CHUD", "Chameleon"}
        assert len(pings) == 2
        assert stage2_calls == []

        await store.close()
        ro = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        assert ro.execute("SELECT COUNT(*) FROM alert_call_log WHERE dispatched=1").fetchone()[0] == 0
        ro.close()


@pytest.mark.asyncio
async def test_optional_stage2_pump_verified_real_replay_when_enabled(tmp_path: Path) -> None:
    now = 1_795_302_000.0
    db_path = tmp_path / "kintsugi_v63_stage2_opt.sqlite"
    cfg = ScannerConfig(
        db_path=db_path,
        pump_verified_mode=True,
        pump_verified_info_ping_enabled=True,
        pump_verified_stage2_enabled=True,
        pump_verified_confirm_hold_seconds=25.0,
    )
    store = StateStore(db_path)
    await store.open()

    nothing_mint = "51SfaAyrYaR8FpibXT4TXtxEpnZSNoDwYVRojtKupump"
    npc_mint = "7GUnr7krtQhJwd6ASY2VUprd9t4c64zcgCsjdmZepump"
    moustache_mint = "J9WL4zQVCFvLTydjtHoMGcLasjhRMZomnVmp4Y2cpump"
    gta_mint = "BsbsB3WLq7vbY5En3MBCAsTrcwaCxNKY2Mp5pGuLpump"
    pnut_mint = "2qEHjDLDLbuBgRYvsxhc5D6uDWAivNFZGan56P1tpump"

    coin_db = {
        pnut_mint: {
            "mint": pnut_mint,
            "symbol": "Pnut",
            "name": "Peanut",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 90 * 86400) * 1000),
            "usd_market_cap": 25_500_000.0,
            "ath_market_cap": 2_300_000_000.0,
            "canonical_pool_liquidity_usd": 2_400_000.0,
            "verified": True,
            "security_verdict": {"reasons": ["operator_bypass"], "updated_at": int((now - 120) * 1000)},
        },
        nothing_mint: {
            "mint": nothing_mint,
            "symbol": "Nothing",
            "name": "Backed By Belief",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 26 * 86400) * 1000),
            "usd_market_cap": 12_545.0,
            "ath_market_cap": 2_520_984.0,
            "canonical_pool_liquidity_usd": 7_262.0,
            "pump_swap_pool": "NothingPool",
            "verified": True,
            "security_verdict": {"reasons": ["operator_bypass"], "updated_at": int((now - 30) * 1000)},
        },
        gta_mint: {
            "mint": gta_mint,
            "symbol": "GTA",
            "name": "Grand Theft Auto",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 40 * 86400) * 1000),
            "usd_market_cap": 89_420.0,
            "ath_market_cap": 1_848_812.0,
            "canonical_pool_liquidity_usd": 24_000.0,
            "pump_swap_pool": "GtaPool",
            "verified": True,
            "security_verdict": {"reasons": ["operator_bypass"], "updated_at": int((now - 20) * 1000)},
        },
        npc_mint: {
            "mint": npc_mint,
            "symbol": "NPC",
            "name": "NPCs",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 58 * 86400) * 1000),
            "usd_market_cap": 12_733.0,
            "ath_market_cap": 6_270_318.0,
            "canonical_pool_liquidity_usd": 5_580.0,
            "pump_swap_pool": "NpcPool",
            "verified": True,
            "security_verdict": {"reasons": ["operator_bypass"], "updated_at": int((now - 42) * 1000)},
        },
        moustache_mint: {
            "mint": moustache_mint,
            "symbol": "Moustache",
            "name": "Moustache",
            "program": "pump",
            "complete": True,
            "created_timestamp": int((now - 45 * 86400) * 1000),
            "usd_market_cap": 5_740.0,
            "ath_market_cap": 1_104_161.0,
            "canonical_pool_liquidity_usd": 3_400.0,
            "pump_swap_pool": "MoustachePool",
            "verified": True,
            "security_verdict": {"reasons": ["operator_bypass"], "updated_at": int((now - 14 * 3600) * 1000)},
        },
    }

    jup_snaps: dict[str, TokenSnapshot] = {
        nothing_mint: TokenSnapshot(
            mint=nothing_mint,
            symbol="Nothing",
            name="Backed By Belief",
            mcap=12_545.0,
            liquidity=7_262.0,
            usd_price=1.284e-5,
            created_at_ts=now - 26 * 86400,
            graduated_pool="NothingPool",
            launchpad="pump.fun",
            holder_count=4058,
            top_holders_pct=31.6,
            dev_balance_pct=0.0,
        ),
        gta_mint: TokenSnapshot(
            mint=gta_mint,
            symbol="GTA",
            name="Grand Theft Auto",
            mcap=89_420.0,
            liquidity=24_000.0,
            usd_price=8.942e-5,
            created_at_ts=now - 40 * 86400,
            graduated_pool="GtaPool",
            launchpad="pump.fun",
            holder_count=2100,
            top_holders_pct=25.0,
            dev_balance_pct=0.0,
        ),
        npc_mint: TokenSnapshot(
            mint=npc_mint,
            symbol="NPC",
            name="NPCs",
            mcap=12_733.56,
            liquidity=5_580.51,
            usd_price=1.5105e-5,
            created_at_ts=now - 58 * 86400,
            graduated_pool="NpcPool",
            launchpad="pump.fun",
            holder_count=3516,
            top_holders_pct=21.8,
            dev_balance_pct=0.0,
            vol_5m=972.71,
            buy_vol_5m=972.71,
            sell_vol_5m=0.0,
            vol_1h=972.71,
            buy_vol_1h=972.71,
            sell_vol_1h=0.0,
            num_buys_5m=18,
            num_sells_5m=0,
            num_traders_5m=15,
            num_organic_buyers_5m=15,
            num_net_buyers_5m=15,
            price_change_5m=40.5,
            price_change_1h=42.3,
        ),
        moustache_mint: TokenSnapshot(
            mint=moustache_mint,
            symbol="Moustache",
            name="Moustache",
            mcap=5_740.0,
            liquidity=3_400.0,
            usd_price=5.74e-6,
            created_at_ts=now - 45 * 86400,
            graduated_pool="MoustachePool",
            launchpad="pump.fun",
            holder_count=820,
            top_holders_pct=24.0,
            dev_balance_pct=0.0,
        ),
    }

    def mock_handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        path = request.url.path
        if host == "frontend-api-v3.pump.fun":
            if path == "/coins":
                sort_val = request.url.params.get("sort")
                off = int(request.url.params.get("offset", "0"))
                if sort_val == "market_cap":
                    return httpx.Response(200, json=[coin_db[pnut_mint]] if off == 0 else [])
                return httpx.Response(
                    200,
                    json=(
                        [
                            coin_db[pnut_mint],
                            coin_db[nothing_mint],
                            coin_db[gta_mint],
                            coin_db[npc_mint],
                            coin_db[moustache_mint],
                        ]
                        if off == 0
                        else []
                    ),
                )
            if path.startswith("/coins-v3/"):
                m = path.split("/coins-v3/", 1)[1]
                if m in coin_db:
                    return httpx.Response(200, json=coin_db[m])
                return httpx.Response(404, json={"statusCode": 404})
        if host == "api.dexscreener.com":
            return httpx.Response(200, json=[{"dexId": "pumpswap", "liquidity": {"usd": 8000}}])
        if host == "public-api.birdeye.so" and "/txs/token" in path:
            m = request.url.params.get("address", "")
            px = 1.51e-5 if m == npc_mint else 9.6e-6
            items = [
                {
                    "txHash": f"tx_{i}",
                    "blockUnixTime": int(now - 30 + i),
                    "owner": f"BuyerWallet{i}",
                    "side": "buy",
                    "from": {"address": "So11111111111111111111111111111111111111112", "uiAmount": 1.0, "price": 80.0},
                    "to": {"address": m, "uiAmount": 5000000.0, "price": px},
                }
                for i in range(8)
            ]
            return httpx.Response(200, json={"success": True, "data": {"items": items}})
        return httpx.Response(200, json=[])

    class StubJupiter(JupiterClient):
        async def get_by_mints(self, mints: list[str]) -> dict[str, TokenSnapshot]:
            return {m: jup_snaps[m] for m in mints if m in jup_snaps}

    transport = httpx.MockTransport(mock_handler)
    async with httpx.AsyncClient(transport=transport) as http:
        jup = StubJupiter(SecretStr("test"), AsyncRateGate(4, 10.0), http_client=http)
        cu_gov = BirdeyeCuGovernor(store)
        be = BirdeyeClient(SecretStr(""), AsyncRateGate(3, 10.0), cu_gov, http_client=http)
        rpc = SolanaRpcFallback(SecretStr(""), AsyncRateGate(2, 5.0), http_client=http)
        pump_v3 = PumpV3Client(http_client=http, max_concurrency=2, max_rps=50.0)
        cat = CatalystDetector(cfg, store)

        stage1_pings: list[tuple[str, float, float]] = []
        stage2_alerts: list[tuple[str, str, float, float]] = []

        async def _on_info(
            snap: TokenSnapshot, ver_ts: float, ath: float, age_m: float, ts: float
        ) -> bool:
            html_card = build_pump_verified_info_html(snap, ver_ts, ath, age_m, ts)
            brief_card = build_pump_verified_info_brief_html(snap, ver_ts, ath, ts)
            assert "[NEW PUMP VERIFIED]" in html_card
            assert "[NEW PUMP VERIFIED]" in brief_card
            stage1_pings.append((snap.symbol, snap.mcap, ath))
            return True

        async def _on_alert(
            wc: WatchedCandidate, snap: TokenSnapshot, bd: RevivalScoreBreakdown
        ) -> bool:
            html_card = build_alert_html(wc, snap, bd)
            brief_card = build_summary_brief_html(wc, snap, bd)
            assert "[PUMP VERIFIED]" in html_card
            assert "✅" in brief_card
            stage2_alerts.append((snap.symbol, bd.label, bd.total_score, snap.mcap))
            return True

        watcher = RevivalWatcher(
            config=cfg,
            store=store,
            jupiter=jup,
            birdeye=be,
            rpc_fallback=rpc,
            catalyst_detector=cat,
            on_alert=_on_alert,
            dex_http_client=http,
            pump_v3=pump_v3,
            on_verified_info=_on_info,
        )
        discovery = DiscoveryEngine(
            config=cfg,
            store=store,
            jupiter=jup,
            birdeye=be,
            catalyst=cat,
            watcher=watcher,
            http_client=http,
            pump_v3=pump_v3,
        )

        await discovery.run_pump_verified_sweep_once(now_ts=now)
        assert {s[0] for s in stage1_pings} == {"Nothing", "GTA", "NPC"}
        assert stage2_alerts == []

        jup_snaps[npc_mint] = replace(jup_snaps[npc_mint], mcap=13_400.0, usd_price=1.59e-5)
        await watcher.poll_once(now_ts=now + 27.0)
        assert len(stage2_alerts) == 1
        assert stage2_alerts[0][0] == "NPC"

        jup_snaps[moustache_mint] = replace(
            jup_snaps[moustache_mint],
            mcap=9_590.0,
            usd_price=9.59e-6,
            vol_5m=820.0,
            buy_vol_5m=760.0,
            sell_vol_5m=60.0,
            vol_1h=820.0,
            buy_vol_1h=760.0,
            sell_vol_1h=60.0,
            num_buys_5m=11,
            num_sells_5m=1,
            num_traders_5m=8,
            num_organic_buyers_5m=7,
            num_net_buyers_5m=7,
            price_change_5m=28.0,
            price_change_1h=28.0,
        )
        await watcher.poll_once(now_ts=now + 40.0)
        await watcher.poll_once(now_ts=now + 68.0)
        assert [a[0] for a in stage2_alerts] == ["NPC", "Moustache"]
        await store.close()


def test_pump_verified_score_bounds() -> None:
    floor_bd = compute_pump_verified_score(
        mcap_usd=30_000.0,
        net_buy_5m_usd=450.0,
        organic_buyers_5m=5,
        buy_skew_5m=0.72,
        price_change_5m=10.0,
        silence_minutes=0.0,
        holder_count=60,
        pump_ath_mcap=0.0,
        verified_age_minutes=2000.0,
    )
    assert 64.0 <= floor_bd.total_score <= 80.9

    npc_bd = compute_pump_verified_score(
        mcap_usd=12_733.0,
        net_buy_5m_usd=972.7,
        organic_buyers_5m=15,
        buy_skew_5m=1.0,
        price_change_5m=40.5,
        silence_minutes=60.0,
        holder_count=3516,
        pump_ath_mcap=6_270_318.0,
        verified_age_minutes=0.7,
    )
    assert 75.0 <= npc_bd.total_score <= 84.9

    blowoff_bd = compute_pump_verified_score(
        mcap_usd=20_000.0,
        net_buy_5m_usd=2_500.0,
        organic_buyers_5m=22,
        buy_skew_5m=0.96,
        price_change_5m=130.0,
        silence_minutes=120.0,
        holder_count=2500,
        pump_ath_mcap=3_000_000.0,
        verified_age_minutes=2.0,
    )
    assert blowoff_bd.total_score >= 85.0


@pytest.mark.asyncio
async def test_pumpportal_502_invalid_status_fails_over_silently_to_pump_v3_recent_launches(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import asyncio
    import logging
    from src.clients.pumpportal import PumpPortalStream
    from src.models import NewLaunchEvent

    def mock_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params.get("sort") == "created_timestamp"
        return httpx.Response(
            200,
            json=[
                {
                    "mint": "NewMint222222222222222222222222222222222pump",
                    "symbol": "TWO",
                    "name": "Second Launch",
                    "creator": "DeployerTwo11111111111111111111111111111111",
                    "created_timestamp": 1_795_442_610_000,
                    "usd_market_cap": 4200.0,
                },
                {
                    "mint": "NewMint111111111111111111111111111111111pump",
                    "symbol": "ONE",
                    "name": "First Launch",
                    "creator": "DeployerOne11111111111111111111111111111111",
                    "created_timestamp": 1_795_442_605_000,
                    "usd_market_cap": 3900.0,
                },
            ],
        )

    class Fake502Response:
        status_code = 502

    class InvalidStatus(Exception):
        def __init__(self) -> None:
            super().__init__("server rejected WebSocket connection: HTTP 502")
            self.response = Fake502Response()

    ws_attempts = 0
    seen_events: list[NewLaunchEvent] = []

    class FakeConnectCtx:
        async def __aenter__(self) -> object:
            nonlocal ws_attempts
            ws_attempts += 1
            raise InvalidStatus()

        async def __aexit__(self, *args: object) -> None:
            return None

    monkeypatch.setattr(
        "src.clients.pumpportal.websockets.connect",
        lambda *a, **kw: FakeConnectCtx(),
    )

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_handler)) as http:
        pump_v3 = PumpV3Client(http_client=http, max_concurrency=2, max_rps=50.0)

        async def _on_launch(evt: NewLaunchEvent) -> None:
            seen_events.append(evt)

        stream = PumpPortalStream(
            on_launch=_on_launch,
            pump_v3=pump_v3,
            fallback_poll_interval_sec=1.0,
            ws_probe_interval_sec=5.0,
        )
        # Override _ws_probe_sec post-init for fast sub-second multi-cycle test
        stream._ws_probe_sec = 0.08
        stream._fallback_poll_sec = 0.03

        caplog.set_level(logging.INFO, logger="src.clients.pumpportal")
        task = asyncio.create_task(stream.run_forever())
        await asyncio.sleep(0.22)
        stream.stop()
        await task

    # Multiple WS 502 probes happened, ZERO WARNING spam emitted, only 1 INFO transition log!
    assert ws_attempts >= 2
    warn_records = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert warn_records == []
    info_msgs = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert len(info_msgs) == 1
    assert "HTTP 502" in info_msgs[0]
    assert "failing over to Pump.fun v3" in info_msgs[0]

    # Chronological order preserved + deduplicated across repeated polls + creator mapped to deployer
    assert [e.symbol for e in seen_events] == ["ONE", "TWO"]
    assert seen_events[0].deployer == "DeployerOne11111111111111111111111111111111"
    assert seen_events[0].source == "pump_v3"
