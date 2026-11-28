from __future__ import annotations

from pathlib import Path
import httpx
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient, parse_jupiter_token
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.discovery import DiscoveryEngine
from src.models import TokenSnapshot, WatchedCandidate
from src.prefilter import evaluate_prefilter
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.coiled_score import (
    compute_coiled_breakout_score,
    compute_pre_pop_55m_change_pct,
)
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.telegram import build_alert_html, build_summary_brief_html
from src.watcher import RevivalWatcher


def test_parse_jupiter_token_extracts_1h_and_6h_orderflow() -> None:
    snap = parse_jupiter_token(
        {
            "id": "CoiledGradMint11111111111111111111111111111",
            "symbol": "COIL",
            "name": "Coiled Floor",
            "mcap": 145000.0,
            "liquidity": 28500.0,
            "usdPrice": 0.000145,
            "graduatedPool": "RaydiumPoolAddr111",
            "launchpad": "pump.fun",
            "holderCount": 420,
            "firstPool": {"id": "CurvePool111", "createdAt": "2026-11-15T10:00:00Z"},
            "stats5m": {
                "buyVolume": 3600.0,
                "sellVolume": 450.0,
                "buyOrganicVolume": 3100.0,
                "numBuys": 14,
                "numSells": 3,
                "numTraders": 12,
                "numOrganicBuyers": 9,
                "numNetBuyers": 9,
                "priceChange": 12.5,
            },
            "stats1h": {
                "buyVolume": 14200.0,
                "sellVolume": 3800.0,
                "buyOrganicVolume": 12100.0,
                "numBuys": 68,
                "numSells": 21,
                "numTraders": 34,
                "numOrganicBuyers": 19,
                "numNetBuyers": 16,
                "priceChange": 26.0,
            },
            "stats6h": {
                "buyVolume": 28000.0,
                "sellVolume": 19000.0,
                "numNetBuyers": 24,
                "priceChange": -18.0,
            },
            "stats24h": {"buyVolume": 90000.0, "sellVolume": 95000.0, "priceChange": -42.0},
            "audit": {
                "mintAuthorityDisabled": True,
                "freezeAuthorityDisabled": True,
                "topHoldersPercentage": 23.4,
                "devBalancePercentage": 0.0,
            },
        }
    )
    assert snap is not None
    assert snap.is_graduated_amm is True
    assert snap.buy_vol_1h == 14200.0
    assert snap.sell_vol_1h == 3800.0
    assert snap.net_buy_1h == 10400.0
    assert abs(snap.buy_skew_1h - (14200.0 / 18000.0)) < 1e-6
    assert snap.num_organic_buyers_1h == 19
    assert snap.num_net_buyers_1h == 16
    assert snap.buy_vol_6h == 28000.0
    assert snap.price_change_6h == -18.0


def test_coiled_score_is_mcap_neutral_up_to_250k() -> None:
    # (1 + 0.26) / (1 + 0.12) - 1 = +12.5% pre-pop 55m compression!
    pre_55m = compute_pre_pop_55m_change_pct(26.0, 12.0)
    assert abs(pre_55m - 12.5) < 0.05

    bd_low = compute_coiled_breakout_score(
        mcap_usd=18000.0,
        liquidity_usd=5200.0,
        is_graduated_amm=True,
        net_buy_1h_usd=1800.0,  # 10% of MCap
        net_buy_5m_usd=540.0,   # 3% of MCap
        buy_skew_1h=0.74,
        buy_skew_5m=0.82,
        effective_buyers_1h=9,
        effective_buyers_5m=5,
        price_change_1h=24.0,
        price_change_5m=12.0,
        vol_accel_ratio=2.4,
        holder_count=160,
        holder_delta=6,
        retention_ratio=0.80,
    )
    bd_high = compute_coiled_breakout_score(
        mcap_usd=195000.0,
        liquidity_usd=36000.0,
        is_graduated_amm=True,
        net_buy_1h_usd=19500.0,  # Same 10% of MCap!
        net_buy_5m_usd=5850.0,   # Same 3% of MCap!
        buy_skew_1h=0.74,
        buy_skew_5m=0.82,
        effective_buyers_1h=17,
        effective_buyers_5m=10,
        price_change_1h=24.0,
        price_change_5m=12.0,
        vol_accel_ratio=2.4,
        holder_count=410,
        holder_delta=9,
        retention_ratio=0.80,
    )
    assert bd_low.label == "COILED BREAKOUT"
    assert bd_high.label == "COILED BREAKOUT"
    assert bd_high.mcap_pts >= 3.5  # Positive LP health bonus, ZERO high-MCap penalty!
    assert 64.0 <= bd_low.total_score <= 80.9
    assert 64.0 <= bd_high.total_score <= 80.9


@pytest.mark.asyncio
async def test_coiled_prefilter_enforces_250k_cap_and_proportional_depth(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "prefilter_coiled.sqlite")
    store = StateStore(cfg.db_path)
    await store.open()
    now = 1_795_000_000.0

    # 1) Valid $185k graduated PumpSwap post-dump floor with proportional inflow & $30k LP
    valid_185k = TokenSnapshot(
        mint="Grad185kValidMint",
        symbol="ACCUM",
        name="Graduated Floor",
        mcap=185_000.0,
        liquidity=30_000.0,
        usd_price=0.000185,
        created_at_ts=now - 12 * 3600.0,
        launchpad="pump.fun",
        graduated_pool="PumpSwapPool185k",
        vol_5m=1200.0,
        buy_vol_5m=950.0,
        sell_vol_5m=250.0,
        vol_1h=12_500.0,
        buy_vol_1h=9_200.0,
        sell_vol_1h=3_300.0,
        num_organic_buyers_1h=14,
        num_net_buyers_1h=12,
        price_change_5m=3.2,
        price_change_1h=14.5,
        price_change_24h=-38.0,
        top_holders_pct=22.0,
    )
    v_ok = evaluate_prefilter(valid_185k, cfg, store, now_ts=now)
    assert v_ok.passed is True
    assert v_ok.is_coiled_candidate is True
    assert v_ok.reason == "coiled_absorption_candidate"

    # 2) Above $250k ceiling -> rejected
    over_250k = TokenSnapshot(
        mint="Grad280kTooHigh",
        symbol="MEGA",
        name="Too Big",
        mcap=280_000.0,
        liquidity=50_000.0,
        usd_price=0.00028,
        created_at_ts=now - 12 * 3600.0,
        graduated_pool="PumpSwapPool280k",
        vol_5m=3000.0,
        buy_vol_5m=2500.0,
        sell_vol_5m=500.0,
        vol_1h=25_000.0,
        buy_vol_1h=20_000.0,
        sell_vol_1h=5_000.0,
        num_organic_buyers_1h=25,
        price_change_1h=15.0,
    )
    v_over = evaluate_prefilter(over_250k, cfg, store, now_ts=now)
    assert v_over.passed is False
    assert v_over.reason == "mcap_above_ceiling"

    # 3) $55k UNGRADUATED curve -> rejected (curves capped at $35k even in coiled mode)
    curve_55k = TokenSnapshot(
        mint="Curve55kTooHigh",
        symbol="LATECRV",
        name="Late Curve",
        mcap=55_000.0,
        liquidity=8_000.0,
        usd_price=0.000055,
        created_at_ts=now - 5 * 3600.0,
        launchpad="pump.fun",
        graduated_pool=None,
        vol_5m=800.0,
        buy_vol_5m=650.0,
        sell_vol_5m=150.0,
        vol_1h=6000.0,
        buy_vol_1h=4800.0,
        sell_vol_1h=1200.0,
        num_organic_buyers_1h=12,
        price_change_1h=18.0,
    )
    v_crv = evaluate_prefilter(curve_55k, cfg, store, now_ts=now)
    assert v_crv.passed is False
    assert v_crv.reason == "mcap_above_ceiling"

    # 4) $180k graduated pool with spoofed thin $5,000 liquidity (< 8% of $180k = $14,400) -> rejected
    thin_liq_180k = TokenSnapshot(
        mint="ThinLiq180kSpoof",
        symbol="SPOOF",
        name="Spoof Pool",
        mcap=180_000.0,
        liquidity=5_000.0,
        usd_price=0.00018,
        created_at_ts=now - 10 * 3600.0,
        graduated_pool="SpoofPool",
        vol_5m=1000.0,
        buy_vol_5m=800.0,
        sell_vol_5m=200.0,
        vol_1h=12_000.0,
        buy_vol_1h=9_000.0,
        sell_vol_1h=3_000.0,
        num_organic_buyers_1h=12,
        price_change_1h=10.0,
    )
    v_thin = evaluate_prefilter(thin_liq_180k, cfg, store, now_ts=now)
    assert v_thin.passed is False
    assert v_thin.reason == "insufficient_coiled_liquidity"

    # 5) Sub-$25k ($14k) intraday token accumulating steadily ($2,200 prior-55m buy vol, +2.5% 5m)
    #    Previously dropped as `sameday_active_chop_or_bleed` -> now rescued as coiled_candidate!
    sub25k_coiling = TokenSnapshot(
        mint="Sub25kCoilingMint",
        symbol="STEALTH",
        name="Stealth Sub25k",
        mcap=14_000.0,
        liquidity=6_200.0,
        usd_price=0.000014,
        created_at_ts=now - 6 * 3600.0,
        launchpad="pump.fun",
        graduated_pool="PumpSwapStealth",
        vol_5m=220.0,
        buy_vol_5m=180.0,
        sell_vol_5m=40.0,
        vol_1h=2_600.0,
        buy_vol_1h=2_050.0,
        sell_vol_1h=550.0,
        num_organic_buyers_1h=9,
        num_net_buyers_1h=8,
        price_change_5m=2.5,
        price_change_1h=11.0,
        top_holders_pct=25.0,
    )
    v_sub = evaluate_prefilter(sub25k_coiling, cfg, store, now_ts=now)
    assert v_sub.passed is True
    assert v_sub.is_coiled_candidate is True

    await store.close()


@pytest.mark.asyncio
async def test_verify_coiled_absorption_tape_blocks_wash_bots_whales_and_sybil_splitters(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "tape_coiled.sqlite")
    store = StateStore(cfg.db_path)
    await store.open()

    swaps_by_mint: dict[str, list[dict[str, object]]] = {}

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/txs/token":
            addr = request.url.params.get("address", "")
            return httpx.Response(200, json={"data": {"items": swaps_by_mint.get(addr, [])}})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    async def noop_alert(
        _wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=noop_alert)
    t0 = 1_795_010_000.0

    def _base_snap(mint: str) -> TokenSnapshot:
        return TokenSnapshot(
            mint=mint,
            symbol="TEST",
            name="Test",
            mcap=42_000.0,
            liquidity=11_000.0,
            usd_price=0.000042,
            created_at_ts=t0 - 8 * 3600.0,
            graduated_pool="PoolA",
            buy_vol_1h=4_500.0,
            sell_vol_1h=900.0,
            vol_1h=5_400.0,
            buy_vol_5m=1_100.0,
            sell_vol_5m=100.0,
            vol_5m=1_200.0,
            num_organic_buyers_1h=11,
            num_net_buyers_1h=10,
        )

    # A) Wash-bot churn: 8 wallets buy $200 each and sell $185 back -> retention < 65%
    wash_items: list[dict[str, object]] = []
    for i in range(8):
        wash_items.append(
            {"txHash": f"wb_{i}", "blockUnixTime": t0 - 1800 + i * 180, "volumeUSD": 200.0, "side": "buy", "owner": f"Bot_{i}"}
        )
        wash_items.append(
            {"txHash": f"ws_{i}", "blockUnixTime": t0 - 1700 + i * 180, "volumeUSD": 160.0, "side": "sell", "owner": f"Bot_{i}"}
        )
    swaps_by_mint["WashMint"] = wash_items
    r_wash = await watcher.verify_coiled_absorption_tape(_base_snap("WashMint"), t0)
    assert r_wash.passed is False
    assert r_wash.reason == "wash_bot_absorption_churn"

    # B) Single-whale concentration: 1 whale buys $3,000, 6 tiny wallets buy $45 each -> whale > 60%
    whale_items: list[dict[str, object]] = [
        {"txHash": "wh_0", "blockUnixTime": t0 - 1600, "volumeUSD": 3000.0, "side": "buy", "owner": "MegaWhale"}
    ]
    for i in range(6):
        whale_items.append(
            {"txHash": f"sm_{i}", "blockUnixTime": t0 - 1400 + i * 200, "volumeUSD": 45.0, "side": "buy", "owner": f"Retail_{i}"}
        )
    swaps_by_mint["WhaleMint"] = whale_items
    r_whale = await watcher.verify_coiled_absorption_tape(_base_snap("WhaleMint"), t0)
    assert r_whale.passed is False
    assert r_whale.reason == "single_whale_concentration"

    # C) Robotic Sybil splitter: 8 wallets each buy almost identical $150.00 clips (CV < 0.08)
    sybil_items = [
        {
            "txHash": f"syb_{i}",
            "blockUnixTime": t0 - 1800 + i * 220,
            "volumeUSD": 150.0 + (i % 2) * 1.5,
            "side": "buy",
            "owner": f"Sybil_{i}",
        }
        for i in range(8)
    ]
    swaps_by_mint["SybilMint"] = sybil_items
    r_sybil = await watcher.verify_coiled_absorption_tape(_base_snap("SybilMint"), t0)
    assert r_sybil.passed is False
    assert r_sybil.reason == "sybil_splitter_clips"

    # D) Genuine organic multi-wallet accumulation across 28 minutes with varied clip sizes -> PASSES!
    organic_clips = [65.0, 140.0, 290.0, 95.0, 410.0, 180.0, 520.0, 115.0, 245.0]
    org_items = [
        {
            "txHash": f"org_{i}",
            "blockUnixTime": t0 - 1680 + i * 200,
            "volumeUSD": usd_amt,
            "side": "buy",
            "owner": f"OrganicBuyer_{i}",
        }
        for i, usd_amt in enumerate(organic_clips)
    ]
    swaps_by_mint["OrganicCoiledMint"] = org_items
    r_org = await watcher.verify_coiled_absorption_tape(_base_snap("OrganicCoiledMint"), t0)
    assert r_org.passed is True
    assert r_org.accum_wallets == 9
    assert r_org.retention_ratio > 0.95

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_end_to_end_coiled_breakout_165k_graduated_dispatch_and_uncoiled_rejection(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(
        db_path=tmp_path / "e2e_coiled.sqlite",
        coiled_max_mcap_graduated_usd=250_000.0,
        coiled_armed_max_mcap_graduated_usd=300_000.0,
    )
    store = StateStore(cfg.db_path)
    await store.open()

    t0 = 1_795_050_000.0
    live_jup_payloads: dict[str, dict[str, object]] = {}
    txs_calls: list[str] = []

    organic_clips = [90.0, 220.0, 480.0, 150.0, 640.0, 310.0, 820.0, 195.0, 410.0, 530.0]
    coiled_swaps = [
        {
            "txHash": f"c_tx_{i}",
            "blockUnixTime": t0 - 1800 + i * 195,
            "volumeUSD": amt,
            "side": "buy",
            "owner": f"AccumHolder_{i}",
            "base": {"address": "Grad165kRunnerMint", "price": 0.000150 + i * 0.0000015},
        }
        for i, amt in enumerate(organic_clips)
    ]

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/tokens/v2/search":
            q = request.url.params.get("query", "")
            rows = [live_jup_payloads[m] for m in q.split(",") if m in live_jup_payloads]
            return httpx.Response(200, json=rows)
        if request.url.path.startswith("/tokens/v1/solana/"):
            mint = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json=[
                    {
                        "dexId": "pumpswap",
                        "baseToken": {"address": mint},
                        "liquidity": {"usd": 31000.0},
                        "volume": {"m5": 4200.0},
                    }
                ],
            )
        if request.url.path == "/defi/txs/token":
            addr = request.url.params.get("address", "")
            txs_calls.append(addr)
            return httpx.Response(200, json={"data": {"items": coiled_swaps}})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr("jup_test"), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    fired_alerts: list[tuple[WatchedCandidate, TokenSnapshot, RevivalScoreBreakdown]] = []

    async def capture_alert(
        wc: WatchedCandidate, snap: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        fired_alerts.append((wc, snap, bd))
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=capture_alert, dex_http_client=http_client
    )

    # Step 1: Quiet $142k graduated floor accumulation -> enrolls at ZERO Birdeye txs CUs!
    quiet_coiling = TokenSnapshot(
        mint="Grad165kRunnerMint",
        symbol="KINTSU",
        name="Kintsugi Gold",
        mcap=142_000.0,
        liquidity=29_500.0,
        usd_price=0.000142,
        created_at_ts=t0 - 18 * 3600.0,
        launchpad="pump.fun",
        graduated_pool="PumpSwapGoldPool",
        holder_count=310,
        vol_5m=600.0,
        buy_vol_5m=480.0,
        sell_vol_5m=120.0,
        vol_1h=11_200.0,
        buy_vol_1h=8_400.0,
        sell_vol_1h=2_800.0,
        num_organic_buyers_5m=3,
        num_net_buyers_5m=3,
        num_organic_buyers_1h=15,
        num_net_buyers_1h=14,
        price_change_5m=2.1,
        price_change_1h=9.5,
        price_change_24h=-32.0,
        top_holders_pct=21.5,
    )
    verdict = evaluate_prefilter(quiet_coiling, cfg, store, now_ts=t0)
    assert verdict.passed is True
    assert verdict.is_coiled_candidate is True

    enrolled = await watcher.enroll_candidate(
        snap=quiet_coiling,
        age_minutes=verdict.age_minutes,
        source_tag="birdeye_screener:volume_1h_usd",
        is_coiled_candidate=True,
        now_ts=t0,
    )
    assert enrolled is True
    assert len(txs_calls) == 0, "Lazy coiled enrollment must consume 0 Birdeye txs CUs!"
    assert len(fired_alerts) == 0

    # Also test an uncoiled +85% prior-hour chaser -> suppressed as `uncoiled_prior_pump`!
    uncoiled_chaser = TokenSnapshot(
        mint="UncoiledChaserMint",
        symbol="CHASE",
        name="Already Pumped",
        mcap=95_000.0,
        liquidity=20_000.0,
        usd_price=0.000095,
        created_at_ts=t0 - 10 * 3600.0,
        graduated_pool="PumpSwapChase",
        holder_count=200,
        vol_5m=3_600.0,
        buy_vol_5m=3_000.0,
        sell_vol_5m=600.0,
        vol_1h=16_000.0,
        buy_vol_1h=12_500.0,
        sell_vol_1h=3_500.0,
        num_buys_5m=16,
        num_sells_5m=4,
        num_traders_5m=14,
        num_organic_buyers_5m=10,
        num_net_buyers_5m=9,
        num_organic_buyers_1h=20,
        num_net_buyers_1h=18,
        price_change_5m=14.0,
        price_change_1h=115.0,  # Pre-pop 55m was +88.6% (> +45% box cap)!
        top_holders_pct=24.0,
    )
    await watcher.enroll_candidate(
        snap=uncoiled_chaser,
        age_minutes=600.0,
        source_tag="jup_toporganicscore_1h",
        is_coiled_candidate=True,
        now_ts=t0 + 5.0,
    )
    assert len(fired_alerts) == 0

    # Step 2: KINTSU breaks out of the $142k box -> $165k (+16.2% 5m, 2.7x vol acceleration, +8 holders)!
    live_jup_payloads["Grad165kRunnerMint"] = {
        "id": "Grad165kRunnerMint",
        "symbol": "KINTSU",
        "name": "Kintsugi Gold",
        "mcap": 165_000.0,
        "liquidity": 32_400.0,
        "usdPrice": 0.000165,
        "graduatedPool": "PumpSwapGoldPool",
        "launchpad": "pump.fun",
        "holderCount": 318,
        "firstPool": {"createdAt": quiet_coiling.created_at_ts},
        "stats5m": {
            "buyVolume": 4_200.0,
            "sellVolume": 650.0,
            "buyOrganicVolume": 3_800.0,
            "numBuys": 18,
            "numSells": 4,
            "numTraders": 14,
            "numOrganicBuyers": 12,
            "numNetBuyers": 12,
            "priceChange": 16.2,
        },
        "stats1h": {
            "buyVolume": 14_800.0,
            "sellVolume": 3_600.0,
            "buyOrganicVolume": 12_900.0,
            "numBuys": 72,
            "numSells": 20,
            "numTraders": 36,
            "numOrganicBuyers": 19,
            "numNetBuyers": 17,
            "priceChange": 27.2,
        },
        "stats24h": {"buyVolume": 45_000.0, "sellVolume": 48_000.0, "priceChange": -20.0},
        "audit": {
            "mintAuthorityDisabled": True,
            "freezeAuthorityDisabled": True,
            "topHoldersPercentage": 21.5,
            "devBalancePercentage": 0.0,
        },
    }

    # Poll at t0 + 15s -> verifies absorption tape (10 CU) & arms 45s hold confirmation!
    await watcher.poll_once(now_ts=t0 + 15.0)
    assert len(fired_alerts) == 0
    wc_armed = watcher._ring["Grad165kRunnerMint"]
    assert wc_armed.armed_lane == "coiled_breakout"
    assert wc_armed.accum_verified is True

    # Poll at t0 + 62s (>= 45s hold elapsed, price holds $168k) -> FIRES `🏺 [COILED BREAKOUT]`!
    live_jup_payloads["Grad165kRunnerMint"]["mcap"] = 168_000.0  # type: ignore[index]
    live_jup_payloads["Grad165kRunnerMint"]["usdPrice"] = 0.000168  # type: ignore[index]
    fired_cnt = await watcher.poll_once(now_ts=t0 + 62.0)
    assert fired_cnt == 1
    assert len(fired_alerts) == 1

    wc_called, snap_called, bd_called = fired_alerts[0]
    assert bd_called.label == "COILED BREAKOUT"
    assert 64.0 <= bd_called.total_score <= 80.9

    ven_html = build_alert_html(wc_called, snap_called, bd_called)
    efcc_html = build_summary_brief_html(wc_called, snap_called, bd_called)
    assert "🏺 KINTSUGI · [COILED BREAKOUT] $KINTSU" in ven_html
    assert "Graduated Floor" in ven_html
    assert "1h Absorption:" in ven_html
    assert "(+8)" in ven_html  # 310 -> 318 holder growth delta!
    assert "🏺 KINTSUGI · [COILED BREAKOUT] $KINTSU" in efcc_html

    # Verify SQLite telemetry records setup_type='coiled_breakout' and score_version='v5.7'
    assert store._db is not None
    rows: list[tuple[str, str, int, str]] = []
    async with store._db.execute(
        "SELECT mint, setup_type, dispatched, suppressed_reason FROM alert_call_log ORDER BY id ASC"
    ) as cur:
        async for r in cur:
            rows.append((str(r[0]), str(r[1]), int(r[2]), str(r[3])))

    assert ("UncoiledChaserMint", "coiled_breakout", 0, "uncoiled_prior_pump") in rows
    assert ("Grad165kRunnerMint", "coiled_breakout", 1, "") in rows

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_birdeye_6_slot_rotation_adds_banded_1h_coiled_sweep_at_zero_extra_cadence(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "rot6.sqlite", revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    captured: list[dict[str, str]] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/v3/token/list":
            captured.append(dict(request.url.params))
            return httpx.Response(200, json={"data": {"items": []}})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    async def noop_alert(
        _wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=noop_alert)
    disc = DiscoveryEngine(cfg, store, jup, be, cat, watcher, http_client=http_client)

    for _ in range(12):
        await disc.run_birdeye_sweep_once()

    assert len(captured) == 12
    # Slot 5 (index 5) sweeps $20k-$250k by volume_1h_usd; Slot 11 sweeps $1.8k-$50k by volume_1h_usd!
    assert captured[5]["sort_by"] == "volume_1h_usd"
    assert captured[5]["min_market_cap"] == "20000"
    assert captured[5]["max_market_cap"] == "250000"
    assert captured[11]["sort_by"] == "volume_1h_usd"
    assert captured[11]["min_market_cap"] == "1800"
    assert captured[11]["max_market_cap"] == "50000"

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_spaced_dca_clips_rescued_from_silence_gap_rejection_and_persisted(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "rescue.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    t0 = 1_795_080_000.0
    # Swaps spaced 8 minutes (480s > 180s cluster_max_gap_seconds) apart:
    # `analyze_silence_gap` fails with `silence_gap_too_short (8.0m < 35m)`,
    # which previously banned the token for 20m in `rejected_mints`!
    spaced_swaps = [
        {
            "txHash": f"dca_{i}",
            "blockUnixTime": t0 - i * 480.0,
            "volumeUSD": 260.0 + i * 35.0,
            "side": "buy",
            "owner": f"DcaWallet_{i}",
        }
        for i in range(6)
    ]

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/txs/token":
            return httpx.Response(200, json={"data": {"items": spaced_swaps}})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    async def noop_alert(
        _wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=noop_alert)

    dca_snap = TokenSnapshot(
        mint="SpacedDcaMint777",
        symbol="DCA",
        name="Patient Accumulator",
        mcap=12_800.0,
        liquidity=5_900.0,
        usd_price=0.0000128,
        created_at_ts=t0 - 5 * 3600.0,
        launchpad="pump.fun",
        graduated_pool="PumpSwapDca",
        holder_count=145,
        vol_5m=340.0,
        buy_vol_5m=300.0,
        sell_vol_5m=40.0,
        vol_1h=2_150.0,
        buy_vol_1h=1_820.0,
        sell_vol_1h=330.0,
        num_organic_buyers_1h=8,
        num_net_buyers_1h=7,
        price_change_5m=6.5,
        price_change_1h=15.0,
        top_holders_pct=24.0,
    )

    # Even if enrolled with is_coiled_candidate=False, `enroll_candidate` rescues it!
    ok = await watcher.enroll_candidate(
        snap=dca_snap,
        age_minutes=300.0,
        source_tag="jup_toporganicscore_5m",
        is_coiled_candidate=False,
        now_ts=t0,
    )
    assert ok is True
    assert store.is_rejected("SpacedDcaMint777", now_ts=t0) is False
    wc = watcher._ring["SpacedDcaMint777"]
    assert wc.coiled_candidate is True
    assert wc.initial_holders == 145

    # Verify SQLite persistence round-trip across restart
    await watcher.flush_to_store()
    await store.close()

    store2 = StateStore(db_file)
    await store2.open()
    restored = await store2.load_watched_candidates(now_ts=t0 + 10.0)
    assert len(restored) == 1
    assert restored[0].mint == "SpacedDcaMint777"
    assert restored[0].coiled_candidate is True
    assert restored[0].initial_holders == 145

    await http_client.aclose()
    await store2.close()


@pytest.mark.asyncio
async def test_v58_empirical_audit_calibrations_filter_fades_and_recover_cyber(
    tmp_path: Path,
) -> None:
    """
    Empirical v5.7 -> v5.8 regression suite reproducing exact overnight setups:
      - SATURNINO ($7.5k ungraduated curve, +77.9% 5m / +138.5% 1h -> 1.00x fade): blocked (`uncoiled_curve_extension`)
      - XBT ($26.4k graduated, $757 buy5m -> 1.00x fade): blocked (`insufficient_buy_vol`)
      - SIRIUS ($57.8k graduated, 6 buyers_5m -> 1.01x fade): blocked (`insufficient_buyers`)
      - CYBER ($55.8k graduated, 38-swap breakout saturating <12m span with 21 prior-55m buyers -> 2.60x): RECOVERED!
      - POKEHOOD ($63.6k graduated, 38-swap single 5m spike with <8 prior-55m buyers -> 1.07x): STILL BLOCKED!
    """
    cfg = ScannerConfig(
        db_path=tmp_path / "v58_audit.sqlite",
        coiled_min_buy_vol_5m_usd=750.0,
        coiled_mid_min_buy_vol_5m_usd=1_100.0,
    )
    store = StateStore(cfg.db_path)
    await store.open()

    t0 = 1_795_100_000.0
    # 38 swaps packed inside 6 minutes (< 720s span, >= 35 page_saturated threshold)
    saturated_38_swaps = [
        {
            "txHash": f"sat_{i}",
            "blockUnixTime": t0 - 340 + i * 9,
            "volumeUSD": 85.0 + (i % 7) * 45.0,
            "side": "buy",
            "owner": f"BuyerWallet_{i % 14}",
        }
        for i in range(38)
    ]

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/txs/token":
            return httpx.Response(200, json={"data": {"items": saturated_38_swaps}})
        if request.url.path.startswith("/tokens/v1/solana/"):
            mint = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json=[
                    {
                        "dexId": "pumpswap",
                        "baseToken": {"address": mint},
                        "liquidity": {"usd": 9000.0},
                        "volume": {"m5": 3800.0},
                    }
                ],
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    async def noop_alert(
        _wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=noop_alert, dex_http_client=http_client
    )

    # 1) SATURNINO (ungraduated curve, +77.9% 5m / +138.5% 1h) -> uncoiled_curve_extension
    saturnino = TokenSnapshot(
        mint="SaturninoCurveFade",
        symbol="SATURNINO",
        name="Saturnino",
        mcap=7527.0,
        liquidity=4154.0,
        usd_price=0.0000075,
        created_at_ts=t0 - 27373 * 60.0,
        launchpad="pump.fun",
        graduated_pool=None,
        holder_count=43,
        vol_5m=1473.0,
        buy_vol_5m=1242.0,
        sell_vol_5m=231.0,
        vol_1h=2990.0,
        buy_vol_1h=2385.0,
        sell_vol_1h=605.0,
        num_organic_buyers_5m=17,
        num_organic_buyers_1h=23,
        price_change_5m=77.9,
        price_change_1h=138.5,
        top_holders_pct=29.6,
    )
    await watcher.enroll_candidate(
        saturnino, age_minutes=27373.0, is_coiled_candidate=True, now_ts=t0
    )

    # 2) XBT ($26.4k graduated, $757 buy5m < $1,100) -> insufficient_buy_vol
    xbt = TokenSnapshot(
        mint="XbtThinMidcapFade",
        symbol="XBT",
        name="XBT",
        mcap=26448.0,
        liquidity=5628.0,
        usd_price=0.0000264,
        created_at_ts=t0 - 41180 * 60.0,
        graduated_pool="PumpSwapXbt",
        holder_count=296,
        vol_5m=944.0,
        buy_vol_5m=757.0,
        sell_vol_5m=187.0,
        vol_1h=5680.0,
        buy_vol_1h=3652.0,
        sell_vol_1h=2028.0,
        num_organic_buyers_5m=9,
        num_organic_buyers_1h=16,
        price_change_5m=24.1,
        price_change_1h=59.3,
        top_holders_pct=27.7,
    )
    await watcher.enroll_candidate(
        xbt, age_minutes=41180.0, is_coiled_candidate=True, now_ts=t0 + 1.0
    )

    # 3) SIRIUS ($57.8k graduated, 6 buyers_5m < 10) -> insufficient_buyers
    sirius = TokenSnapshot(
        mint="SiriusLowBuyersFade",
        symbol="SIRIUS",
        name="Sirius",
        mcap=57809.0,
        liquidity=8891.0,
        usd_price=0.0000578,
        created_at_ts=t0 - 4993 * 60.0,
        graduated_pool="PumpSwapSirius",
        holder_count=259,
        vol_5m=1668.0,
        buy_vol_5m=1668.0,
        sell_vol_5m=0.0,
        vol_1h=3860.0,
        buy_vol_1h=3545.0,
        sell_vol_1h=315.0,
        num_organic_buyers_5m=6,
        num_organic_buyers_1h=19,
        price_change_5m=37.7,
        price_change_1h=82.0,
        top_holders_pct=29.1,
    )
    await watcher.enroll_candidate(
        sirius, age_minutes=4993.0, is_coiled_candidate=True, now_ts=t0 + 2.0
    )

    # 4) CYBER ($55.8k, 38-swap breakout, 36 1h buyers vs 15 5m buyers = 21 prior-55m buyers,
    #    even though prior_55m_net is only +$103 < $300) -> PASSES tape & ARMS!
    cyber = TokenSnapshot(
        mint="CyberRecoveredRunner",
        symbol="CYBER",
        name="Cyber",
        mcap=55806.0,
        liquidity=7660.0,
        usd_price=0.0000558,
        created_at_ts=t0 - 12 * 3600.0,
        graduated_pool="PumpSwapCyber",
        holder_count=225,
        vol_5m=5086.0,
        buy_vol_5m=3819.0,
        sell_vol_5m=1267.0,
        vol_1h=10250.0,
        buy_vol_1h=6452.0,
        sell_vol_1h=3798.0,  # net_1h=$2,654 vs net_5m=$2,552 -> prior_55m_net=$102!
        num_organic_buyers_5m=15,
        num_organic_buyers_1h=36,
        price_change_5m=61.9,
        price_change_1h=104.6,
        top_holders_pct=30.9,
    )
    tape_cyber = await watcher.verify_coiled_absorption_tape(cyber, t0 + 3.0)
    assert tape_cyber.passed is True

    # 5) POKEHOOD ($63.6k, 38-swap single 5m spike with only 2 prior-55m buyers & prior_55m_net=$50) -> BLOCKED!
    pokehood = TokenSnapshot(
        mint="PokehoodSingleSpikeDud",
        symbol="POKEHOOD",
        name="Pokehood",
        mcap=63608.0,
        liquidity=9200.0,
        usd_price=0.0000636,
        created_at_ts=t0 - 12 * 3600.0,
        graduated_pool="PumpSwapPoke",
        holder_count=425,
        vol_5m=4017.0,
        buy_vol_5m=3032.0,
        sell_vol_5m=985.0,
        vol_1h=5750.0,
        buy_vol_1h=4765.0,
        sell_vol_1h=2668.0,  # prior_55m_net = $50 < $300, and 22 - 20 = 2 prior buyers < 8!
        num_organic_buyers_5m=20,
        num_organic_buyers_1h=22,
        price_change_5m=47.6,
        price_change_1h=48.7,
        top_holders_pct=28.9,
    )
    tape_poke = await watcher.verify_coiled_absorption_tape(pokehood, t0 + 4.0)
    assert tape_poke.passed is False
    assert tape_poke.reason == "single_spike_not_coiled"

    assert store._db is not None
    supps: dict[str, tuple[str, str]] = {}
    async with store._db.execute(
        "SELECT symbol, score_version, suppressed_reason FROM alert_call_log WHERE dispatched=0"
    ) as cur:
        async for sym, ver, rsn in cur:
            supps[str(sym)] = (str(ver), str(rsn))

    assert supps["SATURNINO"] == ("v7.2", "uncoiled_curve_extension")
    assert supps["XBT"] == ("v7.2", "insufficient_buy_vol")
    assert supps["SIRIUS"] == ("v7.2", "insufficient_buyers")

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_v61_coiled_32k_11buyers_90skew_and_sub600_txs_cu_deferral(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(
        db_path=tmp_path / "v61_cal.sqlite",
        revival_mode=True,
        coiled_max_mcap_graduated_usd=32_000.0,
        coiled_armed_max_mcap_graduated_usd=45_000.0,
        coiled_max_mcap_curve_usd=32_000.0,
        coiled_armed_max_mcap_curve_usd=45_000.0,
        coiled_min_buy_vol_5m_usd=750.0,
        coiled_mid_min_buy_vol_5m_usd=1_100.0,
    )
    assert cfg.coiled_max_mcap_graduated_usd == 32_000.0
    assert cfg.coiled_max_mcap_curve_usd == 32_000.0
    assert cfg.coiled_min_buyers_5m == 11
    assert cfg.coiled_max_buy_skew_5m == 0.90

    store = StateStore(cfg.db_path)
    await store.open()

    t0 = 1_804_000_000.0
    txs_calls: list[str] = []
    organic_clips = [90.0, 220.0, 480.0, 150.0, 640.0, 310.0, 820.0, 195.0, 410.0, 530.0]
    coiled_swaps = [
        {
            "txHash": f"v61_tx_{i}",
            "blockUnixTime": t0 - 1800 + i * 195,
            "volumeUSD": amt,
            "side": "buy",
            "owner": f"AccumHolder_{i}",
            "pricePair": 0.000028,
        }
        for i, amt in enumerate(organic_clips)
    ]

    revival_swaps = [
        {
            "txHash": f"rev_w_{i}",
            "blockUnixTime": t0 - 20.0 + i * 2.0,
            "volumeUSD": 145.0,
            "side": "buy",
            "owner": f"RevivalBuyer_{i}",
            "pricePair": 0.0000056,
        }
        for i in range(7)
    ]

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/txs/token":
            addr = request.url.params.get("address", "")
            txs_calls.append(addr)
            if addr in ("BackRevival30xWinner", "CiaUnverifiedSkewFade"):
                return httpx.Response(200, json={"data": {"items": revival_swaps}})
            return httpx.Response(200, json={"data": {"items": coiled_swaps}})
        if request.url.path.startswith("/tokens/v1/solana/"):
            mint = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json=[
                    {
                        "dexId": "pumpswap",
                        "baseToken": {"address": mint},
                        "liquidity": {"usd": 9500.0},
                        "volume": {"m5": 2400.0},
                    }
                ],
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    fired: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        fired.append(wc.symbol)
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=on_alert, dex_http_client=http_client
    )

    # 1) Sub-$600 ($420) non-zero-prior Revival poke -> consumes ZERO Birdeye txs CUs!
    sub600_poke = TokenSnapshot(
        mint="Sub600NoCuMint",
        symbol="NOCU",
        name="Sub 600 Poke",
        mcap=6400.0,
        liquidity=4500.0,
        usd_price=0.0000064,
        created_at_ts=t0 - 10 * 3600.0,
        launchpad="pump.fun",
        holder_count=85,
        vol_5m=480.0,
        buy_vol_5m=420.0,
        sell_vol_5m=60.0,
        vol_1h=620.0,  # prior_55m = $140 (> $5), still < $600 Sniper tape gate!
        vol_24h=620.0,
        num_organic_buyers_5m=6,
        price_change_5m=22.0,
        price_change_1h=25.0,
    )
    await watcher.enroll_candidate(sub600_poke, age_minutes=600.0, now_ts=t0)
    assert txs_calls == [], "Sub-$600 poke must NOT burn Birdeye txs CUs!"

    # 2) JASON / BUTTHOLE (>90% 1-sided thin skew: 99.7%) -> blocked (`one_sided_thin_skew`)
    jason = TokenSnapshot(
        mint="JasonOneSidedFade",
        symbol="JASON",
        name="Jason",
        mcap=19839.0,
        liquidity=6500.0,
        usd_price=0.0000198,
        created_at_ts=t0 - 12 * 3600.0,
        graduated_pool="PumpSwapJason",
        holder_count=150,
        vol_5m=929.0,
        buy_vol_5m=926.0,
        sell_vol_5m=3.0,
        vol_1h=3400.0,
        buy_vol_1h=2600.0,
        sell_vol_1h=800.0,
        num_organic_buyers_5m=13,
        num_organic_buyers_1h=18,
        price_change_5m=34.9,
        price_change_1h=53.9,
        top_holders_pct=24.0,
    )
    await watcher.enroll_candidate(jason, age_minutes=720.0, is_coiled_candidate=True, now_ts=t0 + 1.0)

    # 3) DOLORES (10 buyers < 11) -> blocked (`insufficient_buyers`)
    dolores = TokenSnapshot(
        mint="Dolores10BuyersFade",
        symbol="DOLORES",
        name="Dolores",
        mcap=20335.0,
        liquidity=6800.0,
        usd_price=0.0000203,
        created_at_ts=t0 - 12 * 3600.0,
        graduated_pool="PumpSwapDolores",
        holder_count=160,
        vol_5m=1603.0,
        buy_vol_5m=1361.0,
        sell_vol_5m=242.0,
        vol_1h=4100.0,
        buy_vol_1h=3100.0,
        sell_vol_1h=1000.0,
        num_organic_buyers_5m=10,
        num_organic_buyers_1h=18,
        price_change_5m=38.7,
        price_change_1h=50.3,
        top_holders_pct=24.0,
    )
    await watcher.enroll_candidate(dolores, age_minutes=720.0, is_coiled_candidate=True, now_ts=t0 + 2.0)

    # 4) Calypso ($43,880 > $32,000, 12 buyers, 81.5% skew) -> blocked (`mcap_above_sniper_cap`)
    calypso = TokenSnapshot(
        mint="CalypsoHighMcapFade",
        symbol="Calypso",
        name="Calypso",
        mcap=43880.0,
        liquidity=10500.0,
        usd_price=0.00004388,
        created_at_ts=t0 - 12 * 3600.0,
        graduated_pool="PumpSwapCalypso",
        holder_count=240,
        vol_5m=2596.0,
        buy_vol_5m=2116.0,
        sell_vol_5m=480.0,
        vol_1h=6800.0,
        buy_vol_1h=5200.0,
        sell_vol_1h=1600.0,
        num_organic_buyers_5m=12,
        num_organic_buyers_1h=22,
        price_change_5m=49.2,
        price_change_1h=79.2,
        top_holders_pct=24.0,
    )
    await watcher.enroll_candidate(calypso, age_minutes=720.0, is_coiled_candidate=True, now_ts=t0 + 3.0)

    # 5) twert ($28,899 <= $32,000, 12 buyers >= 11, 75.8% skew <= 90% -> 2.67x winner!) -> ARMS & FIRES!
    twert = TokenSnapshot(
        mint="TwertCoiledWinner",
        symbol="twert",
        name="Twert",
        mcap=28899.0,
        liquidity=9200.0,
        usd_price=0.0000289,
        created_at_ts=t0 - 14 * 3600.0,
        graduated_pool="PumpSwapTwert",
        holder_count=210,
        vol_5m=1844.0,
        buy_vol_5m=1398.0,
        sell_vol_5m=446.0,
        vol_1h=5400.0,
        buy_vol_1h=4100.0,
        sell_vol_1h=1300.0,
        num_organic_buyers_5m=12,
        num_organic_buyers_1h=20,
        price_change_5m=34.9,
        price_change_1h=62.0,
        top_holders_pct=23.5,
    )
    await watcher.enroll_candidate(twert, age_minutes=840.0, is_coiled_candidate=True, now_ts=t0 + 4.0)
    assert watcher._ring["TwertCoiledWinner"].armed_lane == "coiled_breakout"

    async def fake_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"TwertCoiledWinner": twert}

    jup.get_by_mints = fake_mints  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 52.0)
    assert fired == ["twert"]

    assert store._db is not None
    supps: dict[str, tuple[str, str]] = {}
    async with store._db.execute(
        "SELECT symbol, score_version, suppressed_reason FROM alert_call_log WHERE dispatched=0"
    ) as cur:
        async for sym, ver, rsn in cur:
            supps[str(sym)] = (str(ver), str(rsn))

    assert supps["JASON"] == ("v7.2", "one_sided_thin_skew")
    assert supps["DOLORES"] == ("v7.2", "insufficient_buyers")
    assert supps["Calypso"] == ("v7.2", "mcap_above_sniper_cap")

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_v68_post_restoration_audit_calibrations_and_txs_cu_boost(
    tmp_path: Path,
) -> None:
    """
    Verifies all 4 v6.8 post-restoration calibrations & Birdeye `txs` CU optimizations:
      1) Revival entry MCap capped at <= $14,500 ($22,000 post-arm) & 0 txs CUs spent above cap (`BIKINSEM` $19.2k).
      2) Community holder floor >= 45 across Revival (`Optimus` 44) & Coiled (`pemp` 16) at 0 txs CUs.
      3) Coiled `5m` buy volume >= $1,400 (`RIEMANN` $1,205 blocked at 0 txs CUs) & strict <= $30,000 dispatch cap (`tap` $32.3k disarmed).
      4) Birdeye `txs` daily CU raised to 42,000/day (82,500 total), plus unverified `tape_unique_buyers == 0`
         cannot unlock <74% stampede skew exemptions (`CIA` 72.6% blocked), while `BACK` ($5.6k, 56 holders, 30.19x)
         and `ZOL` ($24.4k, $1,876 buy5m, 423 holders, 14.77x) both arm & dispatch cleanly under `v6.8`.
    """
    from dataclasses import replace

    cfg = ScannerConfig(db_path=tmp_path / "v68_audit.sqlite", revival_mode=True)
    assert cfg.sniper_max_mcap_organic_usd == 14_500.0
    assert cfg.sniper_max_mcap_catalyst_usd == 14_500.0
    assert cfg.sniper_armed_max_mcap_usd == 14_500.0
    assert cfg.sniper_min_holders_organic == 45
    assert cfg.sniper_min_holders_catalyst == 45
    assert cfg.coiled_max_mcap_graduated_usd == 30_000.0
    assert cfg.coiled_armed_max_mcap_graduated_usd == 30_000.0
    assert cfg.coiled_max_mcap_curve_usd == 30_000.0
    assert cfg.coiled_armed_max_mcap_curve_usd == 30_000.0
    assert cfg.coiled_min_buy_vol_5m_usd == 1_400.0
    assert cfg.coiled_mid_min_buy_vol_5m_usd == 1_400.0
    assert cfg.coiled_min_holders == 45
    assert cfg.birdeye_daily_cu_budget == 82_500
    assert cfg.birdeye_screener_daily_cu == 37_500
    assert cfg.birdeye_turbo_daily_cu == 7_000
    assert cfg.birdeye_txs_daily_cu == 38_000

    store = StateStore(cfg.db_path)
    await store.open()

    gov = BirdeyeCuGovernor(store)
    snap_cu = await gov.snapshot(now_ts=1_805_000_000.0)
    assert snap_cu["cap"] == 82_500
    assert await gov.has_budget("txs", 38_000, now_ts=1_805_000_000.0) is True
    assert await gov.has_budget("txs", 38_010, now_ts=1_805_000_000.0) is False

    t0 = 1_805_000_000.0
    txs_calls: list[str] = []
    organic_clips = [95.0, 230.0, 490.0, 155.0, 620.0, 320.0, 810.0, 205.0, 420.0, 540.0]
    coiled_swaps = [
        {
            "txHash": f"v68_tx_{i}",
            "blockUnixTime": t0 - 1800 + i * 195,
            "volumeUSD": amt,
            "side": "buy",
            "owner": f"ZolHolder_{i}",
            "pricePair": 0.0000244,
        }
        for i, amt in enumerate(organic_clips)
    ] + [
        {
            "txHash": "v68_sell_0",
            "blockUnixTime": t0 - 600,
            "volumeUSD": 520.0,
            "side": "sell",
            "owner": "EarlySeller_0",
            "pricePair": 0.0000235,
        }
    ]

    revival_swaps = [
        {
            "txHash": f"rev_w_{i}",
            "blockUnixTime": t0 - 20.0 + i * 2.0,
            "volumeUSD": 145.0,
            "side": "buy",
            "owner": f"RevivalBuyer_{i}",
            "pricePair": 0.0000056,
        }
        for i in range(7)
    ]

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/txs/token":
            addr = request.url.params.get("address", "")
            txs_calls.append(addr)
            if addr in ("BackRevival30xWinner", "CiaUnverifiedSkewFade"):
                return httpx.Response(200, json={"data": {"items": revival_swaps}})
            return httpx.Response(200, json={"data": {"items": coiled_swaps}})
        if request.url.path.startswith("/tokens/v1/solana/"):
            mint = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json=[
                    {
                        "dexId": "pumpswap",
                        "baseToken": {"address": mint},
                        "liquidity": {"usd": 9200.0},
                        "volume": {"m5": 2800.0},
                    }
                ],
            )
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    fired: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        fired.append(wc.symbol)
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=on_alert, dex_http_client=http_client
    )

    # 1) BIKINSEM ($19,179 > $14,500 Revival cap, prior vol > $5) -> 0 Birdeye txs CUs spent!
    bikinsem = TokenSnapshot(
        mint="BikinsemOverCapFade",
        symbol="BIKINSEM",
        name="Bikinsem",
        mcap=19_179.0,
        liquidity=8_200.0,
        usd_price=0.000019179,
        created_at_ts=t0 - 10 * 3600.0,
        launchpad="pump.fun",
        holder_count=140,
        vol_5m=1_650.0,
        buy_vol_5m=1_380.0,
        sell_vol_5m=270.0,
        vol_1h=1_900.0,
        vol_24h=1_900.0,
        num_organic_buyers_5m=9,
        price_change_5m=38.0,
        price_change_1h=44.0,
        top_holders_pct=24.0,
    )
    await watcher.enroll_candidate(bikinsem, age_minutes=600.0, now_ts=t0)
    assert txs_calls == [], "> $14.5k Revival candidate must NOT burn Birdeye txs CUs!"

    # 2) Optimus (44 holders < 45 Revival floor) -> blocked as `low_holder_breadth` at 0 Birdeye txs CUs!
    optimus = TokenSnapshot(
        mint="Optimus44HoldersFade",
        symbol="Optimus",
        name="Optimus",
        mcap=8_400.0,
        liquidity=5_100.0,
        usd_price=0.0000084,
        created_at_ts=t0 - 12 * 3600.0,
        launchpad="pump.fun",
        holder_count=44,
        vol_5m=1_320.0,
        buy_vol_5m=1_100.0,
        sell_vol_5m=220.0,
        vol_1h=1_320.0,
        vol_24h=1_320.0,
        num_organic_buyers_5m=8,
        price_change_5m=36.0,
        price_change_1h=36.0,
        top_holders_pct=23.0,
    )
    await watcher.enroll_candidate(optimus, age_minutes=720.0, now_ts=t0 + 1.0)
    assert txs_calls == [], "<45-holder Revival candidate must NOT burn Birdeye txs CUs!"

    # 3) pemp (16 holders < 45 Coiled floor) & RIEMANN ($1,205 < $1,400 Coiled buy_vol_5m) -> 0 txs CUs!
    pemp = TokenSnapshot(
        mint="Pemp16HoldersCoiledFade",
        symbol="pemp",
        name="Pemp",
        mcap=18_500.0,
        liquidity=6_800.0,
        usd_price=0.0000185,
        created_at_ts=t0 - 12 * 3600.0,
        graduated_pool="PumpSwapPemp",
        holder_count=16,
        vol_5m=1_900.0,
        buy_vol_5m=1_580.0,
        sell_vol_5m=320.0,
        vol_1h=4_800.0,
        buy_vol_1h=3_800.0,
        sell_vol_1h=1_000.0,
        num_organic_buyers_5m=14,
        num_organic_buyers_1h=22,
        price_change_5m=32.0,
        price_change_1h=54.0,
        top_holders_pct=24.0,
    )
    await watcher.enroll_candidate(pemp, age_minutes=720.0, is_coiled_candidate=True, now_ts=t0 + 2.0)

    riemann = replace(
        pemp,
        mint="Riemann1205BuyFade",
        symbol="RIEMANN",
        holder_count=185,
        vol_5m=1_480.0,
        buy_vol_5m=1_205.0,
        sell_vol_5m=275.0,
    )
    await watcher.enroll_candidate(riemann, age_minutes=720.0, is_coiled_candidate=True, now_ts=t0 + 3.0)
    assert txs_calls == [], "Ineligible Coiled fades (<45 holders / <$1,400 buy5m) must NOT burn Birdeye txs CUs!"

    # 4) tap ($29,100 arm -> $32,258 > $30,000 mid-hold drift) -> disarms & suppresses (`mcap_above_sniper_cap`)!
    tap_arm = TokenSnapshot(
        mint="TapMidHoldDriftFade",
        symbol="tap",
        name="Tap",
        mcap=29_100.0,
        liquidity=9_400.0,
        usd_price=0.0000291,
        created_at_ts=t0 - 14 * 3600.0,
        graduated_pool="PumpSwapTap",
        holder_count=220,
        vol_5m=2_100.0,
        buy_vol_5m=1_680.0,
        sell_vol_5m=420.0,
        vol_1h=5_600.0,
        buy_vol_1h=4_300.0,
        sell_vol_1h=1_300.0,
        num_organic_buyers_5m=14,
        num_organic_buyers_1h=22,
        price_change_5m=34.0,
        price_change_1h=58.0,
        top_holders_pct=24.0,
    )
    await watcher.enroll_candidate(tap_arm, age_minutes=840.0, is_coiled_candidate=True, now_ts=t0 + 4.0)
    assert watcher._ring["TapMidHoldDriftFade"].armed_lane == "coiled_breakout"

    # 5) ZOL ($24,420, $1,876 buy5m, 423 holders -> 14.77x Coiled winner) & BACK ($5,640, 56 holders -> 30.19x Revival winner)
    zol = replace(
        tap_arm,
        mint="ZolCoiledWinner",
        symbol="ZOL",
        mcap=24_420.0,
        liquidity=5_531.0,
        usd_price=0.00002442,
        holder_count=423,
        vol_5m=2_416.5,
        buy_vol_5m=1_876.3,
        sell_vol_5m=540.2,
        vol_1h=4_647.7,
        buy_vol_1h=2_940.1,
        sell_vol_1h=1_707.6,
        num_organic_buyers_5m=14,
        num_organic_buyers_1h=24,
        price_change_5m=24.0,
        price_change_1h=42.0,
        top_holders_pct=21.0,
    )
    await watcher.enroll_candidate(zol, age_minutes=840.0, is_coiled_candidate=True, now_ts=t0 + 5.0)
    assert watcher._ring["ZolCoiledWinner"].armed_lane == "coiled_breakout"

    back = TokenSnapshot(
        mint="BackRevival30xWinner",
        symbol="BACK",
        name="Back",
        mcap=5_640.0,
        liquidity=4_200.0,
        usd_price=0.00000564,
        created_at_ts=t0 - 18 * 3600.0,
        launchpad="pump.fun",
        holder_count=56,
        vol_5m=1_136.0,
        buy_vol_5m=1_020.0,
        sell_vol_5m=116.0,
        vol_1h=1_136.0,
        vol_24h=1_136.0,
        num_organic_buyers_5m=7,
        price_change_5m=42.0,
        price_change_1h=42.0,
        top_holders_pct=22.0,
    )
    await watcher.enroll_candidate(back, age_minutes=1080.0, now_ts=t0 + 6.0)
    assert watcher._ring["BackRevival30xWinner"].armed_lane == "revival"

    # 6) CIA (unverified `num_traders_5m=22` fallback when txs exhausted, `tape_unique_buyers=0`, `buy_skew_5m=72.6% < 74%`) -> BLOCKED!
    cia_unverified = TokenSnapshot(
        mint="CiaUnverifiedSkewFade",
        symbol="CIA",
        name="Cyber Inu Attack",
        mcap=9_164.0,
        liquidity=4_518.0,
        usd_price=0.000009164,
        created_at_ts=t0 - 7 * 86400.0,
        launchpad="pump.fun",
        holder_count=80,
        vol_5m=1_660.0,
        buy_vol_5m=1_205.0,
        sell_vol_5m=455.0,  # 72.59% skew (< 74.0%)
        vol_1h=1_660.0,
        vol_24h=1_660.0,
        num_organic_buyers_5m=0,
        num_traders_5m=22,
        num_net_buyers_5m=22,
        num_buys_5m=28,
        num_sells_5m=8,
        price_change_5m=43.5,
        price_change_1h=28.6,
        top_holders_pct=26.2,
    )
    # Simulate txs sub-bucket temporarily unavailable for CIA's Case B poll:
    be_orig = be.can_fetch_txs

    async def no_txs() -> bool:
        return False

    be.can_fetch_txs = no_txs  # type: ignore[method-assign]
    await watcher.enroll_candidate(
        cia_unverified,
        age_minutes=10_341.0,
        source_tag="catalyst:cia",
        forced_keyword="cia",
        forced_burst_count=14,
        og_rank=2,
        now_ts=t0 + 7.0,
    )
    assert watcher._ring["CiaUnverifiedSkewFade"].armed_at_ts == 0.0
    be.can_fetch_txs = be_orig  # type: ignore[method-assign]

    tap_drifted = replace(tap_arm, mcap=32_258.0, usd_price=0.000032258)

    async def fake_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "TapMidHoldDriftFade": tap_drifted,
            "ZolCoiledWinner": zol,
            "BackRevival30xWinner": back,
        }

    jup.get_by_mints = fake_mints  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 54.0)
    assert set(fired) == {"ZOL", "BACK"}
    assert watcher._ring["TapMidHoldDriftFade"].armed_at_ts == 0.0

    assert store._db is not None
    supps: dict[str, tuple[str, str]] = {}
    disps: dict[str, str] = {}
    async with store._db.execute(
        "SELECT symbol, score_version, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        async for sym, ver, disp, rsn in cur:
            if int(disp) == 1:
                disps[str(sym)] = str(ver)
            else:
                supps[str(sym)] = (str(ver), str(rsn))

    assert disps == {"ZOL": "v7.2", "BACK": "v7.2"}
    assert supps["Optimus"] == ("v7.2", "low_holder_breadth")
    assert supps["pemp"] == ("v7.2", "low_holder_breadth")
    assert supps["RIEMANN"] == ("v7.2", "insufficient_buy_vol")
    assert supps["tap"] == ("v7.2", "mcap_above_sniper_cap")
    assert supps["CIA"] == ("v7.2", "heavy_sell_distribution")

    await http_client.aclose()
    await store.close()
