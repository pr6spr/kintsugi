from __future__ import annotations

from dataclasses import replace
from pathlib import Path
import httpx
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.discovery import DiscoveryEngine
from src.models import TokenSnapshot, WatchedCandidate
from src.prefilter import evaluate_prefilter
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.scoring.stealth_score import compute_stealth_accumulation_score
from src.state import StateStore
from src.telegram import build_alert_html, build_summary_brief_html
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_v60_default_config_suppresses_flatline_revival_and_dedicates_birdeye_4_slot_sweep(
    tmp_path: Path,
) -> None:
    default_cfg = ScannerConfig(db_path=tmp_path / "v60_all_modes.sqlite")
    assert default_cfg.revival_mode is True
    assert default_cfg.stealth_mode is False
    assert default_cfg.coiled_mode is True

    cfg = ScannerConfig(
        db_path=tmp_path / "v60_default.sqlite",
        revival_mode=False,
        stealth_mode=True,
    )
    assert cfg.revival_mode is False
    assert cfg.stealth_mode is True
    assert cfg.coiled_mode is True

    store = StateStore(cfg.db_path)
    await store.open()
    now = 1_796_000_000.0

    # Pure 0-prior-volume single-candle flatline wakeup ($6.5k MCap, vol_5m == vol_1h == vol_24h)
    # MUST be rejected by default when revival_mode=False!
    pure_flatline_spike = TokenSnapshot(
        mint="FlatlineSpikeMint",
        symbol="SPIKE",
        name="Single Candle Spike",
        mcap=6500.0,
        liquidity=4800.0,
        usd_price=0.0000065,
        created_at_ts=now - 8 * 3600.0,
        launchpad="pump.fun",
        vol_5m=950.0,
        buy_vol_5m=880.0,
        sell_vol_5m=70.0,
        vol_1h=950.0,
        buy_vol_1h=880.0,
        sell_vol_1h=70.0,
        vol_24h=950.0,
        num_organic_buyers_5m=6,
        num_organic_buyers_1h=6,
        price_change_5m=42.0,
        price_change_1h=42.0,
    )
    verdict = evaluate_prefilter(pure_flatline_spike, cfg, store, now_ts=now)
    assert verdict.passed is False
    assert verdict.reason == "insufficient_prior_absorption"

    # Proactive catalyst prefilter is also suppressed cleanly
    cat_verdict = evaluate_prefilter(
        pure_flatline_spike,
        cfg,
        store,
        now_ts=now,
        proactive_catalyst=True,
        has_catalyst=True,
    )
    assert cat_verdict.passed is False
    assert cat_verdict.reason == "revival_mode_disabled"

    captured_be: list[dict[str, str]] = []
    captured_jup_cats: list[tuple[str, str]] = []
    captured_gecko_durs: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/v3/token/list":
            captured_be.append(dict(request.url.params))
            return httpx.Response(200, json={"data": {"items": []}})
        if request.url.path.startswith("/tokens/v2/"):
            parts = [p for p in request.url.path.split("/") if p]
            if len(parts) >= 4:
                captured_jup_cats.append((parts[2], parts[3]))
            return httpx.Response(200, json=[])
        if request.url.path.endswith("/trending_pools"):
            captured_gecko_durs.append(str(request.url.params.get("duration", "")))
            return httpx.Response(200, json={"data": []})
        return httpx.Response(404)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(mock_handler))
    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr("jup_test"), gate, http_client=http_client)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http_client)
    rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http_client)
    cat = CatalystDetector(cfg, store)

    async def noop_alert(
        _wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=noop_alert)
    disc = DiscoveryEngine(cfg, store, jup, be, cat, watcher, http_client=http_client)

    # Proactive keyword burst immediately returns 0 without querying OgFinder
    assert await disc.handle_proactive_keyword_burst("slopkw", burst_count=6, now_ts=now) == 0

    for _ in range(4):
        await disc.run_birdeye_sweep_once()

    assert len(captured_be) == 4
    # Slot 0: $1.8k-$40k 1h accumulation
    assert captured_be[0]["sort_by"] == "volume_1h_usd"
    assert captured_be[0]["min_market_cap"] == "1800"
    assert captured_be[0]["max_market_cap"] == "40000"
    assert "max_recent_listing_time" in captured_be[0]
    # Slot 1: $30k-$250k graduated AMM 1h accumulation
    assert captured_be[1]["sort_by"] == "volume_1h_usd"
    assert captured_be[1]["min_market_cap"] == "30000"
    assert captured_be[1]["max_market_cap"] == "250000"
    assert captured_be[1]["min_liquidity"] == "4500"
    assert "max_recent_listing_time" in captured_be[1]
    # Slot 2: $1.8k-$120k 5m active breakouts
    assert captured_be[2]["sort_by"] == "volume_5m_usd"
    assert captured_be[2]["min_market_cap"] == "1800"
    assert captured_be[2]["max_market_cap"] == "120000"
    # Slot 3: Ancient null-listing-time OGs up to $250k
    assert captured_be[3]["sort_by"] == "volume_1h_usd"
    assert captured_be[3]["max_market_cap"] == "250000"
    assert "max_recent_listing_time" not in captured_be[3]

    # Aux zero-CU sweeps rotate 1h/5m Jupiter categories and 1h/5m Gecko pools
    for _ in range(4):
        await disc.run_aux_zero_cu_sweep_once()

    assert captured_jup_cats == [
        ("toporganicscore", "1h"),
        ("toporganicscore", "5m"),
        ("toptrending", "5m"),
        ("toptraded", "1h"),
    ]
    assert captured_gecko_durs == ["1h", "5m", "1h", "5m"]

    await http_client.aclose()
    await store.close()


def test_stealth_score_is_mcap_neutral_across_12k_curve_24k_amm_and_180k_amm() -> None:
    curve_12k = compute_stealth_accumulation_score(
        mcap_usd=12_000.0,
        liquidity_usd=3_800.0,
        is_graduated_amm=False,
        net_buy_1h_usd=1_050.0,
        buy_vol_5m_usd=210.0,
        buy_vol_6h_usd=4_200.0,
        sell_vol_6h_usd=3_400.0,
        buy_skew_1h=0.74,
        effective_buyers_1h=10,
        num_net_buyers_6h=14,
        price_change_1h=4.2,
        active_5m_buckets=4,
        retention_ratio=0.81,
        holder_count=115,
        holder_delta=5,
    )
    amm_24k = compute_stealth_accumulation_score(
        mcap_usd=24_000.0,
        liquidity_usd=6_800.0,
        is_graduated_amm=True,
        net_buy_1h_usd=1_550.0,
        buy_vol_5m_usd=260.0,
        buy_skew_1h=0.75,
        effective_buyers_1h=10,
        price_change_1h=5.0,
        active_5m_buckets=4,
        retention_ratio=0.82,
        holder_count=175,
        holder_delta=6,
    )
    amm_180k = compute_stealth_accumulation_score(
        mcap_usd=180_000.0,
        liquidity_usd=34_000.0,
        is_graduated_amm=True,
        net_buy_1h_usd=8_200.0,
        buy_vol_5m_usd=1_250.0,
        buy_vol_6h_usd=38_000.0,
        sell_vol_6h_usd=29_000.0,
        buy_skew_1h=0.74,
        effective_buyers_1h=19,
        num_net_buyers_6h=27,
        price_change_1h=6.5,
        active_5m_buckets=5,
        retention_ratio=0.84,
        holder_count=410,
        holder_delta=9,
    )

    for bd in (curve_12k, amm_24k, amm_180k):
        assert bd.label == "STEALTH ACCUMULATION"
        assert 65.0 <= bd.total_score <= 84.9
    assert amm_180k.mcap_pts >= 4.5  # Zero high-MCap penalty on liquid $180k AMM floors!

    # Borderline extended / thin absorption stays below 65.0
    weak = compute_stealth_accumulation_score(
        mcap_usd=30_000.0,
        liquidity_usd=4_600.0,
        is_graduated_amm=True,
        net_buy_1h_usd=1_050.0,
        buy_vol_5m_usd=130.0,
        buy_skew_1h=0.66,
        effective_buyers_1h=8,
        price_change_1h=23.5,
        active_5m_buckets=3,
        retention_ratio=0.72,
        holder_count=65,
        holder_delta=0,
    )
    assert weak.total_score < 65.0


@pytest.mark.asyncio
async def test_verify_stealth_accumulation_tape_enforces_spaced_buckets_retention_whale_sybil_and_wick_guards(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "stealth_tape.sqlite", stealth_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    t0 = 1_796_100_000.0
    swaps_by_mint: dict[str, list[dict[str, object]]] = {}

    # 1) Valid spaced DCA cohort: 9 wallets across 4 distinct 5m buckets spanning 24m
    valid_clips = [85.0, 120.0, 165.0, 95.0, 210.0, 140.0, 180.0, 110.0, 240.0]
    bucket_offsets = [30.0, 120.0, 420.0, 480.0, 810.0, 870.0, 1320.0, 1380.0, 1470.0]
    swaps_by_mint["ValidSpacedMint"] = [
        {
            "txHash": f"vs_{i}",
            "blockUnixTime": t0 - bucket_offsets[i],
            "volumeUSD": valid_clips[i],
            "side": "buy",
            "owner": f"AccumW_{i}",
            "from": {"price": 0.000024},
        }
        for i in range(9)
    ] + [
        {
            "txHash": "vs_sell_ext",
            "blockUnixTime": t0 - 600.0,
            "volumeUSD": 95.0,
            "side": "sell",
            "owner": "OldPaperhand",
            "from": {"price": 0.0000238},
        }
    ]

    # 2) Single-bucket spike (all 9 buys inside 90s -> 1 bucket < 3 buckets)
    swaps_by_mint["SingleBucketMint"] = [
        {
            "txHash": f"sb_{i}",
            "blockUnixTime": t0 - (i * 8.0),
            "volumeUSD": valid_clips[i],
            "side": "buy",
            "owner": f"SpikeW_{i}",
        }
        for i in range(9)
    ]

    # 3) Wash-bot churn (6 net accumulators >= req_wallets=6, while 4 wash-wallets dump -> retention < 72%)
    wash_items: list[dict[str, object]] = []
    for i in range(10):
        wash_items.append(
            {
                "txHash": f"wb_{i}",
                "blockUnixTime": t0 - i * 240.0,
                "volumeUSD": 90.0 + i * 20.0,
                "side": "buy",
                "owner": f"WashW_{i}",
            }
        )
        if i >= 6:
            wash_items.append(
                {
                    "txHash": f"ws_{i}",
                    "blockUnixTime": t0 - i * 240.0 + 30.0,
                    "volumeUSD": 88.0 + i * 20.0,
                    "side": "sell",
                    "owner": f"WashW_{i}",
                }
            )
    swaps_by_mint["WashChurnMint"] = wash_items

    # 4) Single-whale TWAP concentration (1 whale holds > 55% of retained net USD)
    swaps_by_mint["WhaleTwapMint"] = [
        {
            "txHash": "whale_main",
            "blockUnixTime": t0 - 60.0,
            "volumeUSD": 1_800.0,
            "side": "buy",
            "owner": "WhaleBoss",
        }
    ] + [
        {
            "txHash": f"minnow_{i}",
            "blockUnixTime": t0 - (i + 1) * 260.0,
            "volumeUSD": 45.0 + i * 10.0,
            "side": "buy",
            "owner": f"Minnow_{i}",
        }
        for i in range(7)
    ]

    # 5) Equal-clip Sybil splitter (8 wallets buying $100.00 each -> CV == 0.0 < 0.10)
    swaps_by_mint["SybilClipMint"] = [
        {
            "txHash": f"syb_{i}",
            "blockUnixTime": t0 - i * 240.0,
            "volumeUSD": 100.0,
            "side": "buy",
            "owner": f"Sybil_{i}",
        }
        for i in range(8)
    ]

    # 6) Post-wick dump (15m swap high $0.000034 while current price is $0.000024 -> -29.4% off high)
    swaps_by_mint["PostWickMint"] = [
        {
            "txHash": "wick_top",
            "blockUnixTime": t0 - 320.0,
            "volumeUSD": 450.0,
            "side": "buy",
            "owner": "TopChaser",
            "to": {"address": "PostWickMint", "price": 0.000034},
        }
    ] + swaps_by_mint["ValidSpacedMint"]

    # 7) Page-saturated rapid tape (40 swaps in 3m) rescued by Jupiter prior-55m >= 10 buyers
    sat_clips = [65.0 + (i % 7) * 22.0 for i in range(40)]
    swaps_by_mint["SaturatedStealthMint"] = [
        {
            "txHash": f"sat_{i}",
            "blockUnixTime": t0 - i * 4.0,
            "volumeUSD": sat_clips[i],
            "side": "buy",
            "owner": f"SatW_{i % 12}",
        }
        for i in range(40)
    ]

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/defi/txs/token":
            addr = str(request.url.params.get("address", ""))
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

    def _mk_snap(mint: str) -> TokenSnapshot:
        return TokenSnapshot(
            mint=mint,
            symbol=mint[:5].upper(),
            name=mint,
            mcap=24_000.0,
            liquidity=6_800.0,
            usd_price=0.000024,
            created_at_ts=t0 - 10 * 3600.0,
            launchpad="pump.fun",
            graduated_pool="PumpSwap24k",
            vol_5m=350.0,
            buy_vol_5m=280.0,
            sell_vol_5m=70.0,
            vol_1h=2_600.0,
            buy_vol_1h=2_050.0,
            sell_vol_1h=550.0,
            num_organic_buyers_5m=3,
            num_net_buyers_5m=3,
            num_organic_buyers_1h=15,
            num_net_buyers_1h=14,
            price_change_5m=2.5,
            price_change_1h=5.5,
        )

    r_ok = await watcher.verify_stealth_accumulation_tape(_mk_snap("ValidSpacedMint"), t0)
    assert r_ok.passed is True
    assert r_ok.active_5m_buckets >= 4
    assert r_ok.retention_ratio >= 0.95

    r_sb = await watcher.verify_stealth_accumulation_tape(_mk_snap("SingleBucketMint"), t0)
    assert r_sb.passed is False
    assert r_sb.reason == "single_spike_not_spaced_dca"

    r_wc = await watcher.verify_stealth_accumulation_tape(_mk_snap("WashChurnMint"), t0)
    assert r_wc.passed is False
    assert r_wc.reason == "wash_bot_absorption_churn"

    r_wh = await watcher.verify_stealth_accumulation_tape(_mk_snap("WhaleTwapMint"), t0)
    assert r_wh.passed is False
    assert r_wh.reason == "single_whale_concentration"

    r_sy = await watcher.verify_stealth_accumulation_tape(_mk_snap("SybilClipMint"), t0)
    assert r_sy.passed is False
    assert r_sy.reason == "sybil_splitter_clips"

    r_pw = await watcher.verify_stealth_accumulation_tape(_mk_snap("PostWickMint"), t0)
    assert r_pw.passed is False
    assert r_pw.reason == "post_wick_dump"

    r_sat = await watcher.verify_stealth_accumulation_tape(_mk_snap("SaturatedStealthMint"), t0)
    assert r_sat.passed is True
    assert r_sat.active_5m_buckets >= 4

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_two_stage_upgrade_lifecycle_stealth_to_coiled_copycat_resilience_and_sqlite_hydration(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "two_stage_upgrade.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=False,
        stealth_mode=True,
        coiled_max_mcap_graduated_usd=32_000.0,
        coiled_armed_max_mcap_graduated_usd=45_000.0,
        coiled_min_buy_vol_5m_usd=750.0,
        coiled_mid_min_buy_vol_5m_usd=1_100.0,
    )
    store = StateStore(db_file)
    await store.open()

    t0 = 1_796_200_000.0
    mint = "TwoStageQuietRunnerMint11111111111111111111"
    txs_calls = 0

    def _fresh_swaps(ref_ts: float) -> list[dict[str, object]]:
        clips = [95.0, 145.0, 190.0, 115.0, 235.0, 160.0, 130.0, 210.0, 175.0]
        offsets = [15.0, 80.0, 390.0, 440.0, 790.0, 850.0, 1280.0, 1340.0, 1490.0]
        return [
            {
                "txHash": f"q_{int(ref_ts)}_{i}",
                "blockUnixTime": ref_ts - offsets[i],
                "volumeUSD": clips[i],
                "side": "buy",
                "owner": f"QuietBuyer_{i}",
                "pricePair": 0.0000243,
            }
            for i in range(9)
        ]

    current_clock = [t0]

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal txs_calls
        if request.url.path == "/defi/txs/token":
            txs_calls += 1
            return httpx.Response(
                200, json={"data": {"items": _fresh_swaps(current_clock[0])}}
            )
        if request.url.host == "api.dexscreener.com":
            return httpx.Response(
                200,
                json=[
                    {
                        "baseToken": {"address": mint},
                        "dexId": "pumpswap",
                        "liquidity": {"usd": 6_900.0},
                        "volume": {"m5": 360.0},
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

    dispatched_alerts: list[tuple[str, float, str, str]] = []

    async def on_alert(
        wc: WatchedCandidate, snap: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        ven_html = build_alert_html(wc, snap, bd)
        efcc_html = build_summary_brief_html(wc, snap, bd)
        dispatched_alerts.append((bd.label, snap.mcap, ven_html, efcc_html))
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=on_alert, dex_http_client=http_client
    )

    # Initial enrollment on building floor ($320 prior 55m -> coiled_candidate=True at 0 Birdeye CUs!)
    enr_snap = TokenSnapshot(
        mint=mint,
        symbol="QUIET",
        name="Quiet Accumulation",
        mcap=23_800.0,
        liquidity=6_700.0,
        usd_price=0.0000238,
        created_at_ts=t0 - 16 * 3600.0,
        launchpad="pump.fun",
        graduated_pool="PumpSwapQuietPool",
        holder_count=172,
        vol_5m=80.0,
        buy_vol_5m=65.0,
        sell_vol_5m=15.0,
        vol_1h=1_500.0,
        buy_vol_1h=1_100.0,
        sell_vol_1h=400.0,
        buy_organic_vol_1h=820.0,
        num_organic_buyers_1h=9,
        num_net_buyers_1h=8,
        price_change_5m=1.2,
        price_change_1h=4.0,
        price_change_6h=-12.0,
        price_change_24h=-28.0,
        top_holders_pct=21.5,
    )
    v_enr = evaluate_prefilter(enr_snap, cfg, store, now_ts=t0)
    assert v_enr.passed is True
    assert await watcher.enroll_candidate(
        enr_snap,
        age_minutes=v_enr.age_minutes,
        is_coiled_candidate=v_enr.is_coiled_candidate,
        now_ts=t0,
    )
    # 0 Birdeye txs CUs burned on sub-threshold enrollment!
    assert txs_calls == 0

    # Simulate copycat slop bots copying $QUIET's ticker (`catalyst_echo = True`) —
    # Copycat Dead-Zone Fix MUST NOT block Stealth or Coiled alerts on organic watches!
    wc_live = watcher._ring[mint]
    wc_live.catalyst_echo = True
    wc_live.matched_keyword = "quiet"

    stealth_snap = replace(
        enr_snap,
        mcap=24_000.0,
        liquidity=6_900.0,
        usd_price=0.000024,
        holder_count=180,
        vol_5m=340.0,
        buy_vol_5m=270.0,
        sell_vol_5m=70.0,
        vol_1h=2_550.0,
        buy_vol_1h=1_980.0,
        sell_vol_1h=570.0,
        buy_organic_vol_1h=1_420.0,
        vol_6h=9_400.0,
        buy_vol_6h=5_600.0,
        sell_vol_6h=3_800.0,
        num_buys_5m=5,
        num_sells_5m=1,
        num_traders_5m=5,
        num_organic_buyers_5m=3,
        num_net_buyers_5m=3,
        num_buys_1h=22,
        num_sells_1h=6,
        num_traders_1h=15,
        num_organic_buyers_1h=12,
        num_net_buyers_1h=11,
        num_net_buyers_6h=18,
        price_change_5m=2.8,
        price_change_1h=6.2,
    )

    live_snap_ref = [stealth_snap]

    async def fake_get_by_mints(_mints: list[str]) -> dict[str, TokenSnapshot]:
        return {mint: live_snap_ref[0]}

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    # Poll at t0 + 10s: verifies stealth swap tape (10 CU) and arms 180s Stealth floor hold!
    current_clock[0] = t0 + 10.0
    assert await watcher.poll_once(now_ts=t0 + 10.0) == 0
    assert wc_live.armed_lane == "stealth_accum"
    assert wc_live.stealth_verified is True
    assert wc_live.accum_verified is True
    assert dispatched_alerts == []

    # Poll at t0 + 100s (90s held < 180s required): still holding quiet floor
    current_clock[0] = t0 + 100.0
    assert await watcher.poll_once(now_ts=t0 + 100.0) == 0
    assert dispatched_alerts == []

    # Poll at t0 + 193s (183s held >= 180s, MCap holds $24,300 >= 0.96 * $24,000):
    # FIRES Stage 1 `🧲 [STEALTH ACCUMULATION]`!
    live_snap_ref[0] = replace(stealth_snap, mcap=24_300.0, usd_price=0.0000243)
    current_clock[0] = t0 + 193.0
    assert await watcher.poll_once(now_ts=t0 + 193.0) == 1
    assert len(dispatched_alerts) == 1

    st_label, st_mc, st_ven, st_efcc = dispatched_alerts[0]
    assert st_label == "STEALTH ACCUMULATION"
    assert st_mc == 24_300.0
    assert "🧲 KINTSUGI · [STEALTH ACCUMULATION] $QUIET" in st_ven
    assert "floor box:" in st_ven
    assert "Tape Cadence:" in st_ven
    assert "(+8)" in st_ven
    assert "🧲 KINTSUGI · [STEALTH ACCUMULATION] $QUIET" in st_efcc

    # Stealth lock is claimed, main Coiled lock remains OPEN, and candidate stays in watchlist!
    assert store.is_stealth_on_cooldown(mint, now_ts=t0 + 200.0) is True
    assert store.is_on_cooldown(mint, now_ts=t0 + 200.0) is False
    assert mint in watcher._ring
    assert watcher._ring[mint].stealth_alerted_mcap == 24_300.0

    # Simulate full daemon restart and verify SQLite hydration of both `stealth_alert_locks` & `stealth_alerted_mcap`!
    await watcher.flush_to_store()
    await store.close()

    store2 = StateStore(db_file)
    await store2.open()
    assert store2.is_stealth_on_cooldown(mint, now_ts=t0 + 250.0) is True
    assert store2.is_on_cooldown(mint, now_ts=t0 + 250.0) is False

    watcher2 = RevivalWatcher(
        cfg,
        store2,
        jup,
        BirdeyeClient(SecretStr("be_test"), gate, BirdeyeCuGovernor(store2), http_client=http_client),
        rpc,
        CatalystDetector(cfg, store2),
        on_alert=on_alert,
        dex_http_client=http_client,
    )
    assert await watcher2.hydrate_from_store(now_ts=t0 + 250.0) == 1
    assert watcher2._ring[mint].stealth_alerted_mcap == 24_300.0

    # Re-polling on the quiet floor does NOT emit a duplicate Stealth alert
    current_clock[0] = t0 + 260.0
    assert await watcher2.poll_once(now_ts=t0 + 260.0) == 0
    assert len(dispatched_alerts) == 1

    # Now $QUIET ignites out of its stealth box into a +21.5% 5m breakout candle at $31,200!
    breakout_snap = replace(
        stealth_snap,
        mcap=31_200.0,
        liquidity=8_400.0,
        usd_price=0.0000312,
        holder_count=192,
        vol_5m=2_150.0,
        buy_vol_5m=1_780.0,
        sell_vol_5m=370.0,
        vol_1h=4_700.0,
        buy_vol_1h=3_760.0,
        sell_vol_1h=940.0,
        num_buys_5m=18,
        num_sells_5m=4,
        num_traders_5m=14,
        num_organic_buyers_5m=12,
        num_net_buyers_5m=11,
        num_organic_buyers_1h=19,
        num_net_buyers_1h=17,
        price_change_5m=21.5,
        price_change_1h=29.0,
    )
    live_snap_ref[0] = breakout_snap
    current_clock[0] = t0 + 300.0
    assert await watcher2.poll_once(now_ts=t0 + 300.0) == 0
    assert watcher2._ring[mint].armed_lane == "coiled_breakout"

    # 46s later (>= 45s Coiled hold): FIRES Stage 2 `🏺 [COILED BREAKOUT]` annotated with `🧲 stealth floor: $24,300`!
    live_snap_ref[0] = replace(breakout_snap, mcap=31_800.0, usd_price=0.0000318)
    current_clock[0] = t0 + 346.0
    assert await watcher2.poll_once(now_ts=t0 + 346.0) == 1
    assert len(dispatched_alerts) == 2

    cb_label, cb_mc, cb_ven, cb_efcc = dispatched_alerts[1]
    assert cb_label == "COILED BREAKOUT"
    assert cb_mc == 31_800.0
    assert "🏺 KINTSUGI · [COILED BREAKOUT] $QUIET" in cb_ven
    assert "🧲 stealth floor: $24,300" in cb_ven
    assert "🏺 KINTSUGI · [COILED BREAKOUT] $QUIET" in cb_efcc

    # Both lanes are now locked for 24h!
    assert store2.is_on_cooldown(mint, now_ts=t0 + 360.0) is True
    assert store2.is_stealth_on_cooldown(mint, now_ts=t0 + 360.0) is True

    assert store2._db is not None
    async with store2._db.execute(
        "SELECT setup_type, score_version, dispatched, mcap_usd FROM alert_call_log WHERE mint = ? ORDER BY id ASC",
        (mint,),
    ) as cur:
        logged = [(str(r[0]), str(r[1]), int(r[2]), float(r[3])) for r in await cur.fetchall()]
    assert logged == [
        ("stealth_accum", "v7.2", 1, 24_300.0),
        ("coiled_breakout", "v7.2", 1, 31_800.0),
    ]

    await http_client.aclose()
    await store2.close()


@pytest.mark.asyncio
async def test_mid_hold_stealth_erupting_into_breakout_hands_off_immediately_to_coiled_breakout(
    tmp_path: Path,
) -> None:
    cfg = ScannerConfig(
        db_path=tmp_path / "mid_hold_handoff.sqlite",
        revival_mode=False,
        stealth_mode=True,
        coiled_max_mcap_graduated_usd=250_000.0,
        coiled_armed_max_mcap_graduated_usd=300_000.0,
    )
    store = StateStore(cfg.db_path)
    await store.open()

    t0 = 1_796_300_000.0
    mint = "MidHoldBreakoutHandoffMint11111111111111111"
    txs_calls = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal txs_calls
        if request.url.path == "/defi/txs/token":
            txs_calls += 1
            clips = [110.0, 160.0, 205.0, 125.0, 250.0, 145.0, 180.0, 220.0]
            offsets = [20.0, 90.0, 410.0, 470.0, 820.0, 890.0, 1300.0, 1420.0]
            return httpx.Response(
                200,
                json={
                    "data": {
                        "items": [
                            {
                                "txHash": f"mh_{txs_calls}_{i}",
                                "blockUnixTime": t0 - offsets[i],
                                "volumeUSD": clips[i],
                                "side": "buy",
                                "owner": f"MidHoldW_{i}",
                                "pricePair": 0.000042,
                            }
                            for i in range(8)
                        ]
                    }
                },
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
        _wc: WatchedCandidate, _snap: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        fired.append(bd.label)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    stealth_floor = TokenSnapshot(
        mint=mint,
        symbol="ERUPT",
        name="Mid Hold Eruptor",
        mcap=42_000.0,
        liquidity=9_800.0,
        usd_price=0.000042,
        created_at_ts=t0 - 20 * 3600.0,
        launchpad="pump.fun",
        graduated_pool="PumpSwapErupt",
        holder_count=240,
        vol_5m=460.0,
        buy_vol_5m=360.0,
        sell_vol_5m=100.0,
        vol_1h=3_800.0,
        buy_vol_1h=2_900.0,
        sell_vol_1h=900.0,
        buy_organic_vol_1h=2_100.0,
        num_buys_5m=6,
        num_sells_5m=2,
        num_traders_5m=6,
        num_organic_buyers_5m=4,
        num_net_buyers_5m=4,
        num_buys_1h=28,
        num_sells_1h=8,
        num_traders_1h=19,
        num_organic_buyers_1h=15,
        num_net_buyers_1h=14,
        price_change_5m=3.1,
        price_change_1h=7.4,
        top_holders_pct=19.0,
    )
    await watcher.enroll_candidate(
        stealth_floor, age_minutes=1200.0, is_coiled_candidate=True, now_ts=t0
    )
    assert watcher._ring[mint].armed_lane == "stealth_accum"
    assert txs_calls == 1  # 1 swap-tape check to arm Stealth

    # 30s into the 180s Stealth hold, a +17.5% 5m breakout candle erupts!
    erupt_snap = replace(
        stealth_floor,
        mcap=49_350.0,
        liquidity=11_200.0,
        usd_price=0.00004935,
        vol_5m=2_900.0,
        buy_vol_5m=2_420.0,
        sell_vol_5m=480.0,
        vol_1h=6_240.0,
        buy_vol_1h=4_960.0,
        sell_vol_1h=1_280.0,
        num_buys_5m=22,
        num_sells_5m=5,
        num_traders_5m=16,
        num_organic_buyers_5m=12,
        num_net_buyers_5m=11,
        num_organic_buyers_1h=22,
        num_net_buyers_1h=20,
        price_change_5m=17.5,
        price_change_1h=26.2,
    )
    snap_ref = [erupt_snap]

    async def fake_get_by_mints(_mints: list[str]) -> dict[str, TokenSnapshot]:
        return {mint: snap_ref[0]}

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    # Poll at t0 + 30s: immediately upgrades to `coiled_breakout` arm with ZERO extra tape CU!
    assert await watcher.poll_once(now_ts=t0 + 30.0) == 0
    assert watcher._ring[mint].armed_lane == "coiled_breakout"
    assert txs_calls == 1

    # Poll at t0 + 76s (46s after Coiled arm, vs 180s Stealth hold): fires `[COILED BREAKOUT]`!
    assert await watcher.poll_once(now_ts=t0 + 76.0) == 1
    assert fired == ["COILED BREAKOUT"]

    await http_client.aclose()
    await store.close()
