from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
import httpx
import pytest
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.dexscreener_catalysts import DexScreenerCatalystPoller
from src.clients.jupiter import JupiterClient
from src.clients.pump_v3 import PumpV3Client
from src.clients.pumpportal import PumpPortalStream
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.discovery import DiscoveryEngine
from src.models import LiveTradeEvent, SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import compute_revival_score
from src.state import StateStore
from src.telegram import build_alert_html
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_2d_scoring_unblocks_sub8k_high_conviction_and_blocks_extended_chases(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "score2d.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_mode=True,
        sniper_2d_scoring_enabled=True,
        sniper_max_extension_risk=65.0,
        sniper_confirm_hold_seconds=0.0,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    t0 = 1_840_000_000.0
    dispatched: list[str] = []

    async def on_alert(wc: WatchedCandidate, _s: TokenSnapshot, _bd) -> bool:
        dispatched.append(wc.mint)
        return True

    async def fake_swaps(_m: str, limit: int = 50, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        return [
            SwapEvent(f"s_{i}", t0 - 10 + i, 200.0, "buy", f"Buyer_{i}", 0.0000072)
            for i in range(11)
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    # 1) Strong sub-$8k revival whose legacy total_score is > 80.9 (previously killed!)
    #    with low extension_risk -> MUST PASS AND DISPATCH under v7.0 2D scoring!
    gem_snap = TokenSnapshot(
        mint="Sub8kGemMint",
        symbol="GEM",
        name="Early Gem",
        mcap=7200.0,
        liquidity=5200.0,
        usd_price=0.0000072,
        created_at_ts=t0 - 10 * 3600.0,
        launchpad="pump.fun",
        holder_count=260,
        top_holders_pct=24.0,
        vol_5m=1900.0,
        buy_vol_5m=1750.0,
        sell_vol_5m=150.0,
        vol_1h=1900.0,
        vol_24h=1900.0,
        num_organic_buyers_5m=11,
        price_change_5m=58.0,
        price_change_1h=60.0,
    )
    bd_gem = compute_revival_score(
        silence_minutes=300.0,
        organic_buyers_5m=11,
        buy_skew_5m=gem_snap.buy_skew_5m,
        catalyst_echo=False,
        mcap_usd=gem_snap.mcap,
        net_buy_5m_usd=1600.0,
        holder_count=260,
        price_change_5m=58.0,
        price_change_1h=60.0,
        watch_expansion=1.35,
        alpha_wallet_hits=2,
        paid_cto_fresh=True,
    )
    assert bd_gem.total_score > 80.9
    assert bd_gem.quality_score > 85.0
    assert bd_gem.extension_risk < 40.0

    gem_quiet = replace(gem_snap, mcap=5500.0, vol_5m=0.0, buy_vol_5m=0.0, sell_vol_5m=0.0, num_organic_buyers_5m=0, price_change_5m=0.0)
    await watcher.enroll_candidate(gem_quiet, age_minutes=600.0, is_proactive_dormant=True, now_ts=t0)
    watcher._ring["Sub8kGemMint"].silence_verified = True
    watcher._ring["Sub8kGemMint"].silence_minutes = 300.0
    watcher._ring["Sub8kGemMint"].entry_mcap = 5500.0
    await watcher.enroll_candidate(gem_snap, age_minutes=600.0, now_ts=t0 + 1.0)
    assert "Sub8kGemMint" in dispatched

    # 2) Chased/extended $13.8k entry (2.2x off watch base, +82% 5m, +115% 1h) -> blocked with `extension_risk_too_high`!
    chased_snap = TokenSnapshot(
        mint="ChasedExtMint",
        symbol="CHASE",
        name="Chased Pump",
        mcap=13800.0,
        liquidity=6500.0,
        usd_price=0.0000138,
        created_at_ts=t0 - 10 * 3600.0,
        launchpad="pump.fun",
        holder_count=120,
        top_holders_pct=24.0,
        vol_5m=1850.0,
        buy_vol_5m=1650.0,
        sell_vol_5m=200.0,
        vol_1h=1850.0,
        vol_24h=1850.0,
        num_organic_buyers_5m=10,
        price_change_5m=82.0,
        price_change_1h=115.0,
    )
    chased_quiet = replace(chased_snap, mcap=6200.0, vol_5m=0.0, buy_vol_5m=0.0, sell_vol_5m=0.0, num_organic_buyers_5m=0, price_change_5m=0.0)
    await watcher.enroll_candidate(chased_quiet, age_minutes=600.0, is_proactive_dormant=True, now_ts=t0 + 2.0)
    watcher._ring["ChasedExtMint"].silence_verified = True
    watcher._ring["ChasedExtMint"].silence_minutes = 300.0
    watcher._ring["ChasedExtMint"].entry_mcap = 6200.0  # 2.22x expansion!
    await watcher.enroll_candidate(chased_snap, age_minutes=600.0, now_ts=t0 + 3.0)
    assert "ChasedExtMint" not in dispatched
    assert store.is_rejected("ChasedExtMint", t0 + 4.0) is True

    # Verify DB persisted `v7.0`, `quality_score`, `extension_risk`, and exact `suppressed_reason`
    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, score_version, dispatched, suppressed_reason, quality_score, extension_risk FROM alert_call_log"
    ) as cur:
        rows = {r[0]: r[1:] for r in await cur.fetchall()}

    assert rows["Sub8kGemMint"][0] == "v7.2"
    assert rows["Sub8kGemMint"][1] == 1
    assert rows["Sub8kGemMint"][3] > 0.0
    assert rows["Sub8kGemMint"][4] <= 65.0

    assert rows["ChasedExtMint"][0] == "v7.2"
    assert rows["ChasedExtMint"][1] == 0
    assert rows["ChasedExtMint"][2] == "extension_risk_too_high"
    assert rows["ChasedExtMint"][4] > 65.0

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_dexscreener_paid_cto_and_deployer_lineage_og_echo(tmp_path: Path) -> None:
    db_file = tmp_path / "catalysts.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True, avoid_meteora=False)
    store = StateStore(db_file)
    await store.open()
    t0 = 1_845_000_000.0

    def mock_http(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "/orders/v1/solana/FreshCtoMint" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "type": "communityTakeover",
                        "status": "approved",
                        "paymentTimestamp": int((t0 - 300.0) * 1000),  # 5m ago
                    }
                ],
            )
        if "/orders/v1/solana/OldCtoMint" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "type": "communityTakeover",
                        "status": "approved",
                        "paymentTimestamp": int((t0 - 7200.0) * 1000),  # 2h ago (> 30m)
                    }
                ],
            )
        if "/coins-v3/BigRunner111pump" in url:
            return httpx.Response(
                200,
                json={
                    "mint": "BigRunner111pump",
                    "symbol": "BIGRUN",
                    "name": "Big Runner",
                    "creator": "DevAlphaCreator111",
                    "usd_market_cap": 180000.0,
                    "created_timestamp": int((t0 - 1800) * 1000),
                },
            )
        if "/coins-v2/user-created-coins/DevAlphaCreator111" in url:
            return httpx.Response(
                200,
                json={
                    "limit": 20,
                    "offset": 0,
                    "count": 2,
                    "coins": [
                        {
                            "mint": "BigRunner111pump",
                            "symbol": "BIGRUN",
                            "name": "Big Runner",
                            "creator": "DevAlphaCreator111",
                            "usd_market_cap": 180000.0,
                            "created_timestamp": int((t0 - 1800) * 1000),
                        },
                        {
                            "mint": "OldSiblingOGpump",
                            "symbol": "OLDOG",
                            "name": "Old Sibling OG",
                            "creator": "DevAlphaCreator111",
                            "usd_market_cap": 6500.0,
                            "created_timestamp": int((t0 - 48 * 3600) * 1000),
                        },
                    ],
                },
            )
        if "/tokens/v2/search" in url and "OldSiblingOGpump" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "OldSiblingOGpump",
                        "symbol": "OLDOG",
                        "name": "Old Sibling OG",
                        "mcap": 6500.0,
                        "liquidity": 4200.0,
                        "usdPrice": 0.0000065,
                        "launchpad": "pump.fun",
                        "holderCount": 140,
                        "firstPool": {"createdAt": int((t0 - 48 * 3600) * 1000)},
                        "stats5m": {"buyVolume": 10.0, "sellVolume": 0.0, "priceChange": 0.0},
                        "stats1h": {"buyVolume": 10.0, "sellVolume": 0.0, "priceChange": 0.0},
                        "stats24h": {"buyVolume": 10.0, "sellVolume": 0.0},
                        "audit": {"mintAuthorityDisabled": True, "freezeAuthorityDisabled": True},
                    }
                ],
            )
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_http)) as http:
        gate = AsyncRateGate(4, 50.0)
        jup = JupiterClient(SecretStr(""), gate, http_client=http)
        gov = BirdeyeCuGovernor(store)
        be = BirdeyeClient(SecretStr(""), gate, gov, http_client=http)
        rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http)
        pump_v3 = PumpV3Client(http_client=http)
        cat = CatalystDetector(cfg, store)

        async def _noop(_wc, _s, _bd) -> bool:
            return True

        watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=_noop, pump_v3=pump_v3)
        poller = DexScreenerCatalystPoller(cfg, store, jup, watcher, http_client=http)

        # 1) Fresh paid CTO detection (<30m) vs stale (2h) + Telegram badge
        assert await poller.check_fresh_paid_cto("FreshCtoMint", now_ts=t0) is True
        assert await poller.check_fresh_paid_cto("OldCtoMint", now_ts=t0) is False

        wc_badge = WatchedCandidate(
            mint="FreshCtoMint",
            symbol="CTO",
            name="CTO Coin",
            age_minutes=300.0,
            enrolled_at=t0 - 60,
            expires_at=t0 + 3600,
            entry_mcap=5500.0,
            silence_minutes=120.0,
            alpha_wallet_hits=2,
            paid_cto_fresh=True,
        )
        snap_badge = TokenSnapshot("FreshCtoMint", "CTO", "CTO Coin", 7000.0, 4500.0, 0.000007)
        bd_badge = compute_revival_score(120.0, 8, 0.85, False, 7000.0, 1100.0, holder_count=90, paid_cto_fresh=True, alpha_wallet_hits=2)
        card_html = build_alert_html(wc_badge, snap_badge, bd_badge)
        assert "🏛️ Fresh Paid CTO" in card_html
        assert "🧠 2 Alpha Wallet(s)" in card_html

        # 2) Deployer-lineage OG echo enrolls >=24h dormant sibling under `deployer_og_echo`
        discovery = DiscoveryEngine(cfg, store, jup, be, cat, watcher, http_client=http, pump_v3=pump_v3)
        runner = TokenSnapshot(
            mint="BigRunner111pump",
            symbol="BIGRUN",
            name="Big Runner",
            mcap=180_000.0,
            liquidity=45_000.0,
            usd_price=0.00018,
            vol_5m=35_000.0,
            price_change_5m=45.0,
        )
        enrolled = await discovery._hunt_ogs_for_breakout_runner([runner], now_ts=t0)
        assert enrolled >= 1
        assert "OldSiblingOGpump" in watcher._ring
        assert watcher._ring["OldSiblingOGpump"].source_tag == "deployer_og_echo"

    await store.close()


@pytest.mark.asyncio
async def test_2d_quality_score_monotonic_and_recomputed_after_prefire_rpc(
    tmp_path: Path,
) -> None:
    # 1) Strictly monotonic q_sol / q_term: known healthy buyer (>=0.35 SOL) & 1+ terminal never dip below unknown (0)
    bd_unknown = compute_revival_score(
        180.0, 6, 0.82, False, mcap_usd=6500.0, net_buy_5m_usd=900.0, holder_count=80,
        median_buyer_sol=0.0, terminal_diversity=0,
    )
    bd_modest = compute_revival_score(
        180.0, 6, 0.82, False, mcap_usd=6500.0, net_buy_5m_usd=900.0, holder_count=80,
        median_buyer_sol=0.50, terminal_diversity=1,
    )
    bd_strong = compute_revival_score(
        180.0, 6, 0.82, False, mcap_usd=6500.0, net_buy_5m_usd=900.0, holder_count=80,
        median_buyer_sol=2.8, terminal_diversity=3,
    )
    assert bd_modest.quality_score > bd_unknown.quality_score
    assert bd_strong.quality_score > bd_modest.quality_score

    # 2) Post-verify_pre_fire_tape recomputation updates dispatched breakdown & alert_call_log.quality_score
    db_file = tmp_path / "prefire_recompute.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_mode=True,
        sniper_2d_scoring_enabled=True,
        sniper_confirm_hold_seconds=0.0,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()
    t0 = 1_848_000_000.0

    from src.clients.rpc_fallback import TERMINAL_ACCOUNT_MAP
    axiom_acct = next(k for k, v in TERMINAL_ACCOUNT_MAP.items() if v == "axiom")
    photon_acct = next(k for k, v in TERMINAL_ACCOUNT_MAP.items() if v == "photon")
    trojan_acct = next(k for k, v in TERMINAL_ACCOUNT_MAP.items() if v == "trojan")
    tx_map = {"sig_0": axiom_acct, "sig_1": photon_acct, "sig_2": trojan_acct}

    def mock_rpc(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        m = body.get("method")
        p = body.get("params") or []
        if m == "getMultipleAccounts":
            return httpx.Response(200, json={"result": {"value": [{"lamports": 3_000_000_000} for _ in p[0]]}})
        if m == "getTransaction":
            acct = tx_map.get(p[0], "Other")
            return httpx.Response(200, json={"result": {"transaction": {"message": {"accountKeys": [{"pubkey": acct}]}}, "meta": {"loadedAddresses": {"writable": [], "readonly": []}}}})
        return httpx.Response(200, json={"result": None})

    dispatched_bds = []

    async def on_alert(_wc, _s, bd) -> bool:
        dispatched_bds.append(bd)
        return True

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_rpc)) as http:
        gate = AsyncRateGate(4, 50.0)
        jup = JupiterClient(SecretStr(""), gate, http_client=http)
        gov = BirdeyeCuGovernor(store)
        be = BirdeyeClient(SecretStr("test-key"), gate, gov, http_client=http)
        rpc = SolanaRpcFallback(SecretStr("https://rpc.example.com/v2/test"), gate, http_client=http)
        cat = CatalystDetector(cfg, store)

        async def swaps(_m: str, limit: int = 50, offset: int = 0) -> tuple[list[SwapEvent], bool]:
            return [
                SwapEvent(f"sig_{i}", t0 - 5 + i, 200.0, "buy", f"WhaleW_{i}", 0.000007)
                for i in range(6)
            ], True

        be.get_recent_swaps = swaps  # type: ignore[method-assign]
        watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

        snap = TokenSnapshot(
            mint="RecomputeMint1", symbol="RECM", name="Recompute",
            mcap=7000.0, liquidity=4500.0, usd_price=0.000007,
            created_at_ts=t0 - 8 * 3600.0, launchpad="pump.fun",
            holder_count=90, top_holders_pct=22.0,
            vol_5m=1300.0, buy_vol_5m=1150.0, sell_vol_5m=150.0,
            vol_1h=1300.0, vol_24h=1300.0, num_organic_buyers_5m=6,
            price_change_5m=28.0, price_change_1h=28.0,
        )
        # Baseline quality_score BEFORE RPC (median_buyer_sol=0, terminal_diversity=0)
        pre_bd = compute_revival_score(
            300.0, 6, snap.buy_skew_5m, False, mcap_usd=7000.0, net_buy_5m_usd=1000.0,
            holder_count=90, price_change_5m=28.0, price_change_1h=28.0, watch_expansion=1.28,
        )
        quiet = replace(snap, mcap=5468.0, vol_5m=0.0, buy_vol_5m=0.0, sell_vol_5m=0.0, num_organic_buyers_5m=0, price_change_5m=0.0)
        await watcher.enroll_candidate(quiet, age_minutes=480.0, is_proactive_dormant=True, now_ts=t0)
        watcher._ring["RecomputeMint1"].silence_verified = True
        watcher._ring["RecomputeMint1"].silence_minutes = 300.0
        await watcher.enroll_candidate(snap, age_minutes=480.0, now_ts=t0 + 1.0)

        assert len(dispatched_bds) == 1
        # Recomputed quality_score MUST be strictly higher than pre-RPC baseline (+3.5 SOL + 3.5 terminals = +7.0!)
        assert dispatched_bds[0].quality_score >= pre_bd.quality_score + 6.5

    # 3) DexScreener /orders transient 429 is NOT cached; minor clock skew (-10s) still passes
    calls = {"n": 0}

    def mock_cto_retry(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429)
        return httpx.Response(
            200,
            json={"orders": [{"type": "tokenProfile", "status": "approved", "paymentTimestamp": int((t0 + 10.0) * 1000)}]},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_cto_retry)) as http2:
        gate2 = AsyncRateGate(4, 50.0)
        jup2 = JupiterClient(SecretStr(""), gate2, http_client=http2)
        gov2 = BirdeyeCuGovernor(store)
        be2 = BirdeyeClient(SecretStr(""), gate2, gov2, http_client=http2)
        rpc2 = SolanaRpcFallback(SecretStr(""), gate2, http_client=http2)
        cat2 = CatalystDetector(cfg, store)
        w2 = RevivalWatcher(cfg, store, jup2, be2, rpc2, cat2, on_alert=on_alert)
        poller2 = DexScreenerCatalystPoller(cfg, store, jup2, w2, http_client=http2)
        assert await poller2.check_fresh_paid_cto("SkewCtoMint", now_ts=t0) is False
        assert await poller2.check_fresh_paid_cto("SkewCtoMint", now_ts=t0 + 1.0) is True
        assert calls["n"] == 2

    await store.close()


@pytest.mark.asyncio
async def test_2d_post_hold_revival_blocks_extreme_blowoff_and_passes_sub10k_acceleration(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "post_hold_revival_2d.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_mode=True,
        sniper_2d_scoring_enabled=True,
        sniper_max_extension_risk=65.0,
        sniper_confirm_hold_seconds=45.0,
        sniper_max_score_cooldown_sec=1800.0,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    t0 = 1_850_000_000.0
    dispatched: list[str] = []
    tape_calls: list[str] = []

    async def on_alert(wc: WatchedCandidate, _s: TokenSnapshot, _bd) -> bool:
        dispatched.append(wc.mint)
        return True

    async def fake_swaps(
        mint: str, limit: int = 50, offset: int = 0
    ) -> tuple[list[SwapEvent], bool]:
        tape_calls.append(mint)
        return [
            SwapEvent(f"{mint}_s_{i}", t0 + 40.0 + i, 210.0, "buy", f"Buyer_{i}", 0.0000099)
            for i in range(11)
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]
    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    try:
        # 1) Extreme post-hold revival blowoff: arms cleanly at $8.5k (ext_risk < 65),
        #    then spikes to $13.9k (+63.5% in-hold, +115% 5m, ext_risk > 80) -> MUST reject & disarm!
        blowoff_arm = TokenSnapshot(
            mint="RevivalPostHoldBlowoff",
            symbol="RBLOW",
            name="Revival Blowoff",
            mcap=8500.0,
            liquidity=5500.0,
            usd_price=0.0000085,
            created_at_ts=t0 - 10 * 3600.0,
            launchpad="pump.fun",
            holder_count=160,
            top_holders_pct=24.0,
            vol_5m=1600.0,
            buy_vol_5m=1450.0,
            sell_vol_5m=150.0,
            vol_1h=1600.0,
            vol_24h=1600.0,
            num_organic_buyers_5m=9,
            price_change_5m=42.0,
            price_change_1h=45.0,
        )
        blowoff_quiet = replace(
            blowoff_arm,
            mcap=6000.0,
            vol_5m=0.0,
            buy_vol_5m=0.0,
            sell_vol_5m=0.0,
            num_organic_buyers_5m=0,
            price_change_5m=0.0,
            price_change_1h=0.0,
        )
        await watcher.enroll_candidate(
            blowoff_quiet, age_minutes=600.0, is_proactive_dormant=True, now_ts=t0
        )
        watcher._ring["RevivalPostHoldBlowoff"].silence_verified = True
        watcher._ring["RevivalPostHoldBlowoff"].silence_minutes = 300.0
        watcher._ring["RevivalPostHoldBlowoff"].entry_mcap = 6000.0
        await watcher.enroll_candidate(blowoff_arm, age_minutes=600.0, now_ts=t0 + 1.0)
        assert watcher._ring["RevivalPostHoldBlowoff"].armed_at_ts == t0 + 1.0

        # 2) Healthy sub-$10k hold acceleration: arms cleanly at $6.8k (ext_risk < 65),
        #    then accelerates to $9.9k / +95% 5m (65 < ext_risk <= 80, legacy total_score > 80.9) -> MUST PASS!
        sub10k_arm = TokenSnapshot(
            mint="RevivalSub10kAccel",
            symbol="SUB10",
            name="Sub10k Accel",
            mcap=6800.0,
            liquidity=5000.0,
            usd_price=0.0000068,
            created_at_ts=t0 - 10 * 3600.0,
            launchpad="pump.fun",
            holder_count=260,
            top_holders_pct=24.0,
            vol_5m=1500.0,
            buy_vol_5m=1380.0,
            sell_vol_5m=120.0,
            vol_1h=1500.0,
            vol_24h=1500.0,
            num_organic_buyers_5m=9,
            price_change_5m=42.0,
            price_change_1h=42.0,
        )
        sub10k_quiet = replace(
            sub10k_arm,
            mcap=4800.0,
            vol_5m=0.0,
            buy_vol_5m=0.0,
            sell_vol_5m=0.0,
            num_organic_buyers_5m=0,
            price_change_5m=0.0,
            price_change_1h=0.0,
        )
        await watcher.enroll_candidate(
            sub10k_quiet, age_minutes=600.0, is_proactive_dormant=True, now_ts=t0 + 2.0
        )
        watcher._ring["RevivalSub10kAccel"].silence_verified = True
        watcher._ring["RevivalSub10kAccel"].silence_minutes = 300.0
        watcher._ring["RevivalSub10kAccel"].entry_mcap = 4800.0
        await watcher.enroll_candidate(sub10k_arm, age_minutes=600.0, now_ts=t0 + 3.0)
        assert watcher._ring["RevivalSub10kAccel"].armed_at_ts == t0 + 3.0

        tape_calls.clear()

        blowoff_post = replace(
            blowoff_arm,
            mcap=13900.0,
            usd_price=0.0000139,
            vol_5m=3400.0,
            buy_vol_5m=3100.0,
            sell_vol_5m=300.0,
            vol_1h=3400.0,
            vol_24h=3400.0,
            num_organic_buyers_5m=14,
            price_change_5m=115.0,
            price_change_1h=120.0,
        )
        sub10k_post = replace(
            sub10k_arm,
            mcap=9900.0,
            usd_price=0.0000099,
            vol_5m=2200.0,
            buy_vol_5m=2050.0,
            sell_vol_5m=150.0,
            vol_1h=2200.0,
            vol_24h=2200.0,
            num_organic_buyers_5m=12,
            price_change_5m=95.0,
            price_change_1h=98.0,
        )

        async def fake_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
            return {
                "RevivalPostHoldBlowoff": blowoff_post,
                "RevivalSub10kAccel": sub10k_post,
            }

        jup.get_by_mints = fake_mints  # type: ignore[method-assign]
        fired = await watcher.poll_once(now_ts=t0 + 52.0)

        assert fired == 1
        assert dispatched == ["RevivalSub10kAccel"]
        assert "RevivalPostHoldBlowoff" not in dispatched
        assert watcher._ring["RevivalPostHoldBlowoff"].armed_at_ts == 0.0
        assert watcher._ring["RevivalPostHoldBlowoff"].armed_lane == ""
        assert watcher._ring["RevivalPostHoldBlowoff"].hot_until_ts == 0.0
        assert store.is_rejected("RevivalPostHoldBlowoff", t0 + 53.0) is True
        assert "RevivalPostHoldBlowoff" not in tape_calls  # Skipped verify_pre_fire_tape!

        assert store._db is not None
        async with store._db.execute(
            "SELECT mint, dispatched, suppressed_reason, total_score, extension_risk FROM alert_call_log"
        ) as cur:
            rows = {r[0]: r[1:] for r in await cur.fetchall()}

        assert rows["RevivalPostHoldBlowoff"][0] == 0
        assert rows["RevivalPostHoldBlowoff"][1] == "extension_risk_too_high"
        assert rows["RevivalPostHoldBlowoff"][3] > 80.0

        assert rows["RevivalSub10kAccel"][0] == 1
        assert rows["RevivalSub10kAccel"][2] > 80.9  # Would have been blocked by 1D max score
        assert 65.0 < rows["RevivalSub10kAccel"][3] <= 80.0

        # Subsequent poll within cooldown must NOT re-arm or dispatch the rejected blowoff
        fired_again = await watcher.poll_once(now_ts=t0 + 60.0)
        assert fired_again == 0
        assert watcher._ring["RevivalPostHoldBlowoff"].armed_at_ts == 0.0

        # Disabling sniper_max_extension_risk (0.0) cleanly disables the post-hold extension ceiling
        cfg_disabled = cfg.model_copy(update={"sniper_max_extension_risk": 0.0})
        watcher_disabled = RevivalWatcher(cfg_disabled, store, jup, be, rpc, cat, on_alert=on_alert)
        disabled_arm = replace(blowoff_arm, mint="RevivalExtDisabled", symbol="REXTD")
        disabled_quiet = replace(blowoff_quiet, mint="RevivalExtDisabled", symbol="REXTD")
        await watcher_disabled.enroll_candidate(
            disabled_quiet, age_minutes=600.0, is_proactive_dormant=True, now_ts=t0 + 100.0
        )
        watcher_disabled._ring["RevivalExtDisabled"].silence_verified = True
        watcher_disabled._ring["RevivalExtDisabled"].silence_minutes = 300.0
        watcher_disabled._ring["RevivalExtDisabled"].entry_mcap = 6000.0
        await watcher_disabled.enroll_candidate(
            disabled_arm, age_minutes=600.0, now_ts=t0 + 101.0
        )
        assert watcher_disabled._ring["RevivalExtDisabled"].armed_at_ts == t0 + 101.0

        disabled_post = replace(blowoff_post, mint="RevivalExtDisabled", symbol="REXTD")

        async def fake_mints_disabled(_m: list[str]) -> dict[str, TokenSnapshot]:
            return {"RevivalExtDisabled": disabled_post}

        jup.get_by_mints = fake_mints_disabled  # type: ignore[method-assign]
        assert await watcher_disabled.poll_once(now_ts=t0 + 152.0) == 1
        assert "RevivalExtDisabled" in dispatched
    finally:
        await jup.close()
        await be.close()
        await rpc.close()
        await store.close()


@pytest.mark.asyncio
async def test_2d_post_hold_coiled_blocks_extreme_blowoff_and_passes_healthy_continuation(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "post_hold_coiled_2d.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        coiled_mode=True,
        sniper_mode=True,
        sniper_2d_scoring_enabled=True,
        sniper_max_extension_risk=65.0,
        sniper_confirm_hold_seconds=45.0,
        sniper_max_score_cooldown_sec=1800.0,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    t0 = 1_852_000_000.0
    dispatched: list[str] = []
    tape_calls: list[str] = []

    async def on_alert(wc: WatchedCandidate, _s: TokenSnapshot, _bd) -> bool:
        dispatched.append(wc.mint)
        return True

    async def fake_swaps(
        mint: str, limit: int = 50, offset: int = 0
    ) -> tuple[list[SwapEvent], bool]:
        tape_calls.append(mint)
        return [
            SwapEvent(f"{mint}_c_{i}", t0 + 40.0 + i, 260.0, "buy", f"CoiledBuyer_{i}", 0.0000255)
            for i in range(12)
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]
    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    try:
        # 1) Coiled extreme blowoff: arms cleanly at $14k (entry $12k, ext_risk < 65),
        #    then spikes to $28k / +88% 5m / +110% 1h (ext_risk > 75) during 45s hold -> MUST reject!
        coiled_blowoff_arm = TokenSnapshot(
            mint="CoiledPostHoldBlowoff",
            symbol="CBLOW",
            name="Coiled Blowoff",
            mcap=14000.0,
            liquidity=6500.0,
            usd_price=0.000014,
            created_at_ts=t0 - 12 * 3600.0,
            launchpad="pump.fun",
            holder_count=120,
            top_holders_pct=24.0,
            vol_5m=2200.0,
            buy_vol_5m=1850.0,
            sell_vol_5m=350.0,
            vol_1h=4800.0,
            buy_vol_1h=3800.0,
            sell_vol_1h=1000.0,
            vol_24h=8000.0,
            num_organic_buyers_5m=12,
            num_organic_buyers_1h=18,
            price_change_5m=18.0,
            price_change_1h=25.0,
        )
        watcher._ring["CoiledPostHoldBlowoff"] = WatchedCandidate(
            mint="CoiledPostHoldBlowoff",
            symbol="CBLOW",
            name="Coiled Blowoff",
            age_minutes=720.0,
            enrolled_at=t0 - 600.0,
            expires_at=t0 + 3600.0,
            entry_mcap=12000.0,
            silence_minutes=0.0,
            source_tag="coiled_sweep",
            coiled_candidate=True,
            accum_verified=True,
            accum_tape_wallets=14,
            accum_retention_ratio=0.82,
            initial_holders=105,
            initial_top_holders_pct=23.5,
        )
        assert await watcher._evaluate_coiled_breakout(
            watcher._ring["CoiledPostHoldBlowoff"], coiled_blowoff_arm, t0
        ) is False
        assert watcher._ring["CoiledPostHoldBlowoff"].armed_at_ts == t0
        assert watcher._ring["CoiledPostHoldBlowoff"].armed_lane == "coiled_breakout"

        # 2) Healthy coiled continuation: arms cleanly at $16k (entry $14k, ext_risk < 65),
        #    continues to $25.5k / +65% 5m / +70% 1h (65 < ext_risk <= 75) -> MUST PASS!
        coiled_healthy_arm = TokenSnapshot(
            mint="CoiledHealthyHold",
            symbol="CHOLD",
            name="Coiled Healthy",
            mcap=16000.0,
            liquidity=7000.0,
            usd_price=0.000016,
            created_at_ts=t0 - 12 * 3600.0,
            launchpad="pump.fun",
            holder_count=130,
            top_holders_pct=24.0,
            vol_5m=2300.0,
            buy_vol_5m=1920.0,
            sell_vol_5m=380.0,
            vol_1h=5200.0,
            buy_vol_1h=4100.0,
            sell_vol_1h=1100.0,
            vol_24h=9000.0,
            num_organic_buyers_5m=12,
            num_organic_buyers_1h=19,
            price_change_5m=18.0,
            price_change_1h=24.0,
        )
        watcher._ring["CoiledHealthyHold"] = WatchedCandidate(
            mint="CoiledHealthyHold",
            symbol="CHOLD",
            name="Coiled Healthy",
            age_minutes=720.0,
            enrolled_at=t0 - 600.0,
            expires_at=t0 + 3600.0,
            entry_mcap=14000.0,
            silence_minutes=0.0,
            source_tag="coiled_sweep",
            coiled_candidate=True,
            accum_verified=True,
            accum_tape_wallets=15,
            accum_retention_ratio=0.84,
            initial_holders=110,
            initial_top_holders_pct=23.5,
        )
        assert await watcher._evaluate_coiled_breakout(
            watcher._ring["CoiledHealthyHold"], coiled_healthy_arm, t0 + 1.0
        ) is False
        assert watcher._ring["CoiledHealthyHold"].armed_at_ts == t0 + 1.0

        tape_calls.clear()

        coiled_blowoff_post = replace(
            coiled_blowoff_arm,
            mcap=28000.0,
            usd_price=0.000028,
            holder_count=165,
            vol_5m=6500.0,
            buy_vol_5m=5400.0,
            sell_vol_5m=1100.0,
            vol_1h=9500.0,
            buy_vol_1h=7600.0,
            sell_vol_1h=1900.0,
            num_organic_buyers_5m=18,
            num_organic_buyers_1h=26,
            price_change_5m=88.0,
            price_change_1h=110.0,
        )
        coiled_healthy_post = replace(
            coiled_healthy_arm,
            mcap=25500.0,
            usd_price=0.0000255,
            holder_count=155,
            vol_5m=4600.0,
            buy_vol_5m=3800.0,
            sell_vol_5m=800.0,
            vol_1h=8200.0,
            buy_vol_1h=6500.0,
            sell_vol_1h=1700.0,
            num_organic_buyers_5m=15,
            num_organic_buyers_1h=24,
            price_change_5m=65.0,
            price_change_1h=70.0,
        )

        async def fake_coiled_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
            return {
                "CoiledPostHoldBlowoff": coiled_blowoff_post,
                "CoiledHealthyHold": coiled_healthy_post,
            }

        jup.get_by_mints = fake_coiled_mints  # type: ignore[method-assign]
        fired_coiled = await watcher.poll_once(now_ts=t0 + 50.0)
        assert fired_coiled == 1

        assert dispatched == ["CoiledHealthyHold"]
        assert watcher._ring["CoiledPostHoldBlowoff"].armed_at_ts == 0.0
        assert watcher._ring["CoiledPostHoldBlowoff"].armed_lane == ""
        assert watcher._ring["CoiledPostHoldBlowoff"].hot_until_ts == 0.0
        assert store.is_rejected("CoiledPostHoldBlowoff", t0 + 51.0) is True
        assert "CoiledPostHoldBlowoff" not in tape_calls  # Skipped verify_pre_fire_tape!

        # Follow-up poll within cooldown must NOT re-arm or alert the rejected coiled blowoff
        assert await watcher.poll_once(now_ts=t0 + 60.0) == 0
        assert watcher._ring["CoiledPostHoldBlowoff"].armed_at_ts == 0.0

        assert store._db is not None
        async with store._db.execute(
            "SELECT mint, setup_type, dispatched, suppressed_reason, extension_risk FROM alert_call_log"
        ) as cur:
            rows = {r[0]: r[1:] for r in await cur.fetchall()}

        assert rows["CoiledPostHoldBlowoff"][0] == "coiled_breakout"
        assert rows["CoiledPostHoldBlowoff"][1] == 0
        assert rows["CoiledPostHoldBlowoff"][2] == "extension_risk_too_high"
        assert rows["CoiledPostHoldBlowoff"][3] > 75.0

        assert rows["CoiledHealthyHold"][0] == "coiled_breakout"
        assert rows["CoiledHealthyHold"][1] == 1
        assert 65.0 < rows["CoiledHealthyHold"][3] <= 75.0

        # Disabling sniper_max_extension_risk (0.0) disables the coiled post-hold extension ceiling
        cfg_disabled = cfg.model_copy(update={"sniper_max_extension_risk": 0.0})
        watcher_disabled = RevivalWatcher(cfg_disabled, store, jup, be, rpc, cat, on_alert=on_alert)
        watcher_disabled._ring["CoiledExtDisabled"] = WatchedCandidate(
            mint="CoiledExtDisabled",
            symbol="CEXTD",
            name="Coiled Ext Disabled",
            age_minutes=720.0,
            enrolled_at=t0 - 600.0,
            expires_at=t0 + 3600.0,
            entry_mcap=12000.0,
            silence_minutes=0.0,
            source_tag="coiled_sweep",
            coiled_candidate=True,
            accum_verified=True,
            accum_tape_wallets=14,
            accum_retention_ratio=0.82,
            initial_holders=105,
            initial_top_holders_pct=23.5,
        )
        assert await watcher_disabled._evaluate_coiled_breakout(
            watcher_disabled._ring["CoiledExtDisabled"],
            replace(coiled_blowoff_arm, mint="CoiledExtDisabled", symbol="CEXTD"),
            t0 + 100.0,
        ) is False
        assert watcher_disabled._ring["CoiledExtDisabled"].armed_at_ts == t0 + 100.0

        async def fake_coiled_disabled(_m: list[str]) -> dict[str, TokenSnapshot]:
            return {
                "CoiledExtDisabled": replace(
                    coiled_blowoff_post, mint="CoiledExtDisabled", symbol="CEXTD"
                )
            }

        jup.get_by_mints = fake_coiled_disabled  # type: ignore[method-assign]
        assert await watcher_disabled.poll_once(now_ts=t0 + 150.0) == 1
        assert "CoiledExtDisabled" in dispatched
    finally:
        await jup.close()
        await be.close()
        await rpc.close()
        await store.close()


@pytest.mark.asyncio
async def test_2d_post_hold_midcap_blowoffs_exact_boundaries_persistence_and_early_fire(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "post_hold_adv_2d.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        coiled_mode=True,
        sniper_mode=True,
        sniper_2d_scoring_enabled=True,
        sniper_max_extension_risk=65.0,
        sniper_confirm_hold_seconds=45.0,
        sniper_max_score_cooldown_sec=1800.0,
        adaptive_hold_enabled=True,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    t0 = 1_855_000_000.0
    dispatched: list[str] = []
    tape_calls: list[str] = []

    async def on_alert(wc: WatchedCandidate, _s: TokenSnapshot, _bd) -> bool:
        dispatched.append(wc.mint)
        return True

    async def fake_swaps(
        mint: str, limit: int = 50, offset: int = 0
    ) -> tuple[list[SwapEvent], bool]:
        tape_calls.append(mint)
        return [
            SwapEvent(f"{mint}_s_{i}", t0 + 40.0 + i, 240.0, "buy", f"Buyer_{i}", 0.0000135)
            for i in range(12)
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    async def _noop_async(_evt: object) -> None:
        return None

    pump_stream = PumpPortalStream(
        on_launch=_noop_async,
        on_trade=_noop_async,
        on_migration=_noop_async,
    )
    pump_stream._ws_connected = True
    pump_stream._trade_stream_healthy = True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=on_alert, pump_stream=pump_stream
    )

    try:
        base_rev = TokenSnapshot(
            mint="BaseRev",
            symbol="BASE",
            name="Base Revival",
            mcap=9500.0,
            liquidity=5500.0,
            usd_price=0.0000095,
            created_at_ts=t0 - 10 * 3600.0,
            launchpad="pump.fun",
            holder_count=150,
            top_holders_pct=24.0,
            vol_5m=1600.0,
            buy_vol_5m=1450.0,
            sell_vol_5m=150.0,
            vol_1h=1600.0,
            vol_24h=1600.0,
            num_organic_buyers_5m=10,
            price_change_5m=42.0,
            price_change_1h=45.0,
        )

        async def _enroll_and_arm(
            mint: str, sym: str, entry_mc: float, arm_snap: TokenSnapshot, ts: float
        ) -> None:
            quiet = replace(
                arm_snap,
                mint=mint,
                symbol=sym,
                mcap=entry_mc,
                usd_price=entry_mc / 1e9,
                vol_5m=0.0,
                buy_vol_5m=0.0,
                sell_vol_5m=0.0,
                num_organic_buyers_5m=0,
                price_change_5m=0.0,
                price_change_1h=0.0,
            )
            await watcher.enroll_candidate(
                quiet, age_minutes=600.0, is_proactive_dormant=True, now_ts=ts
            )
            watcher._ring[mint].silence_verified = True
            watcher._ring[mint].silence_minutes = 300.0
            watcher._ring[mint].entry_mcap = entry_mc
            await watcher.enroll_candidate(
                replace(arm_snap, mint=mint, symbol=sym), age_minutes=600.0, now_ts=ts + 1.0
            )
            assert watcher._ring[mint].armed_at_ts == ts + 1.0

        # 1) Mid-cap ceiling blowoff ($9.5k -> $14.4k, hold=1.52x <= 1.60, ext_risk=100.0) -> MUST REJECT!
        await _enroll_and_arm("MidBlow95", "MB95", 7000.0, base_rev, t0)
        # 2) Mid-cap creep blowoff ($10.5k -> $14.2k, hold=1.35x <= 1.60, ext_risk=94.4) -> MUST REJECT!
        await _enroll_and_arm(
            "MidCreep105",
            "MC105",
            7500.0,
            replace(base_rev, mcap=10500.0, usd_price=0.0000105, price_change_5m=38.0, price_change_1h=40.0),
            t0 + 2.0,
        )
        # 3) Healthy mid-cap continuation ($10.5k -> $13.5k, +50% 5m, ext_risk <= 80.0) -> MUST PASS!
        await _enroll_and_arm(
            "MidHealthy105",
            "MH105",
            8500.0,
            replace(base_rev, mcap=10500.0, usd_price=0.0000105, price_change_5m=35.0, price_change_1h=38.0),
            t0 + 4.0,
        )
        # 4) Exact revival boundary: extension_risk == 80.0 (PASS) vs 80.1 (REJECT) at $13.5k (> 0.80 * $14.5k)
        #    Use arm price_change_5m=35% (9500/1.35 = 7037 > 7000) so dormant entry_mcap stays exact at $7,000.
        rev_bound_arm = replace(base_rev, price_change_5m=35.0, price_change_1h=35.0)
        await _enroll_and_arm("RevBound800", "RB800", 7000.0, rev_bound_arm, t0 + 6.0)
        await _enroll_and_arm("RevBound801", "RB801", 7000.0, rev_bound_arm, t0 + 8.0)

        # 5) Exact coiled boundary: extension_risk == 75.0 (PASS) vs 75.1 (REJECT) at $26.0k
        #    Use arm price_change_5m=14% (16000/1.14 = 14035 > 14000) so box entry_mcap stays exact at $14,000.
        coiled_arm_base = TokenSnapshot(
            mint="CoiledBound",
            symbol="CB",
            name="Coiled Boundary",
            mcap=16000.0,
            liquidity=7000.0,
            usd_price=0.000016,
            created_at_ts=t0 - 12 * 3600.0,
            launchpad="pump.fun",
            holder_count=155,
            top_holders_pct=24.0,
            vol_5m=2300.0,
            buy_vol_5m=1920.0,
            sell_vol_5m=380.0,
            vol_1h=5200.0,
            buy_vol_1h=4100.0,
            sell_vol_1h=1100.0,
            vol_24h=9000.0,
            num_organic_buyers_5m=15,
            num_organic_buyers_1h=24,
            price_change_5m=14.0,
            price_change_1h=20.0,
        )
        for cmint, csym, cts in [
            ("CoiledBound750", "CB750", t0 + 10.0),
            ("CoiledBound751", "CB751", t0 + 11.0),
        ]:
            watcher._ring[cmint] = WatchedCandidate(
                mint=cmint,
                symbol=csym,
                name="Coiled Boundary",
                age_minutes=720.0,
                enrolled_at=t0 - 600.0,
                expires_at=t0 + 3600.0,
                entry_mcap=14000.0,
                silence_minutes=0.0,
                source_tag="coiled_sweep",
                coiled_candidate=True,
                accum_verified=True,
                accum_tape_wallets=15,
                accum_retention_ratio=0.84,
                initial_holders=110,
                initial_top_holders_pct=23.5,
            )
            assert await watcher._evaluate_coiled_breakout(
                watcher._ring[cmint], replace(coiled_arm_base, mint=cmint, symbol=csym), cts
            ) is False
            assert watcher._ring[cmint].armed_at_ts == cts

        tape_calls.clear()

        post_snaps = {
            "MidBlow95": replace(
                base_rev,
                mint="MidBlow95",
                symbol="MB95",
                mcap=14400.0,
                usd_price=0.0000144,
                vol_5m=3500.0,
                buy_vol_5m=3150.0,
                sell_vol_5m=350.0,
                vol_1h=3500.0,
                vol_24h=3500.0,
                num_organic_buyers_5m=14,
                price_change_5m=125.0,
                price_change_1h=130.0,
            ),
            "MidCreep105": replace(
                base_rev,
                mint="MidCreep105",
                symbol="MC105",
                mcap=14200.0,
                usd_price=0.0000142,
                vol_5m=2900.0,
                buy_vol_5m=2600.0,
                sell_vol_5m=300.0,
                vol_1h=2900.0,
                vol_24h=2900.0,
                num_organic_buyers_5m=13,
                price_change_5m=98.0,
                price_change_1h=120.0,
            ),
            "MidHealthy105": replace(
                base_rev,
                mint="MidHealthy105",
                symbol="MH105",
                mcap=13500.0,
                usd_price=0.0000135,
                vol_5m=2300.0,
                buy_vol_5m=2050.0,
                sell_vol_5m=250.0,
                vol_1h=2300.0,
                vol_24h=2300.0,
                num_organic_buyers_5m=12,
                price_change_5m=50.0,
                price_change_1h=50.0,
            ),
            "RevBound800": replace(
                base_rev,
                mint="RevBound800",
                symbol="RB800",
                mcap=13500.0,
                usd_price=0.0000135,
                vol_5m=2200.0,
                buy_vol_5m=1950.0,
                sell_vol_5m=250.0,
                vol_1h=2200.0,
                vol_24h=2200.0,
                num_organic_buyers_5m=10,
                price_change_5m=93.0,  # Exact extension_risk == 80.0
                price_change_1h=93.0,
            ),
            "RevBound801": replace(
                base_rev,
                mint="RevBound801",
                symbol="RB801",
                mcap=13500.0,
                usd_price=0.0000135,
                vol_5m=2200.0,
                buy_vol_5m=1950.0,
                sell_vol_5m=250.0,
                vol_1h=2200.0,
                vol_24h=2200.0,
                num_organic_buyers_5m=10,
                price_change_5m=93.1,  # Exact extension_risk == 80.1
                price_change_1h=93.1,
            ),
            "CoiledBound750": replace(
                coiled_arm_base,
                mint="CoiledBound750",
                symbol="CB750",
                mcap=26000.0,
                usd_price=0.000026,
                vol_5m=4600.0,
                buy_vol_5m=3800.0,
                sell_vol_5m=800.0,
                vol_1h=8200.0,
                buy_vol_1h=6500.0,
                sell_vol_1h=1700.0,
                price_change_5m=69.4,  # Exact extension_risk == 75.0
                price_change_1h=74.4,
            ),
            "CoiledBound751": replace(
                coiled_arm_base,
                mint="CoiledBound751",
                symbol="CB751",
                mcap=26000.0,
                usd_price=0.000026,
                vol_5m=4600.0,
                buy_vol_5m=3800.0,
                sell_vol_5m=800.0,
                vol_1h=8200.0,
                buy_vol_1h=6500.0,
                sell_vol_1h=1700.0,
                price_change_5m=69.5,  # Exact extension_risk == 75.1
                price_change_1h=74.5,
            ),
        }

        async def fake_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
            return post_snaps

        jup.get_by_mints = fake_mints  # type: ignore[method-assign]
        fired = await watcher.poll_once(now_ts=t0 + 60.0)
        assert fired == 3
        assert set(dispatched) == {"MidHealthy105", "RevBound800", "CoiledBound750"}

        for rejected_mint in ("MidBlow95", "MidCreep105", "RevBound801", "CoiledBound751"):
            assert rejected_mint not in dispatched
            assert rejected_mint not in tape_calls
            assert watcher._ring[rejected_mint].armed_at_ts == 0.0
            assert watcher._ring[rejected_mint].hot_until_ts == 0.0
            assert store.is_rejected(rejected_mint, t0 + 61.0) is True
            # Verify SQLite watched_candidates.hot_until_ts is persisted as 0.0 (no DB state drift)
            assert store._db is not None
            async with store._db.execute(
                "SELECT hot_until_ts FROM watched_candidates WHERE mint = ?",
                (rejected_mint,),
            ) as cur:
                db_row = await cur.fetchone()
            assert db_row is not None and db_row[0] == 0.0

        assert store._db is not None
        async with store._db.execute(
            "SELECT mint, dispatched, suppressed_reason, extension_risk FROM alert_call_log"
        ) as cur:
            log_rows = {r[0]: r[1:] for r in await cur.fetchall()}

        assert log_rows["MidBlow95"] == (0, "extension_risk_too_high", 100.0)
        assert log_rows["MidCreep105"][0:2] == (0, "extension_risk_too_high")
        assert log_rows["MidCreep105"][2] > 80.0
        assert log_rows["RevBound800"] == (1, "", 80.0)
        assert log_rows["RevBound801"] == (0, "extension_risk_too_high", 80.1)
        assert log_rows["CoiledBound750"] == (1, "", 75.0)
        assert log_rows["CoiledBound751"] == (0, "extension_risk_too_high", 75.1)

        # 6) Adaptive early_fire=True interacting with post-hold extension_risk_too_high:
        #    Arms at $5.5k, PumpPortal WS delivers 3 fresh buyers (+3 SOL net) at +20s (< 45s hold),
        #    while price blows vertically to $9.6k (+74.5% in-hold, +120% 5m, ext_risk > 80) ->
        #    MUST reject, disarm, unsubscribe WS trade stream, persist hot_until_ts=0, and skip tape!
        early_arm = replace(
            base_rev,
            mint="EarlyFireBlowoff",
            symbol="EFBLOW",
            mcap=5500.0,
            usd_price=0.0000055,
            price_change_5m=35.0,
            price_change_1h=35.0,
        )
        await _enroll_and_arm("EarlyFireBlowoff", "EFBLOW", 4200.0, early_arm, t0 + 100.0)
        assert "EarlyFireBlowoff" in pump_stream.active_trade_subscriptions
        for idx in range(3):
            await watcher.handle_live_trade(
                LiveTradeEvent(
                    "EarlyFireBlowoff",
                    f"WsBuyer_{idx}",
                    "buy",
                    1.0,
                    500.0,
                    48.0 + idx,
                    f"ws_sig_{idx}",
                    t0 + 105.0 + idx,
                )
            )
        tape_calls.clear()
        early_post = replace(
            early_arm,
            mcap=9600.0,  # <= $10k (eligible for early_fire) & 1.745x > 1.60x hold expansion!
            usd_price=0.0000096,
            vol_5m=3100.0,
            buy_vol_5m=2850.0,
            sell_vol_5m=250.0,
            vol_1h=3100.0,
            vol_24h=3100.0,
            num_organic_buyers_5m=13,
            price_change_5m=120.0,
            price_change_1h=120.0,
        )

        async def fake_early_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
            return {"EarlyFireBlowoff": early_post}

        jup.get_by_mints = fake_early_mints  # type: ignore[method-assign]
        fired_early = await watcher.poll_once(now_ts=t0 + 121.0)  # Only 20s held (< 45s!)
        assert fired_early == 0
        assert "EarlyFireBlowoff" not in dispatched
        assert "EarlyFireBlowoff" not in tape_calls
        assert "EarlyFireBlowoff" not in pump_stream.active_trade_subscriptions
        assert watcher._ring["EarlyFireBlowoff"].armed_at_ts == 0.0
        assert watcher._ring["EarlyFireBlowoff"].hot_until_ts == 0.0
        assert store.is_rejected("EarlyFireBlowoff", t0 + 122.0) is True
        async with store._db.execute(
            "SELECT dispatched, suppressed_reason, extension_risk FROM alert_call_log WHERE mint = ?",
            ("EarlyFireBlowoff",),
        ) as cur:
            ef_row = await cur.fetchone()
        assert ef_row is not None and ef_row[0] == 0 and ef_row[1] == "extension_risk_too_high"
        assert ef_row[2] > 80.0
    finally:
        await jup.close()
        await be.close()
        await rpc.close()
        await store.close()
