from __future__ import annotations

import json
import httpx
import pytest
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.clients.wallet_tracker import (
    DEFAULT_TRACKED_CLUSTER,
    TrackedWalletChecker,
    _TOKEN_2022_PROGRAM,
    derive_ata_address,
    parse_extra_tracked_wallets,
)
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.state import StateStore
from src.telegram import TelegramNotifier
from src.watcher import RevivalWatcher


YMB_MINT = "2TKDNLwVTbhVVy7jCvSDz6ic4REAqQshZ9n9ZTxmpump"
CATGPT_MINT = "CNohWHNTurS7PpB55czspwUJfpk9yy92uf1wXdweEGg9"
CLEAN_MINT = "51SfaAyrYaR8FpibXT4TXtxEpnZSNoDwYVRojtKupump"
MAIN_WALLET = "cKJyinejPEiUSM7hGM3Cx7qGuMXPWAqpkasxgG5rmJo"
SIDE_1 = "Dvybwf2ENTBxpsPC5sVH4gP8A53czAwMfevGhgap7PnL"
SIDE_2 = "3nmwZNiKausGCPaTDELWcfzB1q8xTmYqtFiDfrRKSb84"
SIDE_3 = "sULg4a7iA9xYMfpwLCCfzF8Pg92N4usJ4C2GkWksqYA"
SIDE_4 = "GWTcHgvRAdSzn23nwaSj1UgP3kiu8KAhm8zsHG91hw8P"


def _make_snap(mint: str = YMB_MINT, mcap: float = 14499.0, usd_price: float = 0.0000145) -> TokenSnapshot:
    return TokenSnapshot(
        mint=mint,
        symbol="YMB",
        name="You Missed Bitches",
        mcap=mcap,
        liquidity=6358.0,
        usd_price=usd_price,
        holder_count=3145,
        buy_vol_5m=1415.0,
        sell_vol_5m=189.0,
        num_organic_buyers_5m=8,
        num_net_buyers_5m=8,
        price_change_5m=32.7,
        top_holders_pct=25.2,
        dev_balance_pct=0.0,
    )


def _make_wc(mint: str = YMB_MINT) -> WatchedCandidate:
    return WatchedCandidate(
        mint=mint,
        symbol="YMB",
        name="You Missed Bitches",
        age_minutes=43000.0,
        enrolled_at=1700000000.0,
        expires_at=1700028800.0,
        entry_mcap=10922.0,
        silence_minutes=85.0,
    )


def test_default_cluster_and_pda_safety() -> None:
    assert len(DEFAULT_TRACKED_CLUSTER) == 7
    assert DEFAULT_TRACKED_CLUSTER[0].address == MAIN_WALLET
    assert DEFAULT_TRACKED_CLUSTER[0].is_main is True

    t22_ata = derive_ata_address(MAIN_WALLET, YMB_MINT, _TOKEN_2022_PROGRAM)
    assert t22_ata is not None and len(t22_ata) >= 32
    assert derive_ata_address(MAIN_WALLET, "FakeTestMint123", _TOKEN_2022_PROGRAM) is None

    extras = parse_extra_tracked_wallets(f"WhaleA:{MAIN_WALLET}, InvalidKey")
    assert len(extras) == 1
    assert extras[0].label == "WhaleA"


@pytest.mark.asyncio
async def test_bundler_warning_banner_on_raw_verified_and_residual_alerts() -> None:
    wanted_amounts = {
        derive_ata_address(MAIN_WALLET, YMB_MINT, _TOKEN_2022_PROGRAM): 11_400_000.0,
        derive_ata_address(SIDE_1, YMB_MINT, _TOKEN_2022_PROGRAM): 10_600_000.0,
        derive_ata_address(SIDE_2, YMB_MINT, _TOKEN_2022_PROGRAM): 7_400_000.0,
        derive_ata_address(SIDE_3, YMB_MINT, _TOKEN_2022_PROGRAM): 3_500_000.0,
        derive_ata_address(SIDE_4, YMB_MINT, _TOKEN_2022_PROGRAM): 11_300_000.0,
    }

    sent_messages: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if "api.telegram.org" in str(request.url):
            body = json.loads(request.content.decode("utf-8"))
            sent_messages.append(body["text"])
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

        rpc_req = json.loads(request.content.decode("utf-8"))
        method = rpc_req["method"]
        if method == "getMultipleAccounts":
            pubkeys = rpc_req["params"][0]
            out_vals = []
            for pk in pubkeys:
                amt = wanted_amounts.get(pk)
                if amt is not None:
                    out_vals.append(
                        {"data": {"parsed": {"info": {"tokenAmount": {"uiAmount": amt, "decimals": 6}}}}}
                    )
                else:
                    out_vals.append(None)
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": out_vals}})
        if method == "getTokenSupply":
            return httpx.Response(
                200,
                json={"jsonrpc": "2.0", "id": 1, "result": {"value": {"uiAmount": 1_000_000_000.0}}},
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        gate = AsyncRateGate(max_concurrency=4, max_rps=50.0)
        tracker = TrackedWalletChecker(
            rpc_url=SecretStr("https://rpc.example.invalid/v2/test"),
            rate_gate=gate,
            http_client=client,
        )
        notifier = TelegramNotifier(
            bot_token=SecretStr("123456:TEST_TOKEN_PLACEHOLDER"),
            chat_id="-100111222333",
            http_client=client,
            wallet_tracker=tracker,
        )

        # Raw zero-bid [NEW PUMP VERIFIED] alert stays untouched and stamps explicit BUNDLER WARNING
        snap_zero_px = _make_snap(usd_price=0.0, mcap=20000.0)
        ok = await notifier.send_pump_verified_info(
            snap=snap_zero_px,
            verified_at_ts=1700000050.0,
            pump_ath_mcap=2_780_000.0,
            age_minutes=43000.0,
            now_ts=1700000060.0,
        )
        assert ok is True
        assert len(sent_messages) == 1
        assert "[NEW PUMP VERIFIED]" in sent_messages[0]
        assert "BUNDLER WARNING" in sent_messages[0]
        assert "AVOID" in sent_messages[0]
        assert "<b>4.42% supply</b> ($884)" in sent_messages[0]
        assert "Main 1.14%" in sent_messages[0]
        assert "(+2 more)" in sent_messages[0]


@pytest.mark.asyncio
async def test_dust_airdrop_ignored_and_tape_exit_flagged_and_rpc_error_safe() -> None:
    dust_ata = derive_ata_address(MAIN_WALLET, YMB_MINT, _TOKEN_2022_PROGRAM)
    mode = {"state": "dust"}
    sent_messages: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if "api.telegram.org" in str(request.url):
            body = json.loads(request.content.decode("utf-8"))
            sent_messages.append(body["text"])
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 2}})

        if mode["state"] == "rpc_down":
            return httpx.Response(503)

        rpc_req = json.loads(request.content.decode("utf-8"))
        if rpc_req["method"] == "getMultipleAccounts":
            pubkeys = rpc_req["params"][0]
            out_vals = []
            for pk in pubkeys:
                if mode["state"] == "dust" and pk == dust_ata:
                    out_vals.append(
                        {"data": {"parsed": {"info": {"tokenAmount": {"uiAmount": 390.0, "decimals": 6}}}}}
                    )
                else:
                    out_vals.append(None)
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": out_vals}})
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": {"uiAmount": 1e9}}})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        gate = AsyncRateGate(max_concurrency=4, max_rps=50.0)
        tracker = TrackedWalletChecker(
            rpc_url=SecretStr("https://rpc.example.invalid/v2/test"),
            rate_gate=gate,
            http_client=client,
        )
        notifier = TelegramNotifier(
            bot_token=SecretStr("123456:TEST_TOKEN_PLACEHOLDER"),
            chat_id="-100111222333",
            http_client=client,
            wallet_tracker=tracker,
        )

        snap = _make_snap()
        presence_dust = await tracker.check_mint(YMB_MINT, snap)
        assert presence_dust.is_present is False

        mode["state"] = "empty"
        tracker.record_recent_swaps(
            YMB_MINT,
            [
                SwapEvent(tx_hash="tx1", timestamp=100.0, volume_usd=392.0, side="buy", owner=MAIN_WALLET),
                SwapEvent(tx_hash="tx2", timestamp=120.0, volume_usd=469.0, side="sell", owner=SIDE_2),
            ],
        )
        ok = await notifier.send_pump_verified_info(
            snap=snap,
            verified_at_ts=1700000050.0,
            pump_ath_mcap=1_200_000.0,
            age_minutes=500.0,
            now_ts=1700000055.0,
        )
        assert ok is True
        assert "Dumped/Exited on tape ($392 buy / $469 sell via Main, Side #2)" in sent_messages[-1]

        mode["state"] = "rpc_down"
        ok_outage = await notifier.send_pump_verified_info(
            snap=_make_snap(mint=CLEAN_MINT),
            verified_at_ts=1700000050.0,
            pump_ath_mcap=2_500_000.0,
            age_minutes=500.0,
            now_ts=1700000055.0,
        )
        assert ok_outage is True
        assert "BUNDLER WARNING" not in sent_messages[-1]


@pytest.mark.asyncio
async def test_watcher_blocks_ymb_bundler_cluster_across_revival_and_coiled_gates(tmp_path) -> None:
    now_ts = 1795364760.0
    rpc_holdings: dict[str, float] = {}
    mock_swaps: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "birdeye.so/defi/txs/token" in url_str:
            return httpx.Response(200, json={"success": True, "data": {"items": mock_swaps}})
        if "rpc.example.invalid" in url_str:
            rpc_req = json.loads(request.content.decode("utf-8"))
            if rpc_req["method"] == "getMultipleAccounts":
                pubkeys = rpc_req["params"][0]
                out_vals = [
                    {"data": {"parsed": {"info": {"tokenAmount": {"uiAmount": rpc_holdings[pk], "decimals": 6}}}}}
                    if pk in rpc_holdings
                    else None
                    for pk in pubkeys
                ]
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": out_vals}})
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": {"uiAmount": 1e9}}})
        return httpx.Response(200, json=[])

    store = StateStore(tmp_path / "test.sqlite")
    await store.open()
    try:
        cfg = ScannerConfig(
            birdeye_api_key=SecretStr("be_test_placeholder"),
            alchemy_rpc_url=SecretStr("https://rpc.example.invalid/v2/test"),
        )
        gate = AsyncRateGate(max_concurrency=4, max_rps=100.0)
        gov = BirdeyeCuGovernor(store)
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            jup = JupiterClient(SecretStr(""), gate, http_client=client)
            be = BirdeyeClient(cfg.birdeye_api_key, gate, gov, http_client=client)
            rpc = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=client)
            tracker = TrackedWalletChecker(cfg.alchemy_rpc_url, gate, http_client=client)
            catalyst = CatalystDetector(cfg, store, on_keyword_burst=lambda k, c: None)

            async def _noop_alert(*_a, **_kw) -> bool:
                return True

            watcher = RevivalWatcher(
                config=cfg,
                store=store,
                jupiter=jup,
                birdeye=be,
                rpc_fallback=rpc,
                catalyst_detector=catalyst,
                on_alert=_noop_alert,
                dex_http_client=client,
                wallet_tracker=tracker,
            )

            def _be_tx(owner: str, side: str, usd: float, ts: float, px: float = 0.0000145) -> dict:
                return {
                    "txHash": f"sig_{owner[:6]}_{ts}",
                    "blockUnixTime": ts,
                    "side": side,
                    "owner": owner,
                    "volumeUSD": usd,
                    "tokenPrice": px,
                }

            # 1) Buyer counter strips Main + Side #1..#4 (8 apparent buyers -> only 3 organic!)
            mock_swaps[:] = [
                _be_tx(MAIN_WALLET, "buy", 350.0, now_ts - 60),
                _be_tx(SIDE_1, "buy", 250.0, now_ts - 55),
                _be_tx(SIDE_2, "buy", 150.0, now_ts - 50),
                _be_tx(SIDE_3, "buy", 65.0, now_ts - 45),
                _be_tx(SIDE_4, "buy", 100.0, now_ts - 40),
                _be_tx("OutsideBuyer1111111111111111111111111111111", "buy", 120.0, now_ts - 35),
                _be_tx("OutsideBuyer2222222222222222222222222222222", "buy", 110.0, now_ts - 30),
                _be_tx("OutsideBuyer3333333333333333333333333333333", "buy", 90.0, now_ts - 25),
            ]
            snap_ymb = _make_snap()
            cnt, ok = await watcher.count_recent_unique_buyers(snap_ymb, now_ts)
            assert ok is True
            assert cnt == 3  # All 5 cluster wallets stripped!

            # 2) Pre-fire tape blocks YMB multi-wallet bundle immediately ("tracked_cluster_bundle")
            rej_multi = await watcher.verify_pre_fire_tape(snap_ymb, now_ts, armed_mcap=14000.0)
            assert rej_multi == "tracked_cluster_bundle"

            # 3) Single wallet (Main only) pumping $915 of $1,415 5m vol -> stripped outside vol $500 < $1,200!
            mock_swaps[:] = [
                _be_tx(MAIN_WALLET, "buy", 915.0, now_ts - 40),
                _be_tx("OutsideBuyer1111111111111111111111111111111", "buy", 250.0, now_ts - 30),
                _be_tx("OutsideBuyer2222222222222222222222222222222", "buy", 250.0, now_ts - 20),
            ]
            rej_vol = await watcher.verify_pre_fire_tape(snap_ymb, now_ts, armed_mcap=14000.0)
            assert rej_vol == "tracked_cluster_inflated_vol"

            # 4) Old pre-bundled >=1.0% supply overhang (like CATGPT 2.15%) blocked on-chain even with clean recent tape!
            mock_swaps[:] = [
                _be_tx(f"CleanBuyer{i:02d}111111111111111111111111111111", "buy", 180.0, now_ts - 10 * i)
                for i in range(1, 9)
            ]
            cat_ata = derive_ata_address(MAIN_WALLET, CATGPT_MINT, _TOKEN_2022_PROGRAM)
            assert cat_ata is not None
            rpc_holdings[cat_ata] = 21_500_000.0  # 2.15% supply overhang
            snap_cat = _make_snap(mint=CATGPT_MINT, mcap=21364.0, usd_price=0.000021364)
            rej_overhang = await watcher.verify_pre_fire_tape(snap_cat, now_ts, armed_mcap=20000.0)
            assert rej_overhang == "tracked_cluster_bundle"

            # 5) Clean organic token with 0 bundler holdings & 0 bundler swaps passes cleanly!
            rpc_holdings.clear()
            snap_clean = _make_snap(mint=CLEAN_MINT, mcap=15000.0, usd_price=0.000015)
            rej_clean = await watcher.verify_pre_fire_tape(snap_clean, now_ts, armed_mcap=14000.0)
            assert rej_clean is None
    finally:
        await store.close()


async def test_sqlite_tracked_wallets_hydration_and_cluster_main_resolution(tmp_path) -> None:
    store = StateStore(tmp_path / "kintsugi_wallets.sqlite")
    await store.open()
    hub = "5JKuCasyk9JbMrf6mRynr5XQXX9CVQQ3yv6MGDCsRJvJ"
    side = "9fD5QExCqsHEQk4HqedVwijvH7SepUqBX3NcyJUosBZu"
    mint = "FsWNydU7kMn9T8qanzGgxvtRVEcQSrfDbjVsxskdoXzu"
    try:
        await store.upsert_tracked_wallet(
            address=hub,
            label="Split Hub",
            cluster_id="fsw_split_5JKu",
            is_main=True,
            source_mint=mint,
            reason="4-wallet transfer split",
        )
        await store.upsert_tracked_wallet(
            address=side,
            label="Split #1",
            cluster_id="fsw_split_5JKu",
            is_main=False,
            source_mint=mint,
            reason="SOL-funded & token-transferred from Split Hub",
        )

        side_ata = derive_ata_address(side, mint, _TOKEN_2022_PROGRAM)
        assert side_ata is not None

        def handler(req: httpx.Request) -> httpx.Response:
            body = json.loads(req.content.decode())
            if body.get("method") == "getMultipleAccounts":
                keys = body["params"][0]
                vals = []
                for k in keys:
                    if k == side_ata:
                        vals.append(
                            {"data": {"parsed": {"info": {"tokenAmount": {"uiAmount": 24_400_000.0}}}}}
                        )
                    else:
                        vals.append(None)
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": vals}})
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": None})

        gate = AsyncRateGate(4, 50.0)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            tracker = TrackedWalletChecker(
                SecretStr("https://rpc.example.test/v2/fake-key"),
                gate,
                http_client=client,
            )
            count = await tracker.hydrate_from_store(store)
            assert count == 9  # 7 default + 2 newly added
            assert hub in tracker.addresses
            assert side in tracker.addresses

            snap = _make_snap(mint=mint, mcap=3640.0, usd_price=0.00000364)
            presence = await tracker.check_mint(mint, snap)
            assert presence.is_present is True
            assert presence.is_bundled_overhang is True
            assert presence.main_address == hub
            assert len(presence.holders) == 1
            assert presence.holders[0].label == "Split #1"
            assert round(presence.total_pct_supply, 2) == 2.44
    finally:
        await store.close()
