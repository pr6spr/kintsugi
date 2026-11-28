from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import httpx
from pydantic import SecretStr
import pytest

from src.clients.robinhood_rpc import (
    ROBINHOOD_NVDA,
    ROBINHOOD_USDG,
    ROBINHOOD_WETH,
    TOPIC_SWAP_V2,
    TOPIC_SWAP_V3,
    TOPIC_SWAP_V4,
    TOPIC_TRANSFER,
    RobinhoodRpcClient,
    decode_swap_pool_deltas,
    is_excluded_robinhood_base,
)
from src.clients.robinhood_safety import PROBE_EOA, RobinhoodSafetyInspector
from src.config import ScannerConfig
from src.models import TokenSnapshot
from src.rate_limit import AsyncRateGate
from src.robinhood_watcher import RobinhoodWatcher
from src.state import StateStore
from src.telegram import TelegramNotifier


def _u256_hex(val: int) -> str:
    return hex(val & ((1 << 256) - 1))[2:].rjust(64, "0")


def _s256_hex(val: int) -> str:
    if val < 0:
        val = (1 << 256) + val
    return _u256_hex(val)


def test_swap_delta_normalization_across_v2_v3_and_v4() -> None:
    # V2: user sends 100 token1 in, receives 5000 token0 out -> (-5000, +100)
    v2_data = "0x" + _u256_hex(0) + _u256_hex(100) + _u256_hex(5000) + _u256_hex(0)
    assert decode_swap_pool_deltas(TOPIC_SWAP_V2, v2_data) == (-5000, 100)

    # V3: pool delta directly (-5000, +100)
    v3_data = "0x" + _s256_hex(-5000) + _s256_hex(100) + _u256_hex(0)
    assert decode_swap_pool_deltas(TOPIC_SWAP_V3, v3_data) == (-5000, 100)

    # V4: caller BalanceDelta (+5000 received by caller, -100 paid by caller) -> pool delta (-5000, +100)
    v4_data = "0x" + _s256_hex(5000) + _s256_hex(-100) + _u256_hex(0)
    assert decode_swap_pool_deltas(TOPIC_SWAP_V4, v4_data) == (-5000, 100)

    # Excluded base checks
    assert is_excluded_robinhood_base(ROBINHOOD_NVDA, "NVDA") is True
    assert is_excluded_robinhood_base("0x1111111111111111111111111111111111111111", "SPY") is True
    assert is_excluded_robinhood_base(ROBINHOOD_USDG, "USDG") is True
    assert is_excluded_robinhood_base(ROBINHOOD_WETH, "WETH") is True
    assert is_excluded_robinhood_base("0xa974cd98418ec26698d7767aa8ae0e76aa3b7777", "GPURR") is False


@pytest.mark.asyncio
async def test_robinhood_safety_inspector_blocks_honeypots_and_over_5pct_tax_and_passes_3pct() -> None:
    clean_tok = "0x1111111111111111111111111111111111111111"
    tax3_tok = "0x3333333333333333333333333333333333333333"
    tax10_tok = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    honey_tok = "0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
    router_addr = "0x6131b5fae19ea4f9d964eac0408e4408b66337b5"

    probe_in = RobinhoodSafetyInspector.PROBE_ETH_WEI  # 2e15 wei
    expected_tokens = 1_000_000 * 10**18
    sell_amt = (expected_tokens * 80) // 100

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "aggregator-api.kyberswap.com" in url:
            if "/routes" in url:
                tok_in = request.url.params.get("tokenIn", "").lower()
                tok_out = request.url.params.get("tokenOut", "").lower()
                if tok_in.startswith("0xeeee"):
                    return httpx.Response(
                        200,
                        json={
                            "data": {
                                "routeSummary": {
                                    "tokenIn": tok_in,
                                    "tokenOut": tok_out,
                                    "amountIn": str(probe_in),
                                    "amountInUsd": "5.0",
                                    "amountOut": str(expected_tokens),
                                }
                            }
                        },
                    )
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            "routeSummary": {
                                "tokenIn": tok_in,
                                "tokenOut": tok_out,
                                "amountIn": str(sell_amt),
                                "amountOut": str((probe_in * 79) // 100),
                            }
                        }
                    },
                )
            if "/route/build" in url:
                body = json.loads(request.content.decode("utf-8"))
                rs = body["routeSummary"]
                # Embed target token in calldata so our mock eth_simulateV1 knows which scenario to simulate
                target = (
                    rs["tokenOut"].lower()
                    if rs["tokenIn"].lower().startswith("0xeeee")
                    else rs["tokenIn"].lower()
                )
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            "routerAddress": router_addr,
                            "data": "0xabcdef00" + target.removeprefix("0x"),
                        }
                    },
                )

        # Robinhood RPC mock
        body = json.loads(request.content.decode("utf-8"))
        if isinstance(body, list):
            # Ownership batch: renounced (0x0) + non-proxy (0x0)
            return httpx.Response(
                200,
                json=[
                    {"id": 1, "result": "0x" + "0" * 64},
                    {"id": 2, "result": "0x" + "0" * 64},
                    {"id": 3, "result": "0x" + "0" * 64},
                ],
            )
        if body.get("method") == "eth_simulateV1":
            calls = body["params"][0]["blockStateCalls"][0]["calls"]
            target = "0x" + calls[0]["data"][10:50].lower()
            probe_topic = "0x" + PROBE_EOA.removeprefix("0x").rjust(64, "0")
            if target == honey_tok:
                return httpx.Response(
                    200,
                    json={
                        "result": [
                            {
                                "calls": [
                                    {"status": "0x1", "logs": []},
                                    {"status": "0x1", "logs": []},
                                    {"status": "0x0", "error": {"message": "execution reverted"}},
                                ]
                            }
                        ]
                    },
                )
            if target == clean_tok:
                actual_bought = expected_tokens
                # 0% tax, ~1.2% round-trip LP fee -> 80% bag returns 0.80 * 0.988 * probe_in
                eth_ret = int(probe_in * 0.80 * 0.988)
            elif target == tax3_tok:
                actual_bought = int(expected_tokens * 0.97)  # 3% buy tax
                # Selling `sell_amt` (80% of expected = 82.47% of actual_bought) with 3% sell tax + 1.2% LP fee
                eth_ret = int(probe_in * (sell_amt / expected_tokens) * 0.97 * 0.988)
            else:
                # 10% buy tax + 10% sell tax -> ~19% round-trip tax (> 5% cap!)
                actual_bought = int(expected_tokens * 0.90)
                eth_ret = int(probe_in * (sell_amt / expected_tokens) * 0.90 * 0.988)

            return httpx.Response(
                200,
                json={
                    "result": [
                        {
                            "calls": [
                                {
                                    "status": "0x1",
                                    "logs": [
                                        {
                                            "address": target,
                                            "topics": [
                                                TOPIC_TRANSFER,
                                                "0x" + "1" * 64,
                                                probe_topic,
                                            ],
                                            "data": "0x" + _u256_hex(actual_bought),
                                        }
                                    ],
                                },
                                {"status": "0x1", "logs": []},
                                {"status": "0x1", "returnData": "0x" + _u256_hex(eth_ret)},
                            ]
                        }
                    ]
                },
            )
        return httpx.Response(200, json={"result": None})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        gate = AsyncRateGate(3, 50.0)
        inspector = RobinhoodSafetyInspector(
            rpc_url="https://rpc.mainnet.chain.robinhood.com",
            rpc_gate=gate,
            max_tax_bps=500,
            http_client=http,
        )

        r_clean = await inspector.audit_token(clean_tok, liquidity_usd=8000.0)
        assert r_clean.passed is True
        assert r_clean.buy_tax_pct <= 0.5 and r_clean.sell_tax_pct <= 0.5

        r_3pct = await inspector.audit_token(tax3_tok, liquidity_usd=8000.0)
        assert r_3pct.passed is True
        assert 2.0 <= r_3pct.buy_tax_pct <= 4.0
        assert "Owner Renounced" in r_3pct.format_audit_html("uniswap-v4")

        r_10pct = await inspector.audit_token(tax10_tok, liquidity_usd=8000.0)
        assert r_10pct.passed is False
        assert r_10pct.reason == "high_swap_tax"

        r_honey = await inspector.audit_token(honey_tok, liquidity_usd=8000.0)
        assert r_honey.passed is False
        assert r_honey.reason == "evm_honeypot"


@pytest.mark.asyncio
async def test_robinhood_end_to_end_filters_slop_and_dispatches_hood_revival_to_venerable_and_raijin(
    tmp_path: Path,
) -> None:
    now = 1_795_560_000.0
    db_path = tmp_path / "kintsugi_hood_e2e.sqlite"
    cfg = ScannerConfig(
        db_path=db_path,
        robinhood_mode=True,
        robinhood_min_token_age_minutes=90.0,
        robinhood_min_mcap_usd=4000.0,
        robinhood_max_mcap_usd=30000.0,
        robinhood_armed_max_mcap_usd=42000.0,
        robinhood_min_liquidity_usd=1500.0,
        sniper_confirm_hold_seconds=45.0,
    )
    store = StateStore(db_path)
    await store.open()

    # Candidate 1 (VALID >=90m, $11.5k FDV, UniV4 USDG meme pool with vol1h=null on DexScreener!)
    hood_meme = "0x2222222222222222222222222222222222222222"  # < ROBINHOOD_USDG (0x5fc5...) -> base is token0!
    v4_pool_id = "0x" + "ab" * 32
    # Candidate 2 (FRESH SLOP: 15 minutes old -> MUST REJECT)
    fresh_slop = "0x3333333333333333333333333333333333333333"
    # Candidate 3 (OVER $30K CAP: $48,000 FDV -> MUST REJECT)
    over_cap = "0x4444444444444444444444444444444444444444"
    # Candidate 4 (THIN LP TRAP: $400 liquidity -> MUST REJECT)
    thin_lp = "0x5555555555555555555555555555555555555555"

    latest_blk = 122_600_000
    cur_mcap = 11_500.0

    # Build 7 distinct EOA buyers swapping 200 USDG each ($1,400 5m buy vol, 0 sells, after 3h silence!)
    buyer_eoas = [f"0x{(i + 10):040x}" for i in range(7)]
    swap_logs = []
    for idx, eoa in enumerate(buyer_eoas):
        # base is token0 (< USDG): user buys 10M tokens (pool_delta0 = -10M => v4 BalanceDelta0 = +10M),
        # pays 200 USDG (200 * 10^6 raw => pool_delta1 = +200e6 => v4 BalanceDelta1 = -200e6)
        b_amt = 10_000_000 * 10**18
        q_amt = 200 * 10**6
        data_hex = "0x" + _s256_hex(b_amt) + _s256_hex(-q_amt) + _u256_hex(0)
        swap_logs.append(
            {
                "address": "0x8366a39cc670b4001a1121b8f6a443a643e40951",
                "topics": [
                    TOPIC_SWAP_V4,
                    v4_pool_id,
                    "0x" + eoa.removeprefix("0x").rjust(64, "0"),
                ],
                "data": data_hex,
                "blockNumber": hex(latest_blk - 40 + idx * 4),
                "transactionHash": f"0x{(idx + 100):064x}",
            }
        )

    tg_posts: list[dict[str, Any]] = []
    prewarm_posts: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host or ""
        path = request.url.path

        if host == "api.telegram.org":
            tg_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 777}})

        if host == "127.0.0.1" and path == "/v1/prewarm":
            prewarm_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(202, json={"ok": True})

        if "dexscreener.com" in host:
            pairs = [
                {
                    "chainId": "robinhood",
                    "dexId": "uniswap",
                    "labels": ["v4"],
                    "pairAddress": v4_pool_id,
                    "baseToken": {"address": hood_meme, "symbol": "SHERIFF", "name": "Robin Sheriff"},
                    "quoteToken": {"address": ROBINHOOD_USDG, "symbol": "USDG", "name": "Global Dollar"},
                    "priceUsd": f"{cur_mcap / 1_000_000_000:.10f}",
                    "fdv": cur_mcap,
                    "liquidity": {"usd": 6400.0},
                    "pairCreatedAt": int((now - 320.0 * 60.0) * 1000),  # 320m old (>= 90m)
                    "volume": {"m5": None, "h1": None},  # UniV4 DexScreener blind spot!
                    "priceChange": {"m5": 38.5, "h1": 38.5},
                },
                {
                    "chainId": "robinhood",
                    "dexId": "uniswap",
                    "pairAddress": "0x" + "cd" * 20,
                    "baseToken": {"address": fresh_slop, "symbol": "SLOP", "name": "New Slop"},
                    "quoteToken": {"address": ROBINHOOD_WETH, "symbol": "WETH"},
                    "priceUsd": "0.00001",
                    "fdv": 10000.0,
                    "liquidity": {"usd": 5000.0},
                    "pairCreatedAt": int((now - 15.0 * 60.0) * 1000),  # 15m old -> REJECT!
                },
                {
                    "chainId": "robinhood",
                    "dexId": "uniswap",
                    "pairAddress": "0x" + "ef" * 20,
                    "baseToken": {"address": over_cap, "symbol": "BIG", "name": "Over 30k"},
                    "quoteToken": {"address": ROBINHOOD_WETH, "symbol": "WETH"},
                    "priceUsd": "0.000048",
                    "fdv": 48000.0,  # > $30k -> REJECT!
                    "liquidity": {"usd": 12000.0},
                    "pairCreatedAt": int((now - 400.0 * 60.0) * 1000),
                },
                {
                    "chainId": "robinhood",
                    "dexId": "uniswap",
                    "pairAddress": "0x" + "12" * 20,
                    "baseToken": {"address": thin_lp, "symbol": "DUST", "name": "Thin LP"},
                    "quoteToken": {"address": ROBINHOOD_WETH, "symbol": "WETH"},
                    "priceUsd": "0.000008",
                    "fdv": 8000.0,
                    "liquidity": {"usd": 400.0},  # < $1,500 -> REJECT!
                    "pairCreatedAt": int((now - 400.0 * 60.0) * 1000),
                },
                {
                    "chainId": "robinhood",
                    "dexId": "uniswap",
                    "pairAddress": "0x" + "99" * 20,
                    "baseToken": {"address": ROBINHOOD_NVDA, "symbol": "NVDA", "name": "NVIDIA"},
                    "quoteToken": {"address": ROBINHOOD_USDG, "symbol": "USDG"},
                    "priceUsd": "142.0",
                    "fdv": 20000.0,
                    "liquidity": {"usd": 9000.0},
                    "pairCreatedAt": int((now - 900.0 * 60.0) * 1000),
                },
            ]
            if "/token-profiles/" in path or "/token-boosts/" in path:
                return httpx.Response(200, json=[])
            if "/tokens/v1/robinhood/" in path:
                return httpx.Response(200, json=pairs[:1])
            if "/pairs/robinhood/" in path:
                return httpx.Response(200, json={"pairs": pairs[:1]})
            return httpx.Response(200, json=pairs)

        if "kyberswap.com" in host:
            probe_in = RobinhoodSafetyInspector.PROBE_ETH_WEI
            exp_out = 500_000 * 10**18
            if "/routes" in path:
                return httpx.Response(
                    200,
                    json={
                        "data": {
                            "routeSummary": {
                                "amountIn": str(probe_in),
                                "amountInUsd": "5.0",
                                "amountOut": str(exp_out),
                            }
                        }
                    },
                )
            return httpx.Response(
                200,
                json={
                    "data": {
                        "routerAddress": "0x6131b5fae19ea4f9d964eac0408e4408b66337b5",
                        "data": "0x12345678",
                    }
                },
            )

        # Robinhood RPC handler
        body = json.loads(request.content.decode("utf-8"))
        flap_clone_code = (
            "0x363d3d373d3d3d363d73"
            "7777c8743c88b3aff3cf262135bef2c8b2e83333"
            "5af43d82803e903d91602b57fd5bf3"
        )
        if isinstance(body, list):
            res_batch = []
            for item in body:
                m = item.get("method")
                if m == "eth_getTransactionByHash":
                    txh = item["params"][0]
                    idx = int(txh, 16) - 100
                    eoa = buyer_eoas[idx] if 0 <= idx < len(buyer_eoas) else buyer_eoas[0]
                    res_batch.append({"id": item["id"], "result": {"from": eoa}})
                elif m == "eth_getCode":
                    res_batch.append({"id": item["id"], "result": flap_clone_code})
                elif m == "eth_call":
                    call_data = str((item["params"][0] or {}).get("data") or "")
                    if call_data.startswith("0x18160ddd"):  # totalSupply() -> 1B * 1e18
                        res_batch.append(
                            {"id": item["id"], "result": "0x" + _u256_hex(1_000_000_000 * 10**18)}
                        )
                    elif call_data.startswith("0x313ce567"):  # decimals() -> 18
                        res_batch.append({"id": item["id"], "result": "0x" + _u256_hex(18)})
                    else:  # owner() / getOwner() -> renounced 0x0
                        res_batch.append({"id": item["id"], "result": "0x" + "0" * 64})
                else:
                    res_batch.append({"id": item["id"], "result": "0x" + "0" * 64})
            return httpx.Response(200, json=res_batch)

        method = body.get("method")
        if method == "eth_blockNumber":
            return httpx.Response(200, json={"result": hex(latest_blk)})
        if method == "eth_call":
            # decimals() -> 18
            return httpx.Response(200, json={"result": "0x" + _u256_hex(18)})
        if method == "eth_getLogs":
            return httpx.Response(200, json={"result": swap_logs})
        if method == "eth_simulateV1":
            probe_in = RobinhoodSafetyInspector.PROBE_ETH_WEI
            exp_out = 500_000 * 10**18
            eth_ret = int(probe_in * 0.80 * 0.988)
            probe_topic = "0x" + PROBE_EOA.removeprefix("0x").rjust(64, "0")
            return httpx.Response(
                200,
                json={
                    "result": [
                        {
                            "calls": [
                                {
                                    "status": "0x1",
                                    "logs": [
                                        {
                                            "address": hood_meme,
                                            "topics": [
                                                TOPIC_TRANSFER,
                                                "0x" + "1" * 64,
                                                probe_topic,
                                            ],
                                            "data": "0x" + _u256_hex(exp_out),
                                        }
                                    ],
                                },
                                {"status": "0x1", "logs": []},
                                {"status": "0x1", "returnData": "0x" + _u256_hex(eth_ret)},
                            ]
                        }
                    ]
                },
            )
        return httpx.Response(200, json={"result": None})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        gate = AsyncRateGate(4, 50.0)
        rh_rpc = RobinhoodRpcClient(
            rpc_url="https://rpc.mainnet.chain.robinhood.com",
            rpc_gate=gate,
            dex_gate=gate,
            store=store,
            http_client=http,
        )
        rh_safety = RobinhoodSafetyInspector(
            rpc_url="https://rpc.mainnet.chain.robinhood.com",
            rpc_gate=gate,
            max_tax_bps=500,
            http_client=http,
        )
        notifier = TelegramNotifier(
            bot_token=SecretStr("dummy_token"),
            chat_id="-1001111111",
            bridge_chat_id="-1009999999",
            hopper_bot_username="iradei_bot",
            prewarm_url="http://127.0.0.1:43119/v1/prewarm",
            prewarm_token=SecretStr("local-secret"),
            http_client=http,
        )
        watcher = RobinhoodWatcher(
            config=cfg,
            store=store,
            rpc=rh_rpc,
            safety=rh_safety,
            on_alert=lambda wc, snap, bd, evm_html: notifier.send_revival_alert(
                wc, snap, bd, evm_audit_html=evm_html
            ),
        )

        # Step 1: Stream V4 swaps (populating $1,400 5m buy vol despite DexScreener vol=null) + run sweep
        await rh_rpc.poll_recent_swaps(now_ts=now)
        enrolled = await watcher.run_discovery_sweep_once(now_ts=now)
        # ONLY `SHERIFF` (hood_meme) passes (`SLOP` <90m, `BIG` >$30k, `DUST` <$1.5k liq, `NVDA` stock excluded!)
        assert enrolled == 1
        assert list(watcher._ring.keys()) == [hood_meme]
        wc = watcher._ring[hood_meme]
        assert wc.armed_lane == "hood_revival"
        assert tg_posts == []  # Holding 45s before firing!

        # Step 2: Advance +47s with strong hold retention ($11.5k -> $12.2k, <= $30k)
        cur_mcap = 12_200.0
        fired = await watcher.poll_once(now_ts=now + 47.0)
        assert fired == 1
        assert len(tg_posts) == 1
        assert tg_posts[0]["chat_id"] == "-1009999999"
        assert "reply_markup" not in tg_posts[0]  # Auto-forwards into VENERABLE! to trigger TokenScan!
        card_txt = tg_posts[0]["text"]
        assert "🪶 KINTSUGI · [HOOD REVIVAL] $SHERIFF" in card_txt
        assert f"<code>{hood_meme}</code>" in card_txt
        assert f"https://dexscreener.com/robinhood/{hood_meme}" in card_txt
        assert f"https://t.me/iradei_bot?start=scr_{hood_meme}" in card_txt
        assert "Owner Renounced" in card_txt

        # Raijin prewarm fired with chain="robinhood" and real ticker SHERIFF!
        assert len(prewarm_posts) == 1
        assert prewarm_posts[0]["chain"] == "robinhood"
        assert prewarm_posts[0]["symbol"] == "SHERIFF"
        assert prewarm_posts[0]["mint"] == hood_meme

        # SQLite alert_call_log recorded chain='robinhood'
        assert store._db is not None
        async with store._db.execute(
            "SELECT symbol, setup_type, chain, dispatched FROM alert_call_log WHERE mint = ?",
            (hood_meme,),
        ) as cur:
            row = await cur.fetchone()
            assert row is not None
            assert (row[0], row[1], row[2], int(row[3])) == (
                "SHERIFF",
                "hood_revival",
                "robinhood",
                1,
            )

    await store.close()


@pytest.mark.asyncio
async def test_robinhood_launchpad_only_blocks_zzec_manual_rugs_and_scrubs_legacy_watches(
    tmp_path: Path,
) -> None:
    now = 1_795_565_000.0
    db_path = tmp_path / "hood_launchpad_only.sqlite"
    cfg = ScannerConfig(db_path=db_path, robinhood_mode=True, robinhood_launchpad_only=True)
    assert cfg.robinhood_launchpad_only is True

    store = StateStore(db_path)
    await store.open()

    zzec = "0x1955d3b7ee8291dfbc8188e73409a42654913a25"  # 7.97 supply + EOA owner
    manual_eoa_tok = "0x6666666666666666666666666666666666666666"  # 1B supply, raw EOA deploy (tx.to=None)
    seo_scam_tok = "0xae2df3c1749daee721c1bfcbbfdde5d61ae7cb99"  # >80-char SEO ticker-stuffed scam
    new_fac_tok = "0x7777777777777777777777777777777777771234"  # Brand-new launchpad factory (tx.to & mint_to are contracts)
    fac_contract = "0x9999999999999999999999999999999999999999"
    vault_contract = "0x8888888888888888888888888888888888888888"
    deployer_eoa = "0x1234567890123456789012345678901234567890"

    custom_code = "0x6080604052348015600e575f80fd5b506040516020806101008339810160405250f3fe" + ("5b00" * 30)

    def rpc_single(method: str, params: list[Any]) -> Any:
        if method == "eth_blockNumber":
            return hex(122_600_000)
        if method == "eth_getBlockByNumber":
            return {"number": hex(122_600_000), "timestamp": hex(int(now))}
        if method == "eth_getCode":
            target = str(params[0]).lower()
            if target in (fac_contract, vault_contract, manual_eoa_tok, new_fac_tok, zzec):
                return custom_code
            return "0x"  # EOAs return empty code!
        if method == "eth_call":
            target = str((params[0] or {}).get("to") or "").lower()
            data = str((params[0] or {}).get("data") or "")
            if data.startswith("0x313ce567"):
                return "0x" + _u256_hex(18)
            if data.startswith("0x18160ddd"):
                if target == zzec:
                    return "0x" + _u256_hex(int(7.97 * 10**18))
                return "0x" + _u256_hex(1_000_000_000 * 10**18)
            if data.startswith("0x8da5cb5b"):
                if target == zzec:
                    return "0x" + deployer_eoa.removeprefix("0x").rjust(64, "0")
                return "0x" + "0" * 64
            return "0x" + "0" * 64
        if method == "eth_getStorageAt":
            return "0x" + "0" * 64
        if method == "eth_getLogs":
            f_obj = params[0] or {}
            addr = str(f_obj.get("address") or "").lower()
            if addr == manual_eoa_tok:
                return [
                    {
                        "address": manual_eoa_tok,
                        "transactionHash": "0x" + "aa" * 32,
                        "topics": [
                            TOPIC_TRANSFER,
                            "0x" + "0" * 64,
                            "0x" + deployer_eoa.removeprefix("0x").rjust(64, "0"),
                        ],
                    }
                ]
            if addr == new_fac_tok:
                return [
                    {
                        "address": new_fac_tok,
                        "transactionHash": "0x" + "bb" * 32,
                        "topics": [
                            TOPIC_TRANSFER,
                            "0x" + "0" * 64,
                            "0x" + vault_contract.removeprefix("0x").rjust(64, "0"),
                        ],
                    }
                ]
            return []
        if method == "eth_getTransactionByHash":
            txh = str(params[0]).lower()
            if txh == "0x" + "aa" * 32:
                return {"from": deployer_eoa, "to": None, "input": "0x60806040"}
            return {"from": deployer_eoa, "to": fac_contract, "input": "0xf85f8e41"}
        if method == "eth_getTransactionReceipt":
            txh = str(params[0]).lower()
            if txh == "0x" + "aa" * 32:
                return {"logs": [{"address": manual_eoa_tok}]}
            return {
                "logs": [
                    {"address": new_fac_tok},
                    {"address": fac_contract},
                    {"address": vault_contract},
                ]
            }
        return None

    def handler(request: httpx.Request) -> httpx.Response:
        if "dexscreener.com" in (request.url.host or ""):
            return httpx.Response(200, json=[])
        body = json.loads(request.content.decode("utf-8"))
        if isinstance(body, list):
            return httpx.Response(
                200,
                json=[
                    {"id": it["id"], "result": rpc_single(it["method"], it.get("params") or [])}
                    for it in body
                ],
            )
        return httpx.Response(
            200, json={"id": 1, "result": rpc_single(body["method"], body.get("params") or [])}
        )

    # Pre-seed legacy `zZEC` and `SEOSCAM` rows in SQLite to prove automatic hydration & poll scrubbing!
    from src.models import WatchedCandidate

    for bad_mint, bad_sym, bad_name in [
        (zzec, "zZEC", "Zeal Wrapped Zcash v2"),
        (seo_scam_tok, "BTCETHUSDT", "A" * 200),
    ]:
        await store.upsert_robinhood_watched_candidate(
            WatchedCandidate(
                mint=bad_mint,
                symbol=bad_sym,
                name=bad_name,
                age_minutes=1000.0,
                created_at_ts=now - 60000.0,
                enrolled_at=now - 100.0,
                expires_at=now + 10000.0,
                entry_mcap=5780.0,
                silence_minutes=120.0,
                hot_until_ts=now + 600.0,
                chain="robinhood",
                dex_id="uniswap-v4",
            )
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        gate = AsyncRateGate(4, 50.0)
        rh_rpc = RobinhoodRpcClient(
            rpc_url="https://rpc.mainnet.chain.robinhood.com",
            rpc_gate=gate,
            dex_gate=gate,
            store=store,
            http_client=http,
        )
        rh_safety = RobinhoodSafetyInspector(
            rpc_url="https://rpc.mainnet.chain.robinhood.com",
            rpc_gate=gate,
            max_tax_bps=500,
            http_client=http,
        )

        async def noop_alert(*_args: Any, **_kwargs: Any) -> bool:
            return True

        watcher = RobinhoodWatcher(cfg, store, rh_rpc, rh_safety, on_alert=noop_alert)

        # `SEOSCAM` (>80 char name) evicted immediately during `hydrate_from_store()`, leaving only `zZEC`
        hydrated = await watcher.hydrate_from_store(now_ts=now)
        assert hydrated == 1
        assert seo_scam_tok not in watcher._ring

        # First `poll_once()` scrubs `zZEC` (`non_launchpad_supply`: 7.97 < 1,000,000) & bans it for 24h!
        await watcher.poll_once(now_ts=now + 1.0)
        assert zzec not in watcher._ring
        assert store.is_rejected(f"robinhood:{zzec}", now + 2.0) is True

        # Manual EOA deploy (`tx.to = None`) is rejected from enrolling
        snap_manual = TokenSnapshot(
            mint=manual_eoa_tok,
            symbol="MANUALRUG",
            name="Manual Rug",
            mcap=9000.0,
            liquidity=3500.0,
            usd_price=0.000009,
            created_at_ts=now - 7200.0,
            vol_5m=300.0,
            buy_vol_5m=300.0,
            vol_1h=300.0,
        )
        assert await watcher.enroll_candidate(snap_manual, now_ts=now + 3.0) is False
        assert manual_eoa_tok not in watcher._ring
        assert store.is_rejected(f"robinhood:{manual_eoa_tok}", now + 4.0) is True

        # Brand-new Launchpad Factory (`tx.to` & `mint_to` are contracts, `mint_to != tx.from`) PASSES & enrolls!
        snap_lp = TokenSnapshot(
            mint=new_fac_tok,
            symbol="LEGITLP",
            name="Legit Launchpad Meme",
            mcap=8500.0,
            liquidity=4200.0,
            usd_price=0.0000085,
            created_at_ts=now - 7200.0,
            vol_5m=250.0,
            buy_vol_5m=250.0,
            vol_1h=250.0,
        )
        assert await watcher.enroll_candidate(snap_lp, now_ts=now + 5.0) is True
        assert list(watcher._ring.keys()) == [new_fac_tok]

    await store.close()
