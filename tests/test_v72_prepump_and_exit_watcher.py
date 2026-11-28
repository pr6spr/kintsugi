from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import httpx
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.alpha_stream import (
    SPL_TOKEN_PROGRAM_ID,
    AlphaWalletStream,
    derive_alchemy_wss_url,
)
from src.clients.birdeye import BirdeyeClient
from src.clients.ignition_exit_watcher import IgnitionExitWatcher
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import WSOL_MINT, SolanaRpcFallback
from src.clients.wallet_intelligence import KNOWN_CEX_FUNDERS, WalletIntelligenceEngine
from src.clients.wallet_tracker import (
    _SPL_TOKEN_PROGRAM,
    _TOKEN_2022_PROGRAM,
    b58encode,
    derive_ata_address,
)
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.telegram import TelegramNotifier, build_alert_html, build_dump_warning_html
from src.watcher import RevivalWatcher


def _pubkey(seed: int) -> str:
    raw = bytes([(seed + i * 7) % 256 for i in range(32)])
    if raw[0] == 0:
        raw = bytes([1]) + raw[1:]
    return b58encode(raw)


def _jup_token_payload(
    mint: str,
    symbol: str,
    name: str,
    *,
    mcap: float,
    liquidity: float = 8000.0,
    created_at_iso: str = "2026-11-20T00:00:00Z",
    holders: int = 85,
    top_holders_pct: float = 22.0,
    buy_vol_5m: float = 350.0,
    sell_vol_5m: float = 50.0,
    launchpad: str = "pump.fun",
    graduated_pool: str | None = None,
) -> dict[str, Any]:
    return {
        "id": mint,
        "symbol": symbol,
        "name": name,
        "mcap": mcap,
        "liquidity": liquidity,
        "usdPrice": mcap / 1_000_000_000.0,
        "holderCount": holders,
        "launchpad": launchpad,
        "graduatedPool": graduated_pool,
        "firstPool": {"id": _pubkey(99), "createdAt": created_at_iso},
        "stats5m": {
            "buyVolume": buy_vol_5m,
            "sellVolume": sell_vol_5m,
            "numBuys": 6,
            "numSells": 1,
            "numOrganicBuyers": 3,
            "numNetBuyers": 3,
            "priceChange": 12.0,
        },
        "stats1h": {
            "buyVolume": buy_vol_5m,
            "sellVolume": sell_vol_5m,
            "numBuys": 6,
            "numSells": 1,
            "numOrganicBuyers": 3,
            "numNetBuyers": 3,
            "priceChange": 12.0,
        },
        "stats6h": {"buyVolume": buy_vol_5m, "sellVolume": sell_vol_5m},
        "stats24h": {"buyVolume": buy_vol_5m, "sellVolume": sell_vol_5m},
        "audit": {
            "mintAuthorityDisabled": True,
            "freezeAuthorityDisabled": True,
            "topHoldersPercentage": top_holders_pct,
            "devBalancePercentage": 1.5,
            "devMints": 0,
        },
    }


def _json_parsed_ata_account(ui_amount: float) -> dict[str, Any]:
    return {
        "data": {
            "parsed": {
                "info": {
                    "tokenAmount": {
                        "amount": str(int(round(ui_amount * 1_000_000))),
                        "decimals": 6,
                        "uiAmount": ui_amount,
                        "uiAmountString": str(ui_amount),
                    }
                }
            }
        }
    }


def _logs_notification(sub_id: int, sig: str, logs: list[str], err: Any = None) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "method": "logsNotification",
        "params": {
            "subscription": sub_id,
            "result": {
                "context": {"slot": 310_000_000},
                "value": {
                    "signature": sig,
                    "err": err,
                    "logs": logs,
                },
            },
        },
    }


@pytest.mark.asyncio
async def test_alpha_stream_parsing_hot_watch_convergence_and_sybil_protection(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "v72_alpha.sqlite"
    now = 1_796_000_000.0  # 2026-11-29 ~

    alpha_a = _pubkey(11)
    alpha_b = _pubkey(12)
    sybil_1 = _pubkey(21)
    sybil_2 = _pubkey(22)
    cex_w1 = _pubkey(31)
    cex_w2 = _pubkey(32)
    extra_w = _pubkey(41)

    priv_funder = _pubkey(77)
    cex_funder = next(iter(KNOWN_CEX_FUNDERS))

    mint_conv = _pubkey(101)
    mint_sybil = _pubkey(102)
    mint_cex = _pubkey(103)

    cfg = ScannerConfig(
        db_path=db_file,
        alchemy_rpc_url=SecretStr("https://solana-mainnet.g.alchemy.com/v2/test-dummy-key"),
        alpha_wallets_extra=f"Curated:{extra_w}",
        alpha_stream_min_buy_sol=0.15,
        alpha_convergence_min_wallets=2,
        alpha_convergence_window_sec=600.0,
        alpha_convergence_max_mcap_usd=30000.0,
        alpha_convergence_min_holders=25,
        alpha_convergence_max_top_holders_pct=40.0,
    )
    assert (
        derive_alchemy_wss_url(cfg.alchemy_rpc_url)
        == "wss://solana-mainnet.g.alchemy.com/v2/test-dummy-key"
    )
    assert derive_alchemy_wss_url(SecretStr("https://example.com/[REDACTED]")) == ""

    store = StateStore(db_file)
    await store.open()

    # Seed wallet_reputation in SQLite: alpha_a/b, sybil_1/2 (same private funder), cex_w1/2 (Binance)
    await store.upsert_wallet_reputations(
        [
            (alpha_a, "alpha", 8, 0, 4, 2, 86.0, "", now),
            (alpha_b, "alpha", 6, 0, 3, 1, 74.0, "", now),
            (sybil_1, "alpha", 5, 0, 2, 0, 62.0, priv_funder, now),
            (sybil_2, "alpha", 5, 0, 2, 0, 61.0, priv_funder, now),
            (cex_w1, "alpha", 5, 0, 2, 0, 60.0, cex_funder, now),
            (cex_w2, "alpha", 5, 0, 2, 0, 59.0, cex_funder, now),
            (_pubkey(90), "serial_scalper", 10, 9, 0, 0, 0.0, "", now),
        ]
    )
    wallet_intel = WalletIntelligenceEngine(store)
    await wallet_intel.hydrate()

    top_alphas = wallet_intel.get_top_alpha_wallets(limit=10)
    assert top_alphas[:2] == [alpha_a, alpha_b]
    assert _pubkey(90) not in top_alphas
    assert wallet_intel.get_funding_root(sybil_1) == priv_funder
    assert wallet_intel.get_funding_root(alpha_a) == ""

    # Prepare mocked RPC getTransaction responses & Jupiter token snapshots
    tx_map: dict[str, dict[str, Any]] = {
        # Dust buy (0.05 SOL < 0.15 SOL) -> ignored
        "sig_dust": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_a}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [5_000_000_000],
                "postBalances": [4_950_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {
                        "owner": alpha_a,
                        "mint": mint_conv,
                        "uiTokenAmount": {"uiAmount": 500_000.0},
                    }
                ],
            },
        },
        # 1st alpha buy: 0.50 native SOL on mint_conv
        "sig_buy_1": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_a}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [5_000_000_000],
                "postBalances": [4_500_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {
                        "owner": alpha_a,
                        "mint": mint_conv,
                        "uiTokenAmount": {"uiAmount": 2_500_000.0},
                    }
                ],
            },
        },
        # 2nd independent alpha buy: 0.80 WSOL (existing WSOL ATA, ~0 native SOL delta) on mint_conv
        "sig_buy_2": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_b}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [2_000_000_000],
                "postBalances": [2_000_000_000 - 5000],
                "preTokenBalances": [
                    {
                        "owner": alpha_b,
                        "mint": WSOL_MINT,
                        "uiTokenAmount": {"uiAmount": 2.0},
                    }
                ],
                "postTokenBalances": [
                    {
                        "owner": alpha_b,
                        "mint": WSOL_MINT,
                        "uiTokenAmount": {"uiAmount": 1.2},
                    },
                    {
                        "owner": alpha_b,
                        "mint": mint_conv,
                        "uiTokenAmount": {"uiAmount": 4_000_000.0},
                    },
                ],
            },
        },
        # Sybil pair (same private funding root) buying mint_sybil
        "sig_syb_1": {
            "transaction": {"message": {"accountKeys": [{"pubkey": sybil_1}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [3_000_000_000],
                "postBalances": [2_500_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {
                        "owner": sybil_1,
                        "mint": mint_sybil,
                        "uiTokenAmount": {"uiAmount": 1_000_000.0},
                    }
                ],
            },
        },
        "sig_syb_2": {
            "transaction": {"message": {"accountKeys": [{"pubkey": sybil_2}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [3_000_000_000],
                "postBalances": [2_400_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {
                        "owner": sybil_2,
                        "mint": mint_sybil,
                        "uiTokenAmount": {"uiAmount": 1_200_000.0},
                    }
                ],
            },
        },
        # CEX pair (both funded by Binance) buying mint_cex -> MUST remain independent & fire!
        "sig_cex_1": {
            "transaction": {"message": {"accountKeys": [{"pubkey": cex_w1}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [3_000_000_000],
                "postBalances": [2_600_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {
                        "owner": cex_w1,
                        "mint": mint_cex,
                        "uiTokenAmount": {"uiAmount": 1_000_000.0},
                    }
                ],
            },
        },
        "sig_cex_2": {
            "transaction": {"message": {"accountKeys": [{"pubkey": cex_w2}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [3_000_000_000],
                "postBalances": [2_300_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {
                        "owner": cex_w2,
                        "mint": mint_cex,
                        "uiTokenAmount": {"uiAmount": 1_500_000.0},
                    }
                ],
            },
        },
    }

    jup_tokens = {
        mint_conv: _jup_token_payload(mint_conv, "ALPH", "Alpha Gem", mcap=8200.0, holders=65),
        mint_sybil: _jup_token_payload(mint_sybil, "SYB", "Sybil Test", mcap=7500.0, holders=50),
        mint_cex: _jup_token_payload(mint_cex, "CEXOK", "Cex Independent", mcap=9000.0, holders=55),
    }

    # Initial SPL ATA balances for IgnitionExitWatcher registration on mint_conv & mint_cex
    ata_balances: dict[str, float] = {}
    for w, m in [(alpha_a, mint_conv), (alpha_b, mint_conv), (cex_w1, mint_cex), (cex_w2, mint_cex)]:
        ata = derive_ata_address(w, m, _SPL_TOKEN_PROGRAM)
        assert ata is not None
        ata_balances[ata] = 2_000_000.0

    rpc_calls: list[str] = []
    tg_posts: list[dict[str, Any]] = []
    prewarm_posts: list[dict[str, Any]] = []

    def transport_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "alchemy.com" in url:
            body = json.loads(request.content.decode("utf-8"))
            method = body["method"]
            rpc_calls.append(method)
            if method == "getTransaction":
                sig = body["params"][0]
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": tx_map.get(sig)})
            if method == "getSignaturesForAddress":
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": []})
            if method == "getMultipleAccounts":
                pubkeys = body["params"][0]
                vals = [
                    _json_parsed_ata_account(ata_balances[pk]) if pk in ata_balances else None
                    for pk in pubkeys
                ]
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": vals}})
        if "api.jup.ag" in url:
            query = str(request.url.params.get("query") or "")
            items = [jup_tokens[m] for m in query.split(",") if m in jup_tokens]
            return httpx.Response(200, json=items)
        if "api.telegram.org" in url:
            tg_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})
        if "127.0.0.1:43119" in url:
            prewarm_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404)

    http = httpx.AsyncClient(transport=httpx.MockTransport(transport_handler))
    gate = AsyncRateGate(8, 100.0)
    rpc = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=http)
    jup = JupiterClient(SecretStr("jup_test"), gate, http_client=http)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http)
    cat = CatalystDetector(cfg, store)

    notifier = TelegramNotifier(
        bot_token=SecretStr("bot_tok"),
        chat_id="-100111",
        bridge_chat_id="-100222",
        summary_chat_id="-100333",
        prewarm_url="http://127.0.0.1:43119/v1/prewarm",
        prewarm_enriched=True,
        http_client=http,
    )

    watcher = RevivalWatcher(
        config=cfg,
        store=store,
        jupiter=jup,
        birdeye=be,
        rpc_fallback=rpc,
        catalyst_detector=cat,
        on_alert=notifier.send_revival_alert,
        wallet_intel=wallet_intel,
    )
    exit_watcher = IgnitionExitWatcher(
        config=cfg,
        rpc=rpc,
        jupiter=jup,
        on_dump_warning=notifier.send_dump_warning,
        store=store,
    )
    stream = AlphaWalletStream(
        config=cfg,
        rpc=rpc,
        jupiter=jup,
        store=store,
        wallet_intel=wallet_intel,
        watcher=watcher,
        on_alpha_alert=notifier.send_revival_alert,
        exit_watcher=exit_watcher,
    )

    # Target wallet resolution merges curated extra wallet + learned SQLite alpha wallets
    targets = stream.resolve_target_wallets()
    assert targets[0] == extra_w
    assert alpha_a in targets and alpha_b in targets

    # Register mock subscription IDs
    stream.register_subscription(1, alpha_a)
    stream.register_subscription(2, alpha_b)
    stream.register_subscription(3, sybil_1)
    stream.register_subscription(4, sybil_2)
    stream.register_subscription(5, cex_w1)
    stream.register_subscription(6, cex_w2)

    spl_logs = [f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]", "Program log: Instruction: Swap"]

    # 1) 0-RPC pre-filter: errored tx & non-token tx must execute ZERO RPC calls
    assert await stream.handle_logs_notification(
        _logs_notification(1, "sig_err", spl_logs, err={"InstructionError": [0, "Custom"]}),
        now_ts=now,
    ) is False
    assert await stream.handle_logs_notification(
        _logs_notification(1, "sig_sys", ["Program 11111111111111111111111111111111 invoke [1]"]),
        now_ts=now,
    ) is False
    assert rpc_calls == []

    # 2) Dust buy (< 0.15 SOL) -> ignored, NOT enrolled
    assert await stream.handle_logs_notification(
        _logs_notification(1, "sig_dust", spl_logs), now_ts=now
    ) is False
    assert mint_conv not in watcher._ring

    # 3) 1st Alpha Buy (0.50 SOL) -> instant 3s Hot Watchlist promotion at 0 Birdeye CUs
    assert await stream.handle_logs_notification(
        _logs_notification(1, "sig_buy_1", spl_logs), now_ts=now + 5.0
    ) is True
    assert mint_conv in watcher._ring
    wc_conv = watcher._ring[mint_conv]
    assert wc_conv.source_tag == "alpha_stream"
    assert wc_conv.alpha_wallet_hits == 1
    assert wc_conv.is_hot(now + 10.0) is True
    assert (await gov.snapshot())["total"] == 0
    assert len(tg_posts) == 0

    # 4) 2nd Independent Alpha Buy (0.80 WSOL) within 10m -> fires 🧠 [ALPHA CONVERGENCE]!
    assert await stream.handle_logs_notification(
        _logs_notification(2, "sig_buy_2", spl_logs), now_ts=now + 60.0
    ) is True
    assert stream.convergence_alerts_count == 1
    assert len(tg_posts) == 2  # bridge full card + summary brief card
    assert "🧠 KINTSUGI · [ALPHA CONVERGENCE] $ALPH" in tg_posts[0]["text"]
    assert "2 Wallets · 1.30 SOL spent" in tg_posts[0]["text"]
    assert f"<code>{mint_conv}</code>" in tg_posts[0]["text"]
    assert "🧠 KINTSUGI · [ALPHA CONVERGENCE] $ALPH" in tg_posts[1]["text"]
    assert len(prewarm_posts) == 1
    assert prewarm_posts[0]["setup_type"] == "alpha_convergence"
    assert prewarm_posts[0]["alpha_wallet_hits"] == 2
    assert prewarm_posts[0]["suggested_size_mult"] == 0.4
    assert set(prewarm_posts[0]["ignition_wallets"]) == {alpha_a, alpha_b}
    # Registered with IgnitionExitWatcher automatically!
    assert exit_watcher.active_count == 1

    # Verify SQLite alert_call_log recorded setup_type = "alpha_convergence" & v7.2
    assert store._db is not None
    async with store._db.execute(
        "SELECT setup_type, score_version, dispatched, conviction_label FROM alert_call_log WHERE mint = ?",
        (mint_conv,),
    ) as cur:
        row = await cur.fetchone()
    assert row == ("alpha_convergence", "v7.2", 1, "ALPHA CONVERGENCE")

    # 5) Anti-Sybil: 2 wallets sharing the same private funding_root MUST NOT trigger convergence!
    prev_tg_cnt = len(tg_posts)
    await stream.handle_logs_notification(_logs_notification(3, "sig_syb_1", spl_logs), now_ts=now + 100.0)
    await stream.handle_logs_notification(_logs_notification(4, "sig_syb_2", spl_logs), now_ts=now + 120.0)
    assert mint_sybil in watcher._ring
    assert stream.convergence_alerts_count == 1
    assert len(tg_posts) == prev_tg_cnt

    # 6) CEX-funded pair (both from Binance hot wallet) MUST remain independent and trigger!
    await stream.handle_logs_notification(_logs_notification(5, "sig_cex_1", spl_logs), now_ts=now + 130.0)
    await stream.handle_logs_notification(_logs_notification(6, "sig_cex_2", spl_logs), now_ts=now + 140.0)
    assert stream.convergence_alerts_count == 2
    assert exit_watcher.active_count == 2

    await http.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_ignition_exit_watcher_dump_warning_and_bridge_truncated_ca(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "v72_exit_watch.sqlite"
    t0 = 1_796_100_000.0

    mint_spl = _pubkey(201)
    mint_t22 = _pubkey(202)
    mint_exp = _pubkey(203)
    w1, w2, w3, w4 = _pubkey(51), _pubkey(52), _pubkey(53), _pubkey(54)

    ata_w1 = derive_ata_address(w1, mint_spl, _SPL_TOKEN_PROGRAM)
    ata_w2 = derive_ata_address(w2, mint_spl, _SPL_TOKEN_PROGRAM)
    ata_w3 = derive_ata_address(w3, mint_spl, _SPL_TOKEN_PROGRAM)
    ata_w4 = derive_ata_address(w4, mint_spl, _SPL_TOKEN_PROGRAM)
    assert all((ata_w1, ata_w2, ata_w3, ata_w4))

    # Token-2022 mint ATAs for combined >=60% single-whale dump test
    t22_w1 = derive_ata_address(w1, mint_t22, _TOKEN_2022_PROGRAM)
    t22_w2 = derive_ata_address(w2, mint_t22, _TOKEN_2022_PROGRAM)
    assert t22_w1 and t22_w2

    exp_w1 = derive_ata_address(w1, mint_exp, _SPL_TOKEN_PROGRAM)
    exp_w2 = derive_ata_address(w2, mint_exp, _SPL_TOKEN_PROGRAM)
    assert exp_w1 and exp_w2

    live_balances: dict[str, float | None] = {
        ata_w1: 1_000_000.0,
        ata_w2: 1_000_000.0,
        ata_w3: 1_000_000.0,
        ata_w4: 1_000_000.0,
        t22_w1: 7_000_000.0,
        t22_w2: 3_000_000.0,
        exp_w1: 500_000.0,
        exp_w2: 500_000.0,
    }
    fail_rpc = False
    rpc_multi_calls = 0
    tg_posts: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal rpc_multi_calls
        url = str(request.url)
        if "alchemy.com" in url:
            if fail_rpc:
                return httpx.Response(503, text="Upstream unavailable")
            body = json.loads(request.content.decode("utf-8"))
            if body["method"] == "getMultipleAccounts":
                rpc_multi_calls += 1
                keys = body["params"][0]
                vals = []
                for k in keys:
                    bal = live_balances.get(k)
                    vals.append(_json_parsed_ata_account(bal) if bal is not None else None)
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": vals}})
        if "api.jup.ag" in url:
            return httpx.Response(
                200,
                json=[
                    _jup_token_payload(mint_spl, "DUMP", "Dump Coin", mcap=9_000.0),
                    _jup_token_payload(mint_t22, "WHAL", "Whale Coin", mcap=7_200.0),
                ],
            )
        if "api.telegram.org" in url:
            tg_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 10}})
        return httpx.Response(404)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    cfg = ScannerConfig(
        db_path=db_file,
        alchemy_rpc_url=SecretStr("https://solana-mainnet.g.alchemy.com/v2/test-dummy-key"),
    )
    store = StateStore(db_file)
    await store.open()
    gate = AsyncRateGate(8, 100.0)
    rpc = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=http)
    jup = JupiterClient(SecretStr("jup_test"), gate, http_client=http)
    notifier = TelegramNotifier(
        bot_token=SecretStr("bot_tok"),
        chat_id="-100111",
        bridge_chat_id="-100222",
        summary_chat_id="-100333",
        hopper_bot_username="iradei_bot",
        http_client=http,
    )
    exit_watcher = IgnitionExitWatcher(
        config=cfg,
        rpc=rpc,
        jupiter=jup,
        on_dump_warning=notifier.send_dump_warning,
        store=store,
    )

    # Register SPL alert with 4 ignition wallets
    ok_reg = await exit_watcher.register_alert(
        mint=mint_spl,
        symbol="DUMP",
        call_mcap_usd=6_000.0,
        ignition_wallets=[w1, w2, w3, w4],
        setup_type="revival",
        now_ts=t0,
    )
    assert ok_reg is True
    assert exit_watcher.active_count == 1

    # Tick 1 (+20s): 1 wallet sells 30% -> NO warning
    live_balances[ata_w1] = 700_000.0
    assert await exit_watcher.poll_once(now_ts=t0 + 20.0) == 0
    assert len(tg_posts) == 0

    # RPC outage safety (+40s): failed RPC call MUST NOT fire false dump warning!
    fail_rpc = True
    assert await exit_watcher.poll_once(now_ts=t0 + 40.0) == 0
    assert len(tg_posts) == 0
    fail_rpc = False

    # Tick 2 (+45s): w1 closes ATA completely (None -> 0.0), w2 transfers out 60% (400k left)
    # -> 2/4 wallets dumped (>=50% each), combined drop = (4M - 2.4M) / 4M = 40%
    live_balances[ata_w1] = None
    live_balances[ata_w2] = 400_000.0
    assert await exit_watcher.poll_once(now_ts=t0 + 45.0) == 1
    assert len(tg_posts) == 1
    post = tg_posts[0]
    # Sent ONLY via bridge_chat_id (not summary_chat_id) with reply_markup omitted
    assert post["chat_id"] == "-100222"
    assert "reply_markup" not in post
    txt = post["text"]
    assert "🚨 KINTSUGI · [DUMP WARNING] $DUMP" in txt
    assert "2/4 wallets dumped (40% ignition holdings unloaded)" in txt
    assert "$6,000 → $9,000 (1.50x)" in txt
    # Truncated CA in visible <code> so TokenScan isn't re-triggered, while clickable links stay intact!
    assert f"<code>{mint_spl[:6]}...{mint_spl[-4:]}</code>" in txt
    assert f"<code>{mint_spl}</code>" not in txt
    assert f'href="https://gmgn.ai/sol/token/{mint_spl}"' in txt
    assert f'href="https://t.me/iradei_bot?start=sc_{mint_spl}"' in txt

    # Tick 3 (+60s): one-shot guaranteed, NO duplicate
    assert await exit_watcher.poll_once(now_ts=t0 + 60.0) == 0
    assert len(tg_posts) == 1

    # Test Token-2022 + SQLite fallback + combined >=60% drop from 1 whale wallet
    await store.upsert_wallet_token_entries(
        [
            (w1, mint_t22, t0, 12000.0, 500.0, 0.0, 0.0, 1, 0),
            (w2, mint_t22, t0, 12000.0, 200.0, 0.0, 0.0, 1, 0),
        ]
    )
    assert (
        await exit_watcher.register_alert(
            mint=mint_t22,
            symbol="WHAL",
            call_mcap_usd=12_000.0,
            ignition_wallets=[],  # empty -> falls back to SQLite wallet_token_entries!
            setup_type="coiled_breakout",
            now_ts=t0 + 100.0,
        )
        is True
    )
    # Also register an expiring watch to verify 1 batched RPC call + 45m expiry pruning
    assert (
        await exit_watcher.register_alert(
            mint=mint_exp,
            symbol="OLD",
            call_mcap_usd=8_000.0,
            ignition_wallets=[w1, w2],
            setup_type="stealth_accum",
            now_ts=t0 + 100.0,
        )
        is True
    )
    assert exit_watcher.active_count == 2

    # Whale w1 dumps 100% (7M / 10M = 70% combined drop >= 60%, dumped_wallets == 1)
    live_balances[t22_w1] = 0.0
    before_calls = rpc_multi_calls
    assert await exit_watcher.poll_once(now_ts=t0 + 140.0) == 1
    # Both active alerts packed into strictly 1 batched getMultipleAccounts RPC call!
    assert rpc_multi_calls == before_calls + 1
    assert "1/2 wallets dumped (70% ignition holdings unloaded)" in tg_posts[-1]["text"]
    assert "$12,000 → $7,200 (0.60x)" in tg_posts[-1]["text"]

    # After 45m (>2700s), unwarned mint_exp is pruned cleanly
    assert await exit_watcher.poll_once(now_ts=t0 + 100.0 + 2800.0) == 0
    assert exit_watcher.active_count == 0

    await http.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_stealth_35k_graduated_cap_populates_ignition_wallets_and_hooks_exit_watcher(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "v72_stealth_cap.sqlite"
    t0 = 1_796_200_000.0

    mint_blocked = _pubkey(211)
    mint_allowed = _pubkey(212)
    buyers = [_pubkey(60 + i) for i in range(9)]

    cfg = ScannerConfig(
        db_path=db_file,
        alchemy_rpc_url=SecretStr("https://solana-mainnet.g.alchemy.com/v2/test-dummy-key"),
        stealth_mode=True,
        stealth_max_mcap_graduated_usd=35000.0,
        stealth_confirm_hold_seconds=180.0,
        avoid_meteora=False,
    )
    store = StateStore(db_file)
    await store.open()

    # Build clean multi-bucket 1h stealth accumulation swap tape (9 buyers across 4 buckets spanning 25m)
    swaps_allowed: list[SwapEvent] = []
    for idx, w in enumerate(buyers):
        ts = t0 + 185.0 - (idx * 180.0)  # spans 24m across multiple 5m buckets, latest within 5m
        swaps_allowed.append(
            SwapEvent(
                tx_hash=f"tx_{idx}",
                timestamp=ts,
                volume_usd=260.0 + idx * 35.0,
                side="buy",
                owner=w,
                price_usd=0.000024,
            )
        )

    birdeye_items = [
        {
            "txHash": s.tx_hash,
            "blockUnixTime": int(s.timestamp),
            "side": s.side,
            "owner": s.owner,
            "volumeUSD": s.volume_usd,
            "to": {"price": s.price_usd},
        }
        for s in swaps_allowed
    ]

    # Mock ATA balances so IgnitionExitWatcher verifies >=2 holding wallets
    ata_balances: dict[str, float] = {}
    for w in buyers[:5]:
        ata = derive_ata_address(w, mint_allowed, _SPL_TOKEN_PROGRAM)
        assert ata is not None
        ata_balances[ata] = 1_000_000.0

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "birdeye.so" in url:
            return httpx.Response(200, json={"data": {"items": birdeye_items}})
        if "alchemy.com" in url:
            body = json.loads(request.content.decode("utf-8"))
            method = body["method"]
            if method == "getMultipleAccounts":
                keys = body["params"][0]
                encoding = (body["params"][1] or {}).get("encoding")
                if encoding == "jsonParsed":
                    vals = [
                        _json_parsed_ata_account(ata_balances[k]) if k in ata_balances else None
                        for k in keys
                    ]
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": vals}})
                # SOL balance lookup (base64 dataSlice)
                return httpx.Response(
                    200,
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {"value": [{"lamports": 2_000_000_000} for _ in keys]},
                    },
                )
            if method == "getSignaturesForAddress":
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": []})
            if method == "getTransaction":
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": None})
        return httpx.Response(404)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    gate = AsyncRateGate(8, 100.0)
    jup = JupiterClient(SecretStr("jup_test"), gate, http_client=http)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http)
    rpc = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=http)
    cat = CatalystDetector(cfg, store)

    dispatched_alerts: list[tuple[WatchedCandidate, TokenSnapshot, RevivalScoreBreakdown]] = []
    hook_calls: list[tuple[str, list[str], str]] = []

    async def on_alert(
        wc: WatchedCandidate, snap: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched_alerts.append((wc, snap, bd))
        return True

    async def noop_dump(*_args: Any, **_kwargs: Any) -> bool:
        return True

    exit_watcher = IgnitionExitWatcher(
        config=cfg, rpc=rpc, jupiter=jup, on_dump_warning=noop_dump, store=store
    )

    async def on_dispatched(
        wc: WatchedCandidate, snap: TokenSnapshot, setup_type: str, ts: float
    ) -> None:
        hook_calls.append((wc.mint, list(wc.ignition_wallets), setup_type))
        await exit_watcher.register_alert(
            mint=wc.mint,
            symbol=wc.symbol,
            call_mcap_usd=snap.mcap,
            ignition_wallets=list(wc.ignition_wallets),
            setup_type=setup_type,
            now_ts=ts,
        )

    watcher = RevivalWatcher(
        config=cfg,
        store=store,
        jupiter=jup,
        birdeye=be,
        rpc_fallback=rpc,
        catalyst_detector=cat,
        on_alert=on_alert,
        on_alert_dispatched=on_dispatched,
    )

    # 1) Graduated token at $48,000 MCap MUST be blocked under STEALTH_MAX_MCAP_GRADUATED_USD=35000
    wc_48k = WatchedCandidate(
        mint=mint_blocked,
        symbol="BIG48K",
        name="Too Big Graduated",
        age_minutes=360.0,
        enrolled_at=t0 - 1800.0,
        expires_at=t0 + 7200.0,
        entry_mcap=46000.0,
        silence_minutes=0.0,
        coiled_candidate=True,
        initial_holders=140,
        initial_top_holders_pct=22.0,
    )
    snap_48k = TokenSnapshot(
        mint=mint_blocked,
        symbol="BIG48K",
        name="Too Big Graduated",
        mcap=48000.0,
        liquidity=12000.0,
        usd_price=0.000048,
        created_at_ts=t0 - 6 * 3600.0,
        graduated_pool=_pubkey(88),
        holder_count=165,
        top_holders_pct=22.0,
        dev_balance_pct=0.0,
        vol_5m=450.0,
        buy_vol_5m=350.0,
        sell_vol_5m=100.0,
        vol_1h=3800.0,
        buy_vol_1h=3000.0,
        sell_vol_1h=800.0,
        buy_organic_vol_1h=2400.0,
        num_organic_buyers_1h=12,
        num_net_buyers_1h=12,
        num_organic_buyers_5m=3,
        price_change_5m=2.0,
        price_change_1h=8.0,
        price_change_6h=12.0,
        price_change_24h=20.0,
    )
    assert await watcher._evaluate_stealth_accumulation(wc_48k, snap_48k, t0) is False
    assert wc_48k.armed_at_ts == 0.0

    # 2) Graduated token at $24,000 MCap passes $35k cap, arms 180s floor hold, fires Stealth,
    #    populates wc.ignition_wallets, and registers automatically with IgnitionExitWatcher!
    wc_24k = WatchedCandidate(
        mint=mint_allowed,
        symbol="STLH24",
        name="Stealth Floor Gem",
        age_minutes=360.0,
        enrolled_at=t0 - 1800.0,
        expires_at=t0 + 7200.0,
        entry_mcap=23500.0,
        silence_minutes=0.0,
        coiled_candidate=True,
        initial_holders=110,
        initial_top_holders_pct=20.0,
    )
    snap_24k = TokenSnapshot(
        mint=mint_allowed,
        symbol="STLH24",
        name="Stealth Floor Gem",
        mcap=24000.0,
        liquidity=9000.0,
        usd_price=0.000024,
        created_at_ts=t0 - 6 * 3600.0,
        graduated_pool=_pubkey(89),
        holder_count=135,
        top_holders_pct=20.0,
        dev_balance_pct=0.0,
        vol_5m=380.0,
        buy_vol_5m=300.0,
        sell_vol_5m=80.0,
        vol_1h=3100.0,
        buy_vol_1h=2500.0,
        sell_vol_1h=600.0,
        buy_organic_vol_1h=2100.0,
        num_organic_buyers_1h=11,
        num_net_buyers_1h=11,
        num_organic_buyers_5m=3,
        price_change_5m=2.5,
        price_change_1h=9.0,
        price_change_6h=10.0,
        price_change_24h=18.0,
    )
    # Arm at t0
    assert await watcher._evaluate_stealth_accumulation(wc_24k, snap_24k, t0) is False
    assert wc_24k.armed_lane == "stealth_accum"
    assert wc_24k.armed_at_ts == t0

    # Complete 180s floor hold at t0 + 185s -> DISPATCHES!
    assert await watcher._evaluate_stealth_accumulation(wc_24k, snap_24k, t0 + 185.0) is True
    assert len(dispatched_alerts) == 1
    assert dispatched_alerts[0][2].label == "STEALTH ACCUMULATION"
    assert len(wc_24k.ignition_wallets) >= 2
    assert len(hook_calls) == 1
    assert hook_calls[0][0] == mint_allowed
    assert hook_calls[0][2] == "stealth_accum"
    assert len(hook_calls[0][1]) >= 2
    assert exit_watcher.active_count == 1

    # Verify Telegram alert rendering helper directly for both ALPHA CONVERGENCE & DUMP WARNING
    dump_html = build_dump_warning_html(
        mint=mint_allowed,
        symbol="STLH24",
        dumped_wallets=3,
        total_wallets=5,
        combined_drop_pct=62.0,
        call_mcap_usd=24000.0,
        now_mcap_usd=19200.0,
        elapsed_sec=240.0,
        setup_type="stealth_accum",
        truncate_ca=True,
        hopper_bot="iradei_bot",
    )
    assert "🚨 KINTSUGI · [DUMP WARNING] $STLH24" in dump_html
    assert f"<code>{mint_allowed[:6]}...{mint_allowed[-4:]}</code>" in dump_html
    assert f"<code>{mint_allowed}</code>" not in dump_html
    assert "0.80x" in dump_html

    alpha_bd = RevivalScoreBreakdown(
        dormancy_pts=0.0,
        buyers_pts=16.0,
        skew_pts=6.0,
        catalyst_pts=0.0,
        total_score=78.0,
        label="ALPHA CONVERGENCE",
    )
    wc_24k.alpha_wallet_hits = 3
    wc_24k.alpha_sol_spent = 2.45
    alpha_html = build_alert_html(wc_24k, snap_24k, alpha_bd, hopper_bot="iradei_bot")
    assert "🧠 KINTSUGI · [ALPHA CONVERGENCE] $STLH24" in alpha_html
    assert "3 Wallets · 2.45 SOL spent" in alpha_html

    await http.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_v72_edge_cases_sell_tx_same_wallet_dca_window_expiry_and_direct_dump_warning(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "v72_edges.sqlite"
    t0 = 1_796_300_000.0
    alpha_a = _pubkey(131)
    alpha_b = _pubkey(132)
    mint_x = _pubkey(141)
    mint_y = _pubkey(142)

    tx_map: dict[str, dict[str, Any]] = {
        # Sell transaction (token balance decreases, SOL increases) -> must return []
        "sig_sell": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_a}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [1_000_000_000],
                "postBalances": [1_600_000_000 - 5000],
                "preTokenBalances": [
                    {"owner": alpha_a, "mint": mint_x, "uiTokenAmount": {"uiAmount": 2_000_000.0}}
                ],
                "postTokenBalances": [
                    {"owner": alpha_a, "mint": mint_x, "uiTokenAmount": {"uiAmount": 500_000.0}}
                ],
            },
        },
        # Quote-only buy (buying USDC with SOL) -> must return []
        "sig_usdc": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_a}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [2_000_000_000],
                "postBalances": [1_000_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {
                        "owner": alpha_a,
                        "mint": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                        "uiTokenAmount": {"uiAmount": 150.0},
                    }
                ],
            },
        },
        # Same wallet buying twice (DCA) -> must NOT count as 2 distinct wallets
        "sig_dca_1": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_a}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [5_000_000_000],
                "postBalances": [4_600_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {"owner": alpha_a, "mint": mint_x, "uiTokenAmount": {"uiAmount": 1_000_000.0}}
                ],
            },
        },
        "sig_dca_2": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_a}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [4_600_000_000],
                "postBalances": [4_200_000_000 - 5000],
                "preTokenBalances": [
                    {"owner": alpha_a, "mint": mint_x, "uiTokenAmount": {"uiAmount": 1_000_000.0}}
                ],
                "postTokenBalances": [
                    {"owner": alpha_a, "mint": mint_x, "uiTokenAmount": {"uiAmount": 2_000_000.0}}
                ],
            },
        },
        # Second wallet buys AFTER 10m window expired -> must NOT trigger convergence
        "sig_late_b": {
            "transaction": {"message": {"accountKeys": [{"pubkey": alpha_b}]}},
            "meta": {
                "err": None,
                "fee": 5000,
                "preBalances": [5_000_000_000],
                "postBalances": [4_500_000_000 - 5000],
                "preTokenBalances": [],
                "postTokenBalances": [
                    {"owner": alpha_b, "mint": mint_x, "uiTokenAmount": {"uiAmount": 1_000_000.0}}
                ],
            },
        },
    }

    jup_tokens = {
        mint_x: _jup_token_payload(mint_x, "DCAX", "DCA Coin", mcap=6_500.0, holders=45),
    }
    tg_posts: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "alchemy.com" in url:
            body = json.loads(request.content.decode("utf-8"))
            if body["method"] == "getTransaction":
                return httpx.Response(
                    200, json={"jsonrpc": "2.0", "id": 1, "result": tx_map.get(body["params"][0])}
                )
            if body["method"] == "getSignaturesForAddress":
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": []})
        if "api.jup.ag" in url:
            query = str(request.url.params.get("query") or "")
            items = [jup_tokens[m] for m in query.split(",") if m in jup_tokens]
            return httpx.Response(200, json=items)
        if "api.telegram.org" in url:
            tg_posts.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 5}})
        return httpx.Response(404)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    cfg = ScannerConfig(
        db_path=db_file,
        alchemy_rpc_url=SecretStr("https://solana-mainnet.g.alchemy.com/v2/test-dummy-key"),
    )
    store = StateStore(db_file)
    await store.open()
    gate = AsyncRateGate(8, 100.0)
    rpc = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=http)
    jup = JupiterClient(SecretStr("jup_test"), gate, http_client=http)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http)
    cat = CatalystDetector(cfg, store)
    wallet_intel = WalletIntelligenceEngine(store)

    # Verify sell tx & quote-only USDC swap produce zero buys
    assert await rpc.parse_wallet_token_buys("sig_sell", alpha_a) == []
    assert await rpc.parse_wallet_token_buys("sig_usdc", alpha_a) == []

    # Direct-chat-only TelegramNotifier (no bridge) sends full CA + Raijin keyboard
    notifier = TelegramNotifier(
        bot_token=SecretStr("bot_tok"),
        chat_id="-100999",
        hopper_bot_username="iradei_bot",
        http_client=http,
    )
    watcher = RevivalWatcher(
        config=cfg,
        store=store,
        jupiter=jup,
        birdeye=be,
        rpc_fallback=rpc,
        catalyst_detector=cat,
        on_alert=notifier.send_revival_alert,
        wallet_intel=wallet_intel,
    )
    stream = AlphaWalletStream(
        config=cfg,
        rpc=rpc,
        jupiter=jup,
        store=store,
        wallet_intel=wallet_intel,
        watcher=watcher,
        on_alpha_alert=notifier.send_revival_alert,
    )
    stream.register_subscription(10, alpha_a)
    stream.register_subscription(11, alpha_b)
    spl_logs = [f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]"]

    # Same wallet buying twice must NOT increment alpha_wallet_hits past 1 or fire convergence
    await stream.handle_logs_notification(_logs_notification(10, "sig_dca_1", spl_logs), now_ts=t0)
    await stream.handle_logs_notification(_logs_notification(10, "sig_dca_2", spl_logs), now_ts=t0 + 30.0)
    assert watcher._ring[mint_x].alpha_wallet_hits == 1
    assert stream.convergence_alerts_count == 0

    # 2nd wallet buys 15m (>10m window) later -> prior entry pruned -> still no convergence
    await stream.handle_logs_notification(_logs_notification(11, "sig_late_b", spl_logs), now_ts=t0 + 950.0)
    assert stream.convergence_alerts_count == 0
    assert len(tg_posts) == 0

    # Verify direct-chat dump warning includes inline keyboard and full CA when bridge is off,
    # while strictly excluding instant-buy (`⚡ $50` / `⚡ 1%`) buttons on dump alerts!
    ok_direct = await notifier.send_dump_warning(
        mint=mint_y,
        symbol="DIR",
        dumped_wallets=2,
        total_wallets=3,
        combined_drop_pct=55.0,
        call_mcap_usd=10000.0,
        now_mcap_usd=8500.0,
        elapsed_sec=75.0,
        setup_type="revival",
    )
    assert ok_direct is True
    assert len(tg_posts) == 1
    assert tg_posts[0]["chat_id"] == "-100999"
    assert f"<code>{mint_y}</code>" in tg_posts[0]["text"]
    assert "reply_markup" in tg_posts[0]
    kb_row = tg_posts[0]["reply_markup"]["inline_keyboard"][0]
    assert len(kb_row) == 1
    assert kb_row[0]["text"] == "⚡ Open in Raijin"
    assert f"sc_{mint_y}" in kb_row[0]["url"]

    await http.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_v72_review_regressions_degraded_alpha_rpc_confirmed_list_data_and_fallbacks(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "v72_regressions.sqlite"
    t0 = 1_796_400_000.0

    clean_alpha_1 = _pubkey(161)
    clean_alpha_2 = _pubkey(162)
    degraded_alpha = _pubkey(163)
    priv_funder = _pubkey(164)
    mint_ok = _pubkey(171)
    mint_illiquid = _pubkey(172)
    mint_met = _pubkey(173)
    mint_exit = _pubkey(174)
    mint_stealth = _pubkey(175)

    store = StateStore(db_file)
    await store.open()

    # 1) Degraded alpha wallet (40% fast-flip rate) MUST be excluded from get_top_alpha_wallets()
    await store.upsert_wallet_reputations(
        [
            (clean_alpha_1, "alpha", 10, 1, 3, 1, 60.0, "", t0),
            (clean_alpha_2, "alpha", 8, 1, 2, 1, 55.0, "", t0),
            (degraded_alpha, "alpha", 10, 4, 2, 1, 22.0, "", t0),  # 40% fast-flipper!
        ]
    )
    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()
    top = intel.get_top_alpha_wallets(limit=10)
    assert top == [clean_alpha_1, clean_alpha_2]
    assert degraded_alpha not in top

    # Verify ingest_swaps demotes degraded alpha wallets (>=35% flip rate) back to neutral
    await intel.ingest_swaps(
        mint_ok,
        [
            SwapEvent("deg_b", t0 - 60.0, 150.0, "buy", degraded_alpha, 0.00001),
            SwapEvent("deg_s", t0 - 30.0, 145.0, "sell", degraded_alpha, 0.00001),
        ],
        mcap_usd=8000.0,
        now_ts=t0,
    )
    assert intel._rep_cache[degraded_alpha]["role"] == "neutral"

    # 2) RPC commitment="confirmed", WSS->HTTP lag retry on getTransaction,
    #    and non-jsonParsed base64 list account payload immunity in get_token_balances_batch
    seen_commitments: dict[str, list[str | None]] = {"getTransaction": [], "getMultipleAccounts": []}
    lag_attempts = 0
    w_empty = [_pubkey(180 + i) for i in range(5)]
    w_recent_1, w_recent_2, w_ancient = _pubkey(191), _pubkey(192), _pubkey(193)
    ata_r1 = derive_ata_address(w_recent_1, mint_exit, _SPL_TOKEN_PROGRAM)
    ata_r2 = derive_ata_address(w_recent_2, mint_exit, _SPL_TOKEN_PROGRAM)
    ata_anc = derive_ata_address(w_ancient, mint_exit, _SPL_TOKEN_PROGRAM)
    ata_list_raw = derive_ata_address(w_empty[0], mint_exit, _SPL_TOKEN_PROGRAM)
    assert all((ata_r1, ata_r2, ata_anc, ata_list_raw))

    tx_lag_payload = {
        "transaction": {"message": {"accountKeys": [{"pubkey": clean_alpha_1}]}},
        "meta": {
            "err": None,
            "fee": 5000,
            "preBalances": [3_000_000_000],
            "postBalances": [2_500_000_000 - 5000],
            "preTokenBalances": [],
            "postTokenBalances": [
                {"owner": clean_alpha_1, "mint": mint_ok, "uiTokenAmount": {"uiAmount": 1_000_000.0}}
            ],
        },
    }
    tx_illiquid_payload = {
        "transaction": {"message": {"accountKeys": [{"pubkey": clean_alpha_1}]}},
        "meta": {
            "err": None,
            "fee": 5000,
            "preBalances": [3_000_000_000],
            "postBalances": [2_500_000_000 - 5000],
            "preTokenBalances": [],
            "postTokenBalances": [
                {"owner": clean_alpha_1, "mint": mint_illiquid, "uiTokenAmount": {"uiAmount": 500_000.0}}
            ],
        },
    }
    tx_met_1 = {
        "transaction": {"message": {"accountKeys": [{"pubkey": clean_alpha_1}]}},
        "meta": {
            "err": None,
            "fee": 5000,
            "preBalances": [3_000_000_000],
            "postBalances": [2_500_000_000 - 5000],
            "preTokenBalances": [],
            "postTokenBalances": [
                {"owner": clean_alpha_1, "mint": mint_met, "uiTokenAmount": {"uiAmount": 500_000.0}}
            ],
        },
    }
    tx_met_2 = {
        "transaction": {"message": {"accountKeys": [{"pubkey": clean_alpha_2}]}},
        "meta": {
            "err": None,
            "fee": 5000,
            "preBalances": [3_000_000_000],
            "postBalances": [2_400_000_000 - 5000],
            "preTokenBalances": [],
            "postTokenBalances": [
                {"owner": clean_alpha_2, "mint": mint_met, "uiTokenAmount": {"uiAmount": 600_000.0}}
            ],
        },
    }
    tx_funder = {
        "transaction": {
            "message": {
                "accountKeys": [{"pubkey": priv_funder}, {"pubkey": clean_alpha_1}],
                "instructions": [
                    {
                        "parsed": {
                            "type": "transfer",
                            "info": {"source": priv_funder, "destination": clean_alpha_1},
                        }
                    }
                ],
            }
        },
        "meta": {"err": None},
    }

    jup_map = {
        mint_illiquid: _jup_token_payload(
            mint_illiquid, "RUG", "No Liq Pool", mcap=12000.0, liquidity=50.0, launchpad=None, graduated_pool=_pubkey(81)
        ),
        mint_met: _jup_token_payload(
            mint_met, "METPOOL", "Graduated Meteora", mcap=10000.0, liquidity=6000.0, launchpad=None, graduated_pool=_pubkey(82)
        ),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal lag_attempts
        url = str(request.url)
        if "alchemy.com" in url:
            body = json.loads(request.content.decode("utf-8"))
            method = body["method"]
            params = body["params"]
            if method == "getTransaction":
                opts = params[1] if len(params) > 1 and isinstance(params[1], dict) else {}
                seen_commitments["getTransaction"].append(opts.get("commitment"))
                sig = params[0]
                if sig == "sig_lag":
                    lag_attempts += 1
                    return httpx.Response(
                        200,
                        json={"jsonrpc": "2.0", "id": 1, "result": None if lag_attempts == 1 else tx_lag_payload},
                    )
                if sig == "sig_illiquid":
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": tx_illiquid_payload})
                if sig == "sig_met_1":
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": tx_met_1})
                if sig == "sig_met_2":
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": tx_met_2})
                if sig == "sig_origin_a1":
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": tx_funder})
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": None})
            if method == "getSignaturesForAddress":
                if params[0] == clean_alpha_1:
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": [{"signature": "sig_origin_a1", "err": None}]})
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": []})
            if method == "getMultipleAccounts":
                opts = params[1] if len(params) > 1 and isinstance(params[1], dict) else {}
                seen_commitments["getMultipleAccounts"].append(opts.get("commitment"))
                keys = params[0]
                vals = []
                for k in keys:
                    if k == ata_list_raw:
                        # Unparsed raw base64 list payload (must NOT raise AttributeError!)
                        vals.append({"data": ["AAAA", "base64"], "lamports": 1000})
                    elif k == ata_r1:
                        vals.append(_json_parsed_ata_account(1_000_000.0))
                    elif k == ata_r2:
                        vals.append(_json_parsed_ata_account(800_000.0))
                    elif k == ata_anc:
                        vals.append(_json_parsed_ata_account(5_000_000.0))
                    else:
                        vals.append(None)
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": vals}})
        if "api.jup.ag" in url:
            query = str(request.url.params.get("query") or "")
            return httpx.Response(200, json=[jup_map[m] for m in query.split(",") if m in jup_map])
        if "api.dexscreener.com" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "chainId": "solana",
                        "dexId": "meteora",
                        "baseToken": {"address": mint_met},
                        "liquidity": {"usd": 6000.0},
                    }
                ],
            )
        if "birdeye.so" in url:
            # Quiet 5m (0 recent buys), 3 fresh 1h Stealth floor accumulators
            return httpx.Response(
                200,
                json={
                    "data": {
                        "items": [
                            {"txHash": "st1", "blockUnixTime": int(t0 - 1200), "side": "buy", "owner": w_recent_1, "volumeUSD": 400.0, "to": {"price": 0.00002}},
                            {"txHash": "st2", "blockUnixTime": int(t0 - 900), "side": "buy", "owner": w_recent_2, "volumeUSD": 350.0, "to": {"price": 0.00002}},
                        ]
                    }
                },
            )
        return httpx.Response(404)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    cfg = ScannerConfig(
        db_path=db_file,
        alchemy_rpc_url=SecretStr("https://solana-mainnet.g.alchemy.com/v2/test-dummy-key"),
    )
    gate = AsyncRateGate(8, 100.0)
    rpc = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=http)
    jup = JupiterClient(SecretStr("jup_test"), gate, http_client=http)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("be_test"), gate, gov, http_client=http)
    cat = CatalystDetector(cfg, store)

    # Verify getTransaction uses commitment=confirmed and recovers from transient null lag
    buys_lag = await rpc.parse_wallet_token_buys("sig_lag", clean_alpha_1, retry_delay_sec=0.01)
    assert len(buys_lag) == 1 and buys_lag[0][0] == mint_ok
    assert lag_attempts == 2
    assert all(c == "confirmed" for c in seen_commitments["getTransaction"])

    # Verify get_token_balances_batch uses commitment=confirmed and handles base64 list accounts safely
    bals = await rpc.get_token_balances_batch([ata_list_raw, ata_r1])
    assert bals[ata_list_raw] == 0.0
    assert bals[ata_r1] == 1_000_000.0
    assert all(c == "confirmed" for c in seen_commitments["getMultipleAccounts"])

    # 3) Dump warning HTML MUST NOT include instant-buy (`⚡ $50` / `⚡ 1%`) links!
    dump_html = build_dump_warning_html(
        mint=mint_exit,
        symbol="SAFE",
        dumped_wallets=2,
        total_wallets=4,
        combined_drop_pct=55.0,
        call_mcap_usd=8000.0,
        now_mcap_usd=6400.0,
        truncate_ca=True,
        hopper_bot="iradei_bot",
    )
    assert "⚡ Open in Raijin" in dump_html
    assert "scb_50_" not in dump_html
    assert "scp_1_" not in dump_html
    assert "⚡ $50" not in dump_html
    assert "⚡ 1%" not in dump_html

    # 4) AlphaStream rejects illiquid non-curve pool, blocks graduated Meteora via check_meteora_gate,
    #    persists newly resolved funding_root to SQLite, and cleanly unsubscribes dropped wallets
    alerts_fired: list[str] = []

    async def on_alert(wc: WatchedCandidate, _s: TokenSnapshot, _bd: RevivalScoreBreakdown) -> bool:
        alerts_fired.append(wc.mint)
        return True

    watcher = RevivalWatcher(
        config=cfg,
        store=store,
        jupiter=jup,
        birdeye=be,
        rpc_fallback=rpc,
        catalyst_detector=cat,
        on_alert=on_alert,
        dex_http_client=http,
        wallet_intel=intel,
    )
    stream = AlphaWalletStream(
        config=cfg,
        rpc=rpc,
        jupiter=jup,
        store=store,
        wallet_intel=intel,
        watcher=watcher,
        on_alpha_alert=on_alert,
    )
    stream.register_subscription(1, clean_alpha_1)
    stream.register_subscription(2, clean_alpha_2)
    spl_logs = [f"Program {SPL_TOKEN_PROGRAM_ID} invoke [1]"]

    # Illiquid ($50) graduated pool MUST be rejected
    assert await stream.handle_logs_notification(_logs_notification(1, "sig_illiquid", spl_logs), now_ts=t0) is False
    assert mint_illiquid not in watcher._ring

    # Graduated Meteora pool (launchpad=None, caught via DexScreener) MUST NOT fire convergence,
    # while funding_root resolved for clean_alpha_1 IS persisted back into WalletIntelligenceEngine/SQLite!
    await stream.handle_logs_notification(_logs_notification(1, "sig_met_1", spl_logs), now_ts=t0 + 10.0)
    await stream.handle_logs_notification(_logs_notification(2, "sig_met_2", spl_logs), now_ts=t0 + 20.0)
    assert alerts_fired == []
    assert intel.get_funding_root(clean_alpha_1) == priv_funder

    # Subscription sync unsubscribes dropped wallets AND preserves recently-sent pending reqs
    # so a late logsSubscribe reply for a wallet dropped mid-flight is immediately unsubscribed!
    sent_frames: list[dict[str, Any]] = []

    class _FakeWS:
        async def send(self, payload: str) -> None:
            sent_frames.append(json.loads(payload))

    fake_ws = _FakeWS()
    import time as _time
    stream._pending_sub_reqs[999] = (degraded_alpha, _time.monotonic())
    await stream._sync_subscriptions(fake_ws, [clean_alpha_1], initial=False)
    assert any(f["method"] == "logsUnsubscribe" and f["params"] == [2] for f in sent_frames)
    assert 999 in stream._pending_sub_reqs
    # Simulate late logsSubscribe reply for the wallet dropped during _sync_subscriptions -> must unsubscribe!
    await stream.handle_ws_message({"jsonrpc": "2.0", "id": 999, "result": 777}, ws=fake_ws)
    assert 777 not in stream._sub_id_to_wallet
    assert any(f["method"] == "logsUnsubscribe" and f["params"] == [777] for f in sent_frames)

    # 5) IgnitionExitWatcher SQLite secondary fallback prioritizes recent (<=1h) buyers over ancient entries
    await store.upsert_wallet_token_entries(
        [
            # Ancient 10-day-old huge entry vs 2 fresh recent entries
            (w_ancient, mint_exit, t0 - 10 * 86400.0, 5000.0, 5000.0, 0.0, 0.0, 1, 0),
            (w_recent_1, mint_exit, t0 - 600.0, 9000.0, 200.0, 0.0, 0.0, 1, 0),
            (w_recent_2, mint_exit, t0 - 300.0, 9500.0, 180.0, 0.0, 0.0, 1, 0),
        ]
    )

    async def noop_dump(*_args: Any, **_kwargs: Any) -> bool:
        return True

    exit_watcher = IgnitionExitWatcher(cfg, rpc, jup, on_dump_warning=noop_dump, store=store)
    # Pass 5 wallets that all hold 0 tokens -> secondary SQLite fallback recovers the 2 recent holders!
    ok_fb = await exit_watcher.register_alert(
        mint=mint_exit,
        symbol="FB",
        call_mcap_usd=9500.0,
        ignition_wallets=w_empty,
        now_ts=t0,
    )
    assert ok_fb is True
    tracked = exit_watcher._watches[mint_exit]
    # Recent buyers prioritized first ahead of ancient entry
    assert list(tracked.initial_balances.keys())[:2] == [w_recent_1, w_recent_2]

    # 6) Stealth verify_pre_fire_tape replaces 5 stale ignition_wallets with current 1h cohort when 5m is quiet
    wc_stale = WatchedCandidate(
        mint=mint_stealth,
        symbol="STALE",
        name="Stale Wallets Test",
        age_minutes=300.0,
        enrolled_at=t0 - 1800.0,
        expires_at=t0 + 7200.0,
        entry_mcap=20000.0,
        silence_minutes=0.0,
        ignition_wallets=list(w_empty),  # 5 stale wallets!
    )
    snap_stale = TokenSnapshot(
        mint=mint_stealth,
        symbol="STALE",
        name="Stale Wallets Test",
        mcap=21000.0,
        liquidity=8000.0,
        usd_price=0.00002,
        created_at_ts=t0 - 5 * 3600.0,
    )
    reject = await watcher.verify_pre_fire_tape(snap_stale, t0, armed_mcap=20500.0, lane="stealth", wc=wc_stale)
    assert reject is None
    assert wc_stale.ignition_wallets == [w_recent_1, w_recent_2]

    await http.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_alpha_spray_bot_win_rate_filter_and_exit_watch_skip_logging(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    db_file = tmp_path / "v72_spray_and_skip.sqlite"
    t0 = 1_796_500_000.0

    spray_6_8 = _pubkey(221)    # 3/44 = 6.8% WR -> EXCLUDED
    spray_8_1 = _pubkey(222)    # 3/37 = 8.1% WR -> EXCLUDED
    spray_13_3 = _pubkey(223)   # 2/15 = 13.3% WR -> EXCLUDED
    selective_21_4 = _pubkey(224)  # 3/14 = 21.4% WR -> KEPT
    boundary_15_0 = _pubkey(225)   # 3/20 = 15.0% WR -> KEPT (exact >= 0.15 boundary)

    store = StateStore(db_file)
    await store.open()
    await store.upsert_wallet_reputations(
        [
            (spray_6_8, "alpha", 44, 14, 3, 1, 26.2, "", t0),
            (spray_8_1, "alpha", 37, 10, 3, 2, 43.4, "", t0),
            (spray_13_3, "alpha", 15, 5, 2, 1, 21.3, "", t0),
            (selective_21_4, "alpha", 14, 3, 3, 2, 54.1, "", t0),
            (boundary_15_0, "alpha", 20, 2, 3, 0, 35.0, "", t0),
        ]
    )
    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()

    top_default = intel.get_top_alpha_wallets(limit=25)
    assert top_default == [selective_21_4, boundary_15_0]
    assert spray_6_8 not in top_default
    assert spray_8_1 not in top_default
    assert spray_13_3 not in top_default

    # Explicit min_win_rate=0.0 override preserves backward-compatible inspection when needed
    top_unfiltered = intel.get_top_alpha_wallets(limit=25, min_win_rate=0.0)
    assert set(top_unfiltered) == {
        spray_6_8,
        spray_8_1,
        spray_13_3,
        selective_21_4,
        boundary_15_0,
    }

    # Verify IgnitionExitWatcher.register_alert() logs clear INFO skip lines
    # distinguishing: (a) <2 candidates, (b) already-exited wallets (rpc_ok=True), (c) RPC failure (rpc_ok=False)
    mint_a = _pubkey(231)
    w1, w2 = _pubkey(232), _pubkey(233)
    ata_w1 = derive_ata_address(w1, mint_a, _SPL_TOKEN_PROGRAM)
    assert ata_w1 is not None
    fail_rpc = False
    only_w1_holding = False

    def handler(request: httpx.Request) -> httpx.Response:
        if "alchemy.com" in str(request.url):
            if fail_rpc:
                return httpx.Response(503, text="RPC unavailable")
            body = json.loads(request.content.decode("utf-8"))
            if body["method"] == "getMultipleAccounts":
                keys = body["params"][0]
                vals = [
                    _json_parsed_ata_account(500_000.0) if (only_w1_holding and k == ata_w1) else None
                    for k in keys
                ]
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": vals}})
        return httpx.Response(404)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    cfg = ScannerConfig(
        db_path=db_file,
        alchemy_rpc_url=SecretStr("https://solana-mainnet.g.alchemy.com/v2/test-dummy-key"),
    )
    gate = AsyncRateGate(8, 100.0)
    rpc = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=http)

    async def noop_dump(*_args: Any, **_kwargs: Any) -> bool:
        return True

    exit_watcher = IgnitionExitWatcher(
        config=cfg, rpc=rpc, jupiter=None, on_dump_warning=noop_dump, store=store
    )

    with caplog.at_level("INFO", logger="src.clients.ignition_exit_watcher"):
        # (a) Fewer than 2 candidate wallets
        caplog.clear()
        assert await exit_watcher.register_alert(
            mint=mint_a, symbol="FEW", call_mcap_usd=8000.0, ignition_wallets=[w1], setup_type="revival", now_ts=t0
        ) is False
        assert any(
            f"IGNITION EXIT WATCH skipped FEW ({mint_a}) | candidates=1 | holding=0 | rpc_ok=n/a | lane=revival" in r.message
            for r in caplog.records
        )

        # (b) 2 candidates checked, only 1 still holding on-chain (rpc_ok=True)
        caplog.clear()
        only_w1_holding = True
        assert await exit_watcher.register_alert(
            mint=mint_a, symbol="EXITED", call_mcap_usd=9000.0, ignition_wallets=[w1, w2], setup_type="alpha_convergence", now_ts=t0
        ) is False
        assert any(
            f"IGNITION EXIT WATCH skipped EXITED ({mint_a}) | candidates=2 | holding=1 | rpc_ok=True | lane=alpha_convergence" in r.message
            for r in caplog.records
        )

        # (c) 2 candidates checked, RPC returns 503 error (rpc_ok=False)
        caplog.clear()
        fail_rpc = True
        assert await exit_watcher.register_alert(
            mint=mint_a, symbol="RPCGAP", call_mcap_usd=9000.0, ignition_wallets=[w1, w2], setup_type="stealth_accum", now_ts=t0
        ) is False
        assert any(
            f"IGNITION EXIT WATCH skipped RPCGAP ({mint_a}) | candidates=2 | holding=0 | rpc_ok=False | lane=stealth_accum" in r.message
            for r in caplog.records
        )

    # (d) Mixed primary/retry RPC failure MUST report rpc_ok=False (never mask an RPC gap with `or`)
    w3 = _pubkey(234)
    await store.upsert_wallet_token_entries(
        [(w3, mint_a, t0 - 60.0, 9000.0, 250.0, 0.0, 0.0, 1, 0)]
    )
    fail_on_call_idx: set[int] = set()
    rpc_call_num = 0

    def mixed_handler(request: httpx.Request) -> httpx.Response:
        nonlocal rpc_call_num
        if "alchemy.com" in str(request.url):
            rpc_call_num += 1
            if rpc_call_num in fail_on_call_idx:
                return httpx.Response(503, text="RPC gap")
            body = json.loads(request.content.decode("utf-8"))
            if body["method"] == "getMultipleAccounts":
                keys = body["params"][0]
                vals = [
                    _json_parsed_ata_account(500_000.0) if k == ata_w1 else None
                    for k in keys
                ]
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {"value": vals}})
        return httpx.Response(404)

    http_mixed = httpx.AsyncClient(transport=httpx.MockTransport(mixed_handler))
    rpc_mixed = SolanaRpcFallback(cfg.alchemy_rpc_url, gate, http_client=http_mixed)
    exit_mixed = IgnitionExitWatcher(
        config=cfg, rpc=rpc_mixed, jupiter=None, on_dump_warning=noop_dump, store=store
    )
    w_pad = [_pubkey(235), _pubkey(236), _pubkey(237)]
    with caplog.at_level("INFO", logger="src.clients.ignition_exit_watcher"):
        # Primary fails (call #1 -> 503), SQLite fallback retry succeeds with 0 holding (call #2 -> 200) -> rpc_ok=False!
        caplog.clear()
        rpc_call_num = 0
        fail_on_call_idx = {1}
        assert await exit_mixed.register_alert(
            mint=mint_a, symbol="PRI503", call_mcap_usd=9000.0,
            ignition_wallets=[w1, w2, *w_pad], setup_type="revival", now_ts=t0,
        ) is False
        assert any(
            f"IGNITION EXIT WATCH skipped PRI503 ({mint_a}) | candidates=6 | holding=0 | rpc_ok=False | lane=revival" in r.message
            for r in caplog.records
        )

        # Primary succeeds with 1 holding (call #1 -> 200), SQLite fallback retry fails (call #2 -> 503) -> rpc_ok=False!
        caplog.clear()
        rpc_call_num = 0
        fail_on_call_idx = {2}
        assert await exit_mixed.register_alert(
            mint=mint_a, symbol="RET503", call_mcap_usd=9000.0,
            ignition_wallets=[w1, w2, *w_pad], setup_type="revival", now_ts=t0,
        ) is False
        assert any(
            f"IGNITION EXIT WATCH skipped RET503 ({mint_a}) | candidates=6 | holding=1 | rpc_ok=False | lane=revival" in r.message
            for r in caplog.records
        )

    await http_mixed.aclose()
    await http.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_dedicated_alpha_telegram_bridge_isolates_alpha_alerts_and_dump_warnings() -> None:
    """
    When `ALPHA_TELEGRAM_BRIDGE_CHAT_ID` is configured (`Kintsugi Alpha Feed -> Kintsugi Alpha`):
      - `ALPHA CONVERGENCE` alerts route ONLY to `alpha_bridge_chat_id` (reply_markup=None,
        never to `bridge_chat_id`, `chat_id`, or `summary_chat_id`, even on delivery failure).
      - `alpha_convergence` `🚨 [DUMP WARNING]` alerts route ONLY to `alpha_bridge_chat_id`.
      - Non-alpha alerts (`HIGH CONVICTION REVIVAL`) and their dump warnings still route to
        the main `bridge_chat_id` (`VENERABLE!`) completely unaffected.
    """
    sent_payloads: list[dict[str, Any]] = []
    fail_alpha = False

    def handler(request: httpx.Request) -> httpx.Response:
        if "api.telegram.org" in str(request.url) and "/sendMessage" in str(request.url):
            body = json.loads(request.content.decode("utf-8"))
            sent_payloads.append(body)
            if fail_alpha and str(body.get("chat_id")) == "-1004444444444":
                return httpx.Response(500, json={"ok": False, "description": "transient"})
            return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent_payloads)}})
        return httpx.Response(404)

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    notifier = TelegramNotifier(
        bot_token=SecretStr("123:test_token"),
        chat_id="-1001111111111",
        summary_chat_id="-1002222222222",
        bridge_chat_id="-1003333333333",
        alpha_bridge_chat_id="-1004444444444",
        hopper_bot_username="iradei_bot",
        http_client=http,
    )
    assert notifier.alpha_bridge_enabled is True

    mint_alpha = _pubkey(241)
    mint_revival = _pubkey(242)
    t0 = 1_760_050_000.0
    wc_alpha = WatchedCandidate(
        mint=mint_alpha,
        symbol="ALPHAROUTE",
        name="Alpha Route",
        age_minutes=200.0,
        enrolled_at=t0 - 600.0,
        expires_at=t0 + 3600.0,
        entry_mcap=6000.0,
        silence_minutes=0.0,
        alpha_wallet_hits=2,
        alpha_sol_spent=1.25,
    )
    snap_alpha = TokenSnapshot(
        mint=mint_alpha,
        symbol="ALPHAROUTE",
        name="Alpha Route",
        mcap=6200.0,
        liquidity=3500.0,
        usd_price=0.0000062,
        created_at_ts=t0 - 12000.0,
        holder_count=60,
        top_holders_pct=20.0,
        dev_balance_pct=0.0,
        vol_5m=900.0,
        buy_vol_5m=750.0,
        sell_vol_5m=150.0,
        num_organic_buyers_5m=5,
        price_change_5m=18.0,
    )
    bd_alpha = RevivalScoreBreakdown(
        dormancy_pts=0.0,
        buyers_pts=16.0,
        skew_pts=6.0,
        catalyst_pts=0.0,
        total_score=74.5,
        label="ALPHA CONVERGENCE",
    )

    ok_alpha = await notifier.send_revival_alert(wc_alpha, snap_alpha, bd_alpha)
    assert ok_alpha is True
    assert len(sent_payloads) == 1
    assert sent_payloads[0]["chat_id"] == "-1004444444444"
    assert "reply_markup" not in sent_payloads[0]

    # Dump warning for alpha_convergence -> ONLY alpha bridge
    ok_alpha_dump = await notifier.send_dump_warning(
        mint=mint_alpha,
        symbol="ALPHAROUTE",
        dumped_wallets=2,
        total_wallets=2,
        combined_drop_pct=82.0,
        call_mcap_usd=6200.0,
        now_mcap_usd=5400.0,
        elapsed_sec=180.0,
        setup_type="alpha_convergence",
    )
    assert ok_alpha_dump is True
    assert len(sent_payloads) == 2
    assert sent_payloads[1]["chat_id"] == "-1004444444444"
    assert "reply_markup" not in sent_payloads[1]

    # Even if alpha bridge errors, NEVER leak alpha alerts or alpha dump warnings into VENERABLE!
    fail_alpha = True
    wc_alpha2 = WatchedCandidate(
        mint=_pubkey(243),
        symbol="ALPHAFAIL",
        name="Alpha Fail",
        age_minutes=200.0,
        enrolled_at=t0 - 600.0,
        expires_at=t0 + 3600.0,
        entry_mcap=6000.0,
        silence_minutes=0.0,
        alpha_wallet_hits=2,
        alpha_sol_spent=1.0,
    )
    snap_alpha2 = TokenSnapshot(
        mint=wc_alpha2.mint,
        symbol="ALPHAFAIL",
        name="Alpha Fail",
        mcap=6100.0,
        liquidity=3500.0,
        usd_price=0.0000061,
        created_at_ts=t0 - 12000.0,
        holder_count=60,
        top_holders_pct=20.0,
    )
    assert await notifier.send_revival_alert(wc_alpha2, snap_alpha2, bd_alpha) is False
    assert all(p["chat_id"] == "-1004444444444" for p in sent_payloads)
    assert (
        await notifier.send_dump_warning(
            mint=wc_alpha2.mint,
            symbol="ALPHAFAIL",
            dumped_wallets=2,
            total_wallets=2,
            combined_drop_pct=70.0,
            call_mcap_usd=6100.0,
            setup_type="alpha_convergence",
        )
        is False
    )
    assert all(p["chat_id"] == "-1004444444444" for p in sent_payloads)

    # Non-alpha Revival alert & Revival dump warning still route to main bridge (-1003333333333)
    fail_alpha = False
    sent_payloads.clear()
    wc_rev = WatchedCandidate(
        mint=mint_revival,
        symbol="REVMAIN",
        name="Revival Main",
        age_minutes=300.0,
        enrolled_at=t0 - 600.0,
        expires_at=t0 + 3600.0,
        entry_mcap=7000.0,
        silence_minutes=60.0,
    )
    snap_rev = TokenSnapshot(
        mint=mint_revival,
        symbol="REVMAIN",
        name="Revival Main",
        mcap=7500.0,
        liquidity=4000.0,
        usd_price=0.0000075,
        created_at_ts=t0 - 18000.0,
        holder_count=80,
        top_holders_pct=18.0,
    )
    bd_rev = RevivalScoreBreakdown(
        dormancy_pts=20.0,
        buyers_pts=20.0,
        skew_pts=10.0,
        catalyst_pts=0.0,
        total_score=76.0,
        label="HIGH CONVICTION REVIVAL",
    )
    assert await notifier.send_revival_alert(wc_rev, snap_rev, bd_rev) is True
    assert "-1003333333333" in [p["chat_id"] for p in sent_payloads]
    assert "-1004444444444" not in [p["chat_id"] for p in sent_payloads]

    sent_payloads.clear()
    assert (
        await notifier.send_dump_warning(
            mint=mint_revival,
            symbol="REVMAIN",
            dumped_wallets=2,
            total_wallets=3,
            combined_drop_pct=65.0,
            call_mcap_usd=7500.0,
            setup_type="revival",
        )
        is True
    )
    assert [p["chat_id"] for p in sent_payloads] == ["-1003333333333"]

    await http.aclose()


@pytest.mark.asyncio
async def test_alpha_wallet_winrate_summaries_in_all_alert_lanes(tmp_path: Path) -> None:
    """
    Verifies per-wallet win-rate summary chips (`ACT2..TwBb 67% (2/3, 2×5x)`) are:
      - Formatted cleanly from in-memory `WalletIntelligenceEngine._rep_cache` (0 extra RPC/CU),
        supporting `5x` counts, per-wallet SOL spent, pinned wallets without history, and `+N more`.
      - Rendered in `ALPHA CONVERGENCE` (`<b>Wallets:</b> ...`) AND in `STEALTH ACCUMULATION`,
        `COILED BREAKOUT`, and `REVIVAL` cards (`<b>Alpha Wallets:</b> ...`), and omitted cleanly
        when no tracked alpha wallets bought.
    """
    store = StateStore(tmp_path / "wr_badges.sqlite")
    await store.open()
    now = 1_760_060_000.0

    w_star = _pubkey(251)
    w_mid = _pubkey(252)
    w_pinned = _pubkey(253)
    w_extra1 = _pubkey(254)
    w_extra2 = _pubkey(255)
    await store.upsert_wallet_reputations(
        [
            (w_star, "alpha", 3, 0, 2, 2, 84.0, "", now),
            (w_mid, "alpha", 7, 1, 2, 1, 40.0, "", now),
            (w_extra1, "alpha", 10, 1, 2, 0, 30.0, "", now),
            (w_extra2, "alpha", 8, 1, 2, 0, 34.0, "", now),
        ]
    )
    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()

    # 1) Formatting with SOL spent + pinned + >4 overflow
    chips = intel.format_alpha_wallet_summaries(
        [w_star, w_mid, w_pinned, w_extra1, w_extra2],
        sol_by_wallet={w_star: 0.45, w_mid: 0.30, w_pinned: 0.50},
        pinned_wallets={w_pinned},
        limit=4,
    )
    assert len(chips) == 5
    assert chips[0] == f"{w_star[:4]}..{w_star[-4:]} 67% (2/3, 2×5x, 0.45 SOL)"
    assert chips[1] == f"{w_mid[:4]}..{w_mid[-4:]} 29% (2/7, 1×5x, 0.30 SOL)"
    assert chips[2] == f"{w_pinned[:4]}..{w_pinned[-4:]} pinned (0.50 SOL)"
    assert chips[4] == "+1 more"

    # 2) Without SOL spent -> sorted by win_rate desc (w_star 67%, w_mid 29%, w_extra2 25%, w_extra1 20%)
    chips_nosol = intel.format_alpha_wallet_summaries(
        [w_extra1, w_mid, w_star, w_extra2], limit=4
    )
    assert chips_nosol[0].startswith(f"{w_star[:4]}..{w_star[-4:]} 67% (2/3, 2×5x)")
    assert chips_nosol[1].startswith(f"{w_mid[:4]}..{w_mid[-4:]} 29% (2/7, 1×5x)")
    assert chips_nosol[2].startswith(f"{w_extra2[:4]}..{w_extra2[-4:]} 25% (2/8)")
    assert chips_nosol[3].startswith(f"{w_extra1[:4]}..{w_extra1[-4:]} 20% (2/10)")

    # 3) Verify Telegram HTML cards across ALL 4 lanes
    mint = _pubkey(256)
    wc = WatchedCandidate(
        mint=mint,
        symbol="WRTEST",
        name="Winrate Test",
        age_minutes=240.0,
        enrolled_at=now - 600.0,
        expires_at=now + 3600.0,
        entry_mcap=6000.0,
        silence_minutes=90.0,
        alpha_wallet_hits=2,
        alpha_sol_spent=0.75,
        alpha_wallets=[w_star, w_mid],
        alpha_wallet_summaries=chips[:2],
    )
    snap = TokenSnapshot(
        mint=mint,
        symbol="WRTEST",
        name="Winrate Test",
        mcap=7200.0,
        liquidity=3800.0,
        usd_price=0.0000072,
        created_at_ts=now - 14400.0,
        holder_count=75,
        top_holders_pct=19.0,
        dev_balance_pct=0.0,
        vol_5m=1200.0,
        buy_vol_5m=1000.0,
        sell_vol_5m=200.0,
        vol_1h=2400.0,
        buy_vol_1h=2000.0,
        sell_vol_1h=400.0,
        num_organic_buyers_5m=6,
        price_change_5m=14.0,
    )

    # (a) ALPHA CONVERGENCE
    bd_alpha = RevivalScoreBreakdown(0.0, 16.0, 6.0, 0.0, 74.0, "ALPHA CONVERGENCE")
    html_alpha = build_alert_html(wc, snap, bd_alpha)
    assert (
        f"<b>Wallets:</b> <code>{w_star[:4]}..{w_star[-4:]}</code> 67% (2/3, 2×5x, 0.45 SOL)"
        in html_alpha
    )
    assert f"<code>{w_mid[:4]}..{w_mid[-4:]}</code> 29% (2/7, 1×5x, 0.30 SOL)" in html_alpha
    # Full wallet pubkeys must NEVER appear in the card (only truncated 4..4)
    assert w_star not in html_alpha
    assert w_mid not in html_alpha

    # (b) STEALTH ACCUMULATION, COILED BREAKOUT, REVIVAL (no-SOL summaries)
    wc.alpha_wallet_summaries = chips_nosol[:2]
    for label in ("STEALTH ACCUMULATION", "COILED BREAKOUT", "HIGH CONVICTION REVIVAL"):
        bd = RevivalScoreBreakdown(20.0, 18.0, 8.0, 0.0, 76.0, label)
        card = build_alert_html(wc, snap, bd)
        assert (
            f"<b>Alpha Wallets:</b> <code>{w_star[:4]}..{w_star[-4:]}</code> 67% (2/3, 2×5x)"
            in card
        ), f"Missing Alpha Wallets winrate line in {label}"
        assert f"<code>{w_mid[:4]}..{w_mid[-4:]}</code> 29% (2/7, 1×5x)" in card
        if label != "STEALTH ACCUMULATION":
            assert "🧠 2 Alpha Wallet(s)" in card

    # (c) Omitted cleanly when no alpha wallets bought
    wc.alpha_wallet_hits = 0
    wc.alpha_wallet_summaries = []
    card_none = build_alert_html(
        wc, snap, RevivalScoreBreakdown(20.0, 18.0, 8.0, 0.0, 74.0, "HIGH CONVICTION REVIVAL")
    )
    assert "<b>Alpha Wallets:</b>" not in card_none

    await store.close()


@pytest.mark.asyncio
async def test_ssss_vanity_bot_wallets_demoted_and_blocked_from_alpha(tmp_path: Path) -> None:
    """
    Verifies vanity-grinded `ssss*` / `sSSS*` sniper-bot wallets are:
      - Automatically demoted from `alpha`/`neutral` to `serial_scalper` on `hydrate()`.
      - Never returned by `get_top_alpha_wallets()` even with high apparent WR.
      - Classified into `serial_scalpers` (never `alpha_wallets`) in `classify_buyers()`,
        including unseen brand-new `ssss*` addresses.
      - Never re-promoted by `recompute_reputation_from_outcomes()`.
    """
    store = StateStore(tmp_path / "vanity_bots.sqlite")
    await store.open()
    now = 1_760_070_000.0

    w_bot_lower = "sssssCUP5wgSW3sxjtQNa7u88ytE4st2Z7goX5kKNwi"
    w_bot_mixed = "sSSSsssgBAnBq6ovHf89iKSwe9h2bvLmfbat9v76nbr"
    w_bot_unseen = "sssssNewBotWallet11111111111111111111111111"
    w_clean = _pubkey(260)

    await store.upsert_wallet_reputations(
        [
            (w_bot_lower, "alpha", 3, 0, 2, 1, 70.0, "", now),
            (w_bot_mixed, "alpha", 4, 0, 3, 1, 75.0, "", now),
            (w_clean, "alpha", 4, 0, 2, 1, 60.0, "", now),
        ]
    )
    mint_win = _pubkey(261)
    mint_2 = _pubkey(262)
    mint_3 = _pubkey(263)
    await store.upsert_wallet_token_entries(
        [
            (w_bot_lower, mint_win, now - 600.0, 5000.0, 200.0, 0.0, 0.0, 1, 0),
            (w_bot_lower, mint_2, now - 1200.0, 5000.0, 200.0, 0.0, 0.0, 1, 0),
            (w_bot_lower, mint_3, now - 1800.0, 5000.0, 200.0, 0.0, 0.0, 1, 0),
            (w_clean, mint_win, now - 600.0, 5000.0, 200.0, 0.0, 0.0, 1, 0),
            (w_clean, mint_2, now - 1200.0, 5000.0, 200.0, 0.0, 0.0, 1, 0),
            (w_clean, mint_3, now - 1800.0, 5000.0, 200.0, 0.0, 0.0, 1, 0),
        ]
    )

    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()

    # 1) Both vanity bots were demoted on hydrate() and excluded from live alpha stream
    assert intel.get_top_alpha_wallets(limit=25) == [w_clean]
    reps = await store.get_all_wallet_reputations()
    assert reps[w_bot_lower]["role"] == "serial_scalper"
    assert reps[w_bot_mixed]["role"] == "serial_scalper"
    assert reps[w_clean]["role"] == "alpha"

    # 2) classify_buyers() strips all ssss* wallets (including unseen) as serial_scalpers
    cohort = intel.classify_buyers({w_bot_lower, w_bot_mixed, w_bot_unseen, w_clean})
    assert cohort.alpha_wallets == [w_clean]
    assert {w_bot_lower, w_bot_mixed, w_bot_unseen}.issubset(cohort.serial_scalpers)

    # 3) Winning 5x outcome must NEVER re-promote a ssss* bot back to alpha
    await intel.recompute_reputation_from_outcomes(mint_win, peak_mult=6.0, now_ts=now + 60.0)
    assert intel.get_top_alpha_wallets(limit=25) == [w_clean]
    reps_after = await store.get_all_wallet_reputations()
    assert reps_after[w_bot_lower]["role"] == "serial_scalper"

    await store.close()
