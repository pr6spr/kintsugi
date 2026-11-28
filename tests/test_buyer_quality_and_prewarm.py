from __future__ import annotations

import json
from pathlib import Path
import httpx
import pytest
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import TERMINAL_ACCOUNT_MAP, SolanaRpcFallback
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.state import StateStore
from src.telegram import TelegramNotifier
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_buyer_sol_balance_burner_guard_and_terminal_attribution(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "buyer_quality.sqlite"
    cfg = ScannerConfig(db_path=db_file)
    store = StateStore(db_file)
    await store.open()

    t0 = 1_830_000_000.0
    axiom_acct = next(k for k, v in TERMINAL_ACCOUNT_MAP.items() if v == "axiom")
    photon_acct = next(k for k, v in TERMINAL_ACCOUNT_MAP.items() if v == "photon")

    sol_lamports: dict[str, int] = {
        # Burner farm: 5/6 wallets below 0.20 SOL, median = 0.08 SOL (< 0.35)
        "Burner0": 50_000_000,
        "Burner1": 80_000_000,
        "Burner2": 90_000_000,
        "Burner3": 70_000_000,
        "Burner4": 110_000_000,
        "Burner5": 500_000_000,
        # Funded organic buyers: median = 2.5 SOL
        "Org0": 2_000_000_000,
        "Org1": 3_500_000_000,
        "Org2": 1_800_000_000,
        "Org3": 4_200_000_000,
        "Org4": 2_500_000_000,
        "Org5": 1_200_000_000,
    }
    tx_term_map = {
        "sig_org_0": axiom_acct,
        "sig_org_1": photon_acct,
        "sig_org_2": "RandomRawBotProgram111111111111111111111111",
    }
    rpc_methods_called: list[str] = []

    def mock_rpc(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        params = body.get("params") or []
        rpc_methods_called.append(method)
        if method == "getMultipleAccounts":
            addrs = params[0]
            return httpx.Response(
                200,
                json={
                    "result": {
                        "value": [
                            {"lamports": sol_lamports.get(a, 0)} for a in addrs
                        ]
                    }
                },
            )
        if method == "getTransaction":
            sig = params[0]
            acct = tx_term_map.get(sig, "UnknownProgram111")
            return httpx.Response(
                200,
                json={
                    "result": {
                        "transaction": {
                            "message": {
                                "accountKeys": [{"pubkey": acct}]
                            }
                        },
                        "meta": {"loadedAddresses": {"writable": [], "readonly": []}},
                    }
                },
            )
        return httpx.Response(200, json={"result": None})

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_rpc)) as http:
        gate = AsyncRateGate(4, 50.0)
        jup = JupiterClient(SecretStr(""), gate, http_client=http)
        gov = BirdeyeCuGovernor(store)
        be = BirdeyeClient(SecretStr("test-key"), gate, gov, http_client=http)
        rpc = SolanaRpcFallback(SecretStr("https://rpc.example.com/v2/test"), gate, http_client=http)
        cat = CatalystDetector(cfg, store)

        async def _noop(_wc, _s, _bd) -> bool:
            return True

        watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=_noop)

        # 1) Burner-farm buyers rejected with `low_sol_burner_buyers` in 1 `getMultipleAccounts` call
        async def burner_swaps(_m: str, limit: int = 50, offset: int = 0) -> tuple[list[SwapEvent], bool]:
            return [
                SwapEvent(f"sig_b_{i}", t0 - 10.0 + i, 150.0, "buy", f"Burner{i}", 0.000008)
                for i in range(6)
            ], True

        be.get_recent_swaps = burner_swaps  # type: ignore[method-assign]
        snap_burner = TokenSnapshot(
            mint="BurnerMint1",
            symbol="BURN",
            name="Burner Farm",
            mcap=7500.0,
            liquidity=4500.0,
            usd_price=0.0000075,
        )
        wc_b = WatchedCandidate("BurnerMint1", "BURN", "Burner Farm", 300.0, t0 - 100, t0 + 3600, 6000.0, 120.0)
        reject = await watcher.verify_pre_fire_tape(snap_burner, now_ts=t0, wc=wc_b)
        assert reject == "low_sol_burner_buyers"
        assert rpc_methods_called.count("getMultipleAccounts") == 1
        assert wc_b.median_buyer_sol < 0.35

        # 2) Funded organic multi-terminal buyers pass cleanly and record `median_buyer_sol` & `terminal_diversity`
        async def org_swaps(_m: str, limit: int = 50, offset: int = 0) -> tuple[list[SwapEvent], bool]:
            return [
                SwapEvent(f"sig_org_{i}", t0 - 10.0 + i, 180.0 + i * 20.0, "buy", f"Org{i}", 0.000008)
                for i in range(6)
            ], True

        be.get_recent_swaps = org_swaps  # type: ignore[method-assign]
        snap_org = TokenSnapshot(
            mint="OrgMint1",
            symbol="ORG",
            name="Organic Gem",
            mcap=7500.0,
            liquidity=4500.0,
            usd_price=0.0000075,
        )
        wc_o = WatchedCandidate("OrgMint1", "ORG", "Organic Gem", 300.0, t0 - 100, t0 + 3600, 6000.0, 120.0)
        reject_org = await watcher.verify_pre_fire_tape(snap_org, now_ts=t0, wc=wc_o)
        assert reject_org is None
        assert wc_o.median_buyer_sol >= 2.0
        assert wc_o.terminal_diversity == 2  # axiom + photon (unknown excluded)
        assert len(wc_o.ignition_wallets) == 5

    await store.close()


@pytest.mark.asyncio
async def test_enriched_raijin_prewarm_payload_serialization() -> None:
    captured_payloads: list[dict] = []

    def mock_http(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/prewarm":
            captured_payloads.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_http)) as http:
        notifier_enriched = TelegramNotifier(
            bot_token=SecretStr("dummy"),
            chat_id="12345",
            prewarm_url="http://127.0.0.1:43119/v1/prewarm",
            prewarm_enriched=True,
            http_client=http,
        )
        await notifier_enriched._prewarm_raijin(
            "TestMint111",
            symbol="TEST",
            mcap_usd=7200.0,
            liquidity_usd=4500.0,
            price_usd=0.0000072,
            ignition_wallets=["W1", "W2", "W3"],
            alpha_wallet_hits=2,
            setup_type="revival",
            quality_score=84.5,
            extension_risk=28.0,
            suggested_size_mult=1.0,
            pool_address="PoolAddr111",
        )

        notifier_legacy = TelegramNotifier(
            bot_token=SecretStr("dummy"),
            chat_id="12345",
            prewarm_url="http://127.0.0.1:43119/v1/prewarm",
            prewarm_enriched=False,
            http_client=http,
        )
        await notifier_legacy._prewarm_raijin(
            "TestMint222",
            symbol="OLD",
            mcap_usd=7200.0,
            ignition_wallets=["W1"],
            alpha_wallet_hits=1,
            quality_score=80.0,
        )

    assert len(captured_payloads) == 2
    enriched = captured_payloads[0]
    assert enriched["mint"] == "TestMint111"
    assert enriched["ignition_wallets"] == ["W1", "W2", "W3"]
    assert enriched["alpha_wallet_hits"] == 2
    assert enriched["setup_type"] == "revival"
    assert enriched["quality_score"] == 84.5
    assert enriched["extension_risk"] == 28.0
    assert enriched["suggested_size_mult"] == 1.0
    assert enriched["pool_address"] == "PoolAddr111"

    legacy = captured_payloads[1]
    assert legacy["mint"] == "TestMint222"
    assert "ignition_wallets" not in legacy
    assert "alpha_wallet_hits" not in legacy
    assert "quality_score" not in legacy


@pytest.mark.asyncio
async def test_terminal_map_hygiene_null_account_burners_and_funding_root_safety() -> None:
    # 1) Pump.fun protocol fee account must NOT be mislabeled as Photon; Photon vault must be Photon; no fake addresses
    assert "AVmoTthdrX6tKt4nDjco2D775W2YK3sDhxPcMmzUAmTY" not in TERMINAL_ACCOUNT_MAP
    assert TERMINAL_ACCOUNT_MAP.get("AVUCZyuT35YSuj4RH7fwiyPu82Djn2Hfg7y2ND2XcnZH") == "photon"
    assert all("ConnectedAxiom" not in k and not k.startswith("GMGN1111") for k in TERMINAL_ACCOUNT_MAP)

    # 2) Emptied 0-lamport burner accounts (`None` in getMultipleAccounts) count as 0.0 SOL
    # 3) Funding root inspects innerInstructions AND does NOT blame accountKeys[0] on mature (>=20 tx) wallets
    def mock_rpc(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        params = body.get("params") or []
        if method == "getMultipleAccounts":
            return httpx.Response(200, json={"result": {"value": [None, {"lamports": 100_000_000}]}})
        if method == "getSignaturesForAddress":
            addr = params[0]
            if addr == "MatureWallet":
                # 20 txs -> did NOT reach wallet creation tx!
                return httpx.Response(
                    200,
                    json={"result": [{"signature": f"msig_{i}", "err": None} for i in range(20)]},
                )
            if addr == "InnerFundedWallet":
                return httpx.Response(
                    200,
                    json={"result": [{"signature": "isig_0", "err": None}]},
                )
        if method == "getTransaction":
            sig = params[0]
            if sig == "msig_19":
                return httpx.Response(
                    200,
                    json={
                        "result": {
                            "transaction": {
                                "message": {
                                    "accountKeys": [{"pubkey": "SomeSharedRelayerFeePayer"}],
                                    "instructions": [],
                                }
                            },
                            "meta": {"innerInstructions": []},
                        }
                    },
                )
            if sig == "isig_0":
                return httpx.Response(
                    200,
                    json={
                        "result": {
                            "transaction": {
                                "message": {
                                    "accountKeys": [{"pubkey": "DisperseRouter"}],
                                    "instructions": [],
                                }
                            },
                            "meta": {
                                "innerInstructions": [
                                    {
                                        "instructions": [
                                            {
                                                "parsed": {
                                                    "type": "transfer",
                                                    "info": {
                                                        "source": "SybilInnerMaster",
                                                        "destination": "InnerFundedWallet",
                                                    },
                                                }
                                            }
                                        ]
                                    }
                                ]
                            },
                        }
                    },
                )
        return httpx.Response(200, json={"result": None})

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_rpc)) as http:
        gate = AsyncRateGate(4, 50.0)
        rpc = SolanaRpcFallback(SecretStr("https://rpc.example.com/v2/test"), gate, http_client=http)
        bals = await rpc.get_wallets_sol_balances(["EmptyBurner", "SmallBurner"])
        assert bals == {"EmptyBurner": 0.0, "SmallBurner": 0.1}

        assert await rpc.get_wallet_funding_root("MatureWallet") == ""
        assert await rpc.get_wallet_funding_root("InnerFundedWallet") == "SybilInnerMaster"
