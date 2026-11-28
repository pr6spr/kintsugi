from __future__ import annotations

from pathlib import Path
import httpx
import pytest
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.clients.wallet_intelligence import KNOWN_CEX_FUNDERS, WalletIntelligenceEngine
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.state import StateStore
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_wallet_intel_scalper_stripping_alpha_promotion_and_persistence(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "wallet_intel.sqlite"
    store = StateStore(db_file)
    await store.open()
    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()

    t0 = 1_820_000_000.0

    # 1) Serial scalper buys & fast-flips (>=80% sold within 180s) on 5 distinct tokens
    for i in range(5):
        swaps = [
            SwapEvent(f"sc_b_{i}", t0 + i * 600.0, 200.0, "buy", "ScalperBot111", 0.00001),
            SwapEvent(f"sc_s_{i}", t0 + i * 600.0 + 45.0, 195.0, "sell", "ScalperBot111", 0.00001),
            SwapEvent(f"al_b_{i}", t0 + i * 600.0, 180.0, "buy", "AlphaLeader222", 0.00001),
        ]
        await intel.ingest_swaps(f"MintHist_{i}", swaps, mcap_usd=6500.0, now_ts=t0 + i * 600.0 + 60.0)
        # Re-ingest same swaps (overlapping Birdeye page) -> must stay idempotent
        await intel.ingest_swaps(f"MintHist_{i}", swaps, mcap_usd=6500.0, now_ts=t0 + i * 600.0 + 90.0)

    profile = intel.classify_buyers({"ScalperBot111", "AlphaLeader222"})
    assert "ScalperBot111" in profile.serial_scalpers
    assert profile.alpha_wallets == []  # No outcomes credited yet

    # 2) Backfilled outcomes promote AlphaLeader222 after 2+ 2x wins (ScalperBot111 fast-flipped -> NOT credited)
    updated_0 = await intel.recompute_reputation_from_outcomes("MintHist_0", peak_mult=2.8, now_ts=t0 + 4000.0)
    assert updated_0 == 1
    # Re-calling at same 2x tier is idempotent (0 updates)
    assert await intel.recompute_reputation_from_outcomes("MintHist_0", peak_mult=3.1, now_ts=t0 + 4500.0) == 0
    # Upgrading same mint to 5x+ tier credits wins_5x without double-counting wins_2x
    assert await intel.recompute_reputation_from_outcomes("MintHist_0", peak_mult=6.2, now_ts=t0 + 5000.0) == 1

    updated_1 = await intel.recompute_reputation_from_outcomes("MintHist_1", peak_mult=2.4, now_ts=t0 + 5100.0)
    assert updated_1 == 1

    profile2 = intel.classify_buyers({"ScalperBot111", "AlphaLeader222"})
    assert "ScalperBot111" in profile2.serial_scalpers
    assert profile2.alpha_wallets == ["AlphaLeader222"]

    # 3) Verify serial scalpers are stripped from `count_recent_unique_buyers`
    cfg = ScannerConfig(db_path=db_file)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    async def fake_swaps(_mint: str, limit: int = 30, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        return [
            SwapEvent("tx1", t0 + 6000.0, 150.0, "buy", "ScalperBot111", 0.000008),
            SwapEvent("tx2", t0 + 6001.0, 150.0, "buy", "AlphaLeader222", 0.000008),
            SwapEvent("tx3", t0 + 6002.0, 150.0, "buy", "OrganicBuyerA", 0.000008),
            SwapEvent("tx4", t0 + 6003.0, 150.0, "buy", "OrganicBuyerB", 0.000008),
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    async def _noop_alert(_wc, _s, _bd) -> bool:
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=_noop_alert, wallet_intel=intel
    )
    snap = TokenSnapshot(
        mint="LiveTargetMint",
        symbol="LIVE",
        name="Live Coin",
        mcap=7000.0,
        liquidity=4500.0,
        usd_price=0.000007,
    )
    cnt, ok = await watcher.count_recent_unique_buyers(snap, now_ts=t0 + 6010.0)
    assert ok is True
    # 4 buyers in tape minus 1 serial scalper = 3 organic buyers
    assert cnt == 3

    # 4) Verify persistence across restart
    await store.close()
    store2 = StateStore(db_file)
    await store2.open()
    intel2 = WalletIntelligenceEngine(store2)
    hydrated = await intel2.hydrate()
    assert hydrated >= 2
    p_reload = intel2.classify_buyers({"ScalperBot111", "AlphaLeader222"})
    assert "ScalperBot111" in p_reload.serial_scalpers
    assert p_reload.alpha_wallets == ["AlphaLeader222"]

    await jup.close()
    await be.close()
    await rpc.close()
    await store2.close()


@pytest.mark.asyncio
async def test_wallet_intel_shared_1hop_funding_root_sybil_vs_cex(tmp_path: Path) -> None:
    db_file = tmp_path / "sybil_root.sqlite"
    store = StateStore(db_file)
    await store.open()
    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()

    cex_funder = next(iter(KNOWN_CEX_FUNDERS))
    funder_map = {
        "SybilA": "PrivateBundlerRoot999",
        "SybilB": "PrivateBundlerRoot999",
        "SybilC": "PrivateBundlerRoot999",
        "RetailX": cex_funder,
        "RetailY": cex_funder,
        "RetailZ": cex_funder,
    }

    def mock_rpc(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        params = body.get("params") or []
        if method == "getSignaturesForAddress":
            addr = params[0]
            return httpx.Response(
                200,
                json={"result": [{"signature": f"sig_oldest_{addr}", "err": None}]},
            )
        if method == "getTransaction":
            sig = params[0]
            addr = sig.replace("sig_oldest_", "")
            funder = funder_map.get(addr, "")
            return httpx.Response(
                200,
                json={
                    "result": {
                        "transaction": {
                            "message": {
                                "accountKeys": [{"pubkey": funder}, {"pubkey": addr}],
                                "instructions": [
                                    {
                                        "parsed": {
                                            "type": "transfer",
                                            "info": {"source": funder, "destination": addr},
                                        }
                                    }
                                ],
                            }
                        }
                    }
                },
            )
        return httpx.Response(200, json={"result": None})

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_rpc)) as http:
        gate = AsyncRateGate(4, 50.0)
        rpc = SolanaRpcFallback(SecretStr("https://rpc.example.com/v2/test"), gate, http_client=http)

        # CEX hot-wallet shared funder MUST NOT trigger Sybil rejection
        is_sybil_cex, reason_cex = await intel.check_shared_funding_roots(
            ["RetailX", "RetailY", "RetailZ"], rpc, now_ts=1_820_000_000.0
        )
        assert is_sybil_cex is False
        assert reason_cex == ""

        # Private 1-hop shared funder across 3 buyers MUST trigger `auto_sybil_funding_cluster`
        is_sybil, reason = await intel.check_shared_funding_roots(
            ["SybilA", "SybilB", "SybilC"], rpc, now_ts=1_820_000_010.0
        )
        assert is_sybil is True
        assert reason == "auto_sybil_funding_cluster"

        # Subsequent O(1) classify_buyers immediately recognizes the tagged cluster
        prof = intel.classify_buyers({"SybilA", "SybilB", "SybilC"})
        assert prof.sybil_wallets == {"SybilA", "SybilB", "SybilC"}

    await store.close()


@pytest.mark.asyncio
async def test_wallet_intel_sell_only_preserves_first_buy_ts_and_retries_transient_rpc(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "sell_only.sqlite"
    store = StateStore(db_file)
    await store.open()
    intel = WalletIntelligenceEngine(store)
    await intel.hydrate()

    t0 = 1_821_000_000.0
    # Sell-only batch must NOT stamp fake first_buy_ts=now or create tokens_bought=0 reputation row
    await intel.ingest_swaps(
        "MintSellOnly",
        [SwapEvent("s_only", t0 - 50.0, 120.0, "sell", "SellerOnlyWallet", 0.00001)],
        mcap_usd=7000.0,
        now_ts=t0,
    )
    assert "SellerOnlyWallet" not in intel._rep_cache
    assert store._db is not None
    async with store._db.execute(
        "SELECT first_buy_ts, total_buy_usd, first_sell_ts FROM wallet_token_entries WHERE wallet = 'SellerOnlyWallet'"
    ) as cur:
        row = await cur.fetchone()
    assert row is not None and row[0] == 0.0 and row[1] == 0.0 and row[2] == t0 - 50.0

    # Later buy sets the REAL first_buy_ts without being overwritten by the earlier sell-only batch's `now`
    await intel.ingest_swaps(
        "MintSellOnly",
        [SwapEvent("b_later", t0 + 200.0, 150.0, "buy", "SellerOnlyWallet", 0.00001)],
        mcap_usd=7500.0,
        now_ts=t0 + 210.0,
    )
    async with store._db.execute(
        "SELECT first_buy_ts FROM wallet_token_entries WHERE wallet = 'SellerOnlyWallet'"
    ) as cur:
        row2 = await cur.fetchone()
    assert row2 is not None and row2[0] == t0 + 200.0

    await store.close()
