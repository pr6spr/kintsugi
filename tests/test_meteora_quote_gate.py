from __future__ import annotations

from pathlib import Path
import httpx
import pytest
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import TokenSnapshot
from src.prefilter import evaluate_prefilter
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.state import StateStore
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_meteora_quote_gate_blocks_illiquid_dlmm_and_passes_liquid_dbc(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "meteora_gate.sqlite"
    store = StateStore(db_file)
    await store.open()
    t0 = 1_850_000_000.0

    # Mock Jupiter /swap/v1/quote + DexScreener /tokens/v1/solana
    def mock_http(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "/swap/v1/quote" in url:
            in_m = request.url.params.get("inputMint", "")
            out_m = request.url.params.get("outputMint", "")
            amt = int(request.url.params.get("amount", "0"))
            # Liquid Meteora DBC / DAMM v2 pool: 2 SOL -> tokens -> 1.90 SOL (5.0% roundtrip loss <= 12%)
            if out_m == "LiquidMeteoraDbcMint":
                return httpx.Response(200, json={"outAmount": str(amt * 100)})
            if in_m == "LiquidMeteoraDbcMint":
                return httpx.Response(200, json={"outAmount": str(int((amt // 100) * 0.95))})
            # Single-sided DLMM trap: 2 SOL -> tokens -> 1.40 SOL (30.0% roundtrip loss > 12%)
            if out_m == "IlliquidDlmmTrapMint":
                return httpx.Response(200, json={"outAmount": str(amt * 100)})
            if in_m == "IlliquidDlmmTrapMint":
                return httpx.Response(200, json={"outAmount": str(int((amt // 100) * 0.70))})
            return httpx.Response(404)
        if "/tokens/v1/solana/" in url:
            mint = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(
                200,
                json=[
                    {
                        "dexId": "meteora",
                        "baseToken": {"address": mint},
                        "liquidity": {"usd": 6500.0},
                        "volume": {"m5": 1500.0},
                    }
                ],
            )
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_http)) as http:
        gate = AsyncRateGate(4, 50.0)
        jup = JupiterClient(SecretStr("test-jup"), gate, http_client=http)
        gov = BirdeyeCuGovernor(store)
        be = BirdeyeClient(SecretStr(""), gate, gov, http_client=http)
        rpc = SolanaRpcFallback(SecretStr(""), gate, http_client=http)

        # 1) Direct round-trip quote checks
        ok_liq, loss_liq = await jup.check_roundtrip_liquidity(
            "LiquidMeteoraDbcMint", max_loss_pct=12.0, now_ts=t0
        )
        assert ok_liq is True
        assert loss_liq == pytest.approx(5.0, abs=0.1)

        ok_trap, loss_trap = await jup.check_roundtrip_liquidity(
            "IlliquidDlmmTrapMint", max_loss_pct=12.0, now_ts=t0
        )
        assert ok_trap is False
        assert loss_trap == pytest.approx(30.0, abs=0.1)

        snap_dbc = TokenSnapshot(
            mint="LiquidMeteoraDbcMint",
            symbol="BAGS",
            name="Liquid Bags Runner",
            mcap=7200.0,
            liquidity=4800.0,
            usd_price=0.0000072,
            created_at_ts=t0 - 6 * 3600.0,
            launchpad="bags.fun",
            vol_5m=1200.0,
            buy_vol_5m=1050.0,
            sell_vol_5m=150.0,
            vol_1h=1200.0,
            vol_24h=1200.0,
            price_change_5m=25.0,
            price_change_1h=25.0,
        )
        snap_trap = TokenSnapshot(
            mint="IlliquidDlmmTrapMint",
            symbol="TRAP",
            name="DLMM Trap",
            mcap=7200.0,
            liquidity=4800.0,
            usd_price=0.0000072,
            created_at_ts=t0 - 6 * 3600.0,
            launchpad="meteora-dlmm",
            vol_5m=1200.0,
            buy_vol_5m=1050.0,
            sell_vol_5m=150.0,
            vol_1h=1200.0,
            vol_24h=1200.0,
            price_change_5m=25.0,
            price_change_1h=25.0,
        )

        # 2) Legacy mode (`meteora_quote_gate_enabled=False`): blanket-blocks both
        cfg_legacy = ScannerConfig(
            db_path=db_file, avoid_meteora=True, meteora_quote_gate_enabled=False
        )
        assert evaluate_prefilter(snap_dbc, cfg_legacy, store, now_ts=t0).reason == "meteora_launchpad"
        cat_l = CatalystDetector(cfg_legacy, store)

        async def _noop(_wc, _s, _bd) -> bool:
            return True

        w_legacy = RevivalWatcher(
            cfg_legacy, store, jup, be, rpc, cat_l, on_alert=_noop, dex_http_client=http
        )
        assert await w_legacy.check_meteora_gate(snap_dbc.mint, snap_dbc, t0) == "meteora_pool"

        # 3) Smart Quote-Gate mode (`meteora_quote_gate_enabled=True`):
        #    passes liquid DBC/DAMM v2 (<12% loss), blocks DLMM trap (`meteora_illiquid_roundtrip`)!
        cfg_smart = ScannerConfig(
            db_path=db_file,
            avoid_meteora=True,
            meteora_quote_gate_enabled=True,
            meteora_max_roundtrip_loss_pct=12.0,
        )
        assert evaluate_prefilter(snap_dbc, cfg_smart, store, now_ts=t0).passed is True
        cat_s = CatalystDetector(cfg_smart, store)
        w_smart = RevivalWatcher(
            cfg_smart, store, jup, be, rpc, cat_s, on_alert=_noop, dex_http_client=http
        )
        assert await w_smart.check_meteora_gate(snap_dbc.mint, snap_dbc, t0) is None
        assert (
            await w_smart.check_meteora_gate(snap_trap.mint, snap_trap, t0)
            == "meteora_illiquid_roundtrip"
        )

    # 4) Transient 429/500 on Jupiter Quote MUST NOT poison the 10m cache!
    attempts = {"n": 0}

    def mock_flaky_quote(request: httpx.Request) -> httpx.Response:
        if "/swap/v1/quote" in str(request.url):
            attempts["n"] += 1
            if attempts["n"] == 1:
                return httpx.Response(429)
            amt = int(request.url.params.get("amount", "0"))
            if request.url.params.get("outputMint") == "FlakyMint":
                return httpx.Response(200, json={"outAmount": str(amt * 100)})
            return httpx.Response(200, json={"outAmount": str(int((amt // 100) * 0.96))})
        return httpx.Response(200, json=[])

    async with httpx.AsyncClient(transport=httpx.MockTransport(mock_flaky_quote)) as http2:
        gate2 = AsyncRateGate(4, 50.0)
        jup2 = JupiterClient(SecretStr("test-jup"), gate2, http_client=http2)
        ok1, _ = await jup2.check_roundtrip_liquidity("FlakyMint", max_loss_pct=12.0, now_ts=t0)
        assert ok1 is False
        ok2, loss2 = await jup2.check_roundtrip_liquidity("FlakyMint", max_loss_pct=12.0, now_ts=t0 + 1.0)
        assert ok2 is True
        assert loss2 == pytest.approx(4.0, abs=0.1)

    await store.close()
