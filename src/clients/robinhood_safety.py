from __future__ import annotations

from dataclasses import dataclass
import logging
import time
from typing import Any
import httpx

from src.clients.robinhood_rpc import TOPIC_TRANSFER, ZERO_ADDR
from src.rate_limit import AsyncRateGate

logger = logging.getLogger(__name__)

KYBER_ROBINHOOD_API = "https://aggregator-api.kyberswap.com/robinhood/api/v1"
KYBER_NATIVE_ETH = "0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE"
PROBE_EOA = "0x0000000000000000000000000000000000c0ffee"
DEAD_ADDRS = frozenset(
    {
        ZERO_ADDR,
        "0x000000000000000000000000000000000000dead",
        "0x0000000000000000000000000000000000000001",
    }
)
EIP1967_IMPL_SLOT = (
    "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"
)


@dataclass(slots=True)
class RobinhoodAuditResult:
    passed: bool
    reason: str
    buy_tax_pct: float = 0.0
    sell_tax_pct: float = 0.0
    roundtrip_tax_bps: int = 0
    owner_renounced: bool = True
    is_proxy: bool = False

    def format_audit_html(self, dex_id: str = "") -> str:
        owner_str = "Renounced" if self.owner_renounced else "Active ⚠️"
        proxy_part = " | Proxy ⚠️" if self.is_proxy else ""
        venue_str = f" | Venue {dex_id}" if dex_id else ""
        return (
            f"<b>Audit:</b> Tax {self.buy_tax_pct:.1f}%/{self.sell_tax_pct:.1f}% | "
            f"Owner {owner_str}{proxy_part}{venue_str}"
        )


def _extract_addr_from_32b(hex_data: str | None) -> str:
    if not isinstance(hex_data, str) or len(hex_data) < 42:
        return ZERO_ADDR
    clean = hex_data.removeprefix("0x").removeprefix("0X")
    if len(clean) < 40:
        return ZERO_ADDR
    return ("0x" + clean[-40:]).lower()


class RobinhoodSafetyInspector:
    """
    Pre-fire EVM anti-rug, honeypot, and transfer-tax inspector for Robinhood Chain (`chainId = 4663`):
      1. Batched RPC check of `owner()`, `getOwner()`, and EIP-1967 upgradeable proxy slot.
      2. Live KyberSwap route + state-chained `eth_simulateV1` (`[buy, approve, sell]`) probe
         against `https://rpc.mainnet.chain.robinhood.com`, blocking unsellable honeypots and
         tokens exceeding `max_tax_bps` per side (`500 bps = 5.0%` default).
    """

    CACHE_TTL_SEC = 600.0
    PROBE_ETH_WEI = 2 * 10**15  # 0.002 ETH (~$3.50-$5.00 probe)

    def __init__(
        self,
        rpc_url: str,
        rpc_gate: AsyncRateGate,
        max_tax_bps: int = 500,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._rpc_url = rpc_url.strip()
        self._rpc_gate = rpc_gate
        self._max_tax_bps = max(0, int(max_tax_bps))
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=10.0)
        self._kyber_gate = AsyncRateGate(max_concurrency=2, max_rps=2.5)
        self._cache: dict[str, tuple[RobinhoodAuditResult, float]] = {}

    async def close(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    async def _inspect_contract_ownership(self, token_addr: str) -> tuple[bool, bool]:
        """Returns `(owner_renounced, is_proxy)` via a single JSON-RPC batch."""
        addr = token_addr.lower()
        batch = [
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_call",
                "params": [{"to": addr, "data": "0x8da5cb5b"}, "latest"],  # owner()
            },
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "eth_call",
                "params": [{"to": addr, "data": "0x893d20e8"}, "latest"],  # getOwner()
            },
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "eth_getStorageAt",
                "params": [addr, EIP1967_IMPL_SLOT, "latest"],
            },
        ]
        try:
            async with self._rpc_gate.acquire():
                resp = await self._http.post(self._rpc_url, json=batch)
            if resp.status_code != 200 or not isinstance(resp.json(), list):
                return True, False
            by_id = {
                int(item.get("id", 0)): item.get("result")
                for item in resp.json()
                if isinstance(item, dict)
            }
            owner1 = _extract_addr_from_32b(by_id.get(1))
            owner2 = _extract_addr_from_32b(by_id.get(2))
            impl = _extract_addr_from_32b(by_id.get(3))
            eff_owner = owner1 if owner1 != ZERO_ADDR else owner2
            renounced = eff_owner in DEAD_ADDRS
            is_proxy = impl not in DEAD_ADDRS
            return renounced, is_proxy
        except Exception as exc:
            logger.debug("Ownership RPC check error: %s", type(exc).__name__)
            return True, False

    async def _kyber_get_route(
        self, token_in: str, token_out: str, amount_in: int
    ) -> dict[str, Any] | None:
        async with self._kyber_gate.acquire():
            try:
                resp = await self._http.get(
                    f"{KYBER_ROBINHOOD_API}/routes",
                    params={
                        "tokenIn": token_in,
                        "tokenOut": token_out,
                        "amountIn": str(amount_in),
                    },
                    headers={"x-client-id": "kintsugi-scanner"},
                )
                if resp.status_code != 200:
                    return None
                return ((resp.json() or {}).get("data") or {}).get("routeSummary")
            except Exception:
                return None

    async def _kyber_build_route(
        self, route_summary: dict[str, Any], slippage_bps: int = 2500
    ) -> dict[str, Any] | None:
        async with self._kyber_gate.acquire():
            try:
                resp = await self._http.post(
                    f"{KYBER_ROBINHOOD_API}/route/build",
                    json={
                        "routeSummary": route_summary,
                        "sender": PROBE_EOA,
                        "recipient": PROBE_EOA,
                        "slippageTolerance": slippage_bps,
                    },
                    headers={"x-client-id": "kintsugi-scanner"},
                )
                if resp.status_code != 200:
                    return None
                return (resp.json() or {}).get("data")
            except Exception:
                return None

    async def audit_token(
        self,
        token_addr: str,
        liquidity_usd: float = 0.0,
        now_ts: float | None = None,
    ) -> RobinhoodAuditResult:
        now = now_ts if now_ts is not None else time.time()
        addr = token_addr.strip().lower()
        cached = self._cache.get(addr)
        if cached is not None and now < cached[1]:
            return cached[0]

        owner_renounced, is_proxy = await self._inspect_contract_ownership(addr)

        # 1) Fetch KyberSwap buy route (0.002 ETH -> token)
        amt_in = self.PROBE_ETH_WEI
        rs_buy = await self._kyber_get_route(KYBER_NATIVE_ETH, addr, amt_in)
        if not isinstance(rs_buy, dict) or not rs_buy.get("amountOut"):
            res = RobinhoodAuditResult(
                passed=False,
                reason="evm_no_buy_route",
                owner_renounced=owner_renounced,
                is_proxy=is_proxy,
            )
            self._cache[addr] = (res, now + 120.0)
            return res

        expected_out = int(rs_buy["amountOut"])
        if expected_out <= 0:
            res = RobinhoodAuditResult(
                passed=False,
                reason="evm_honeypot",
                owner_renounced=owner_renounced,
                is_proxy=is_proxy,
            )
            self._cache[addr] = (res, now + 300.0)
            return res

        built_buy = await self._kyber_build_route(rs_buy, slippage_bps=2500)
        if not isinstance(built_buy, dict) or not built_buy.get("data"):
            res = RobinhoodAuditResult(
                passed=False,
                reason="evm_buy_build_failed",
                owner_renounced=owner_renounced,
                is_proxy=is_proxy,
            )
            self._cache[addr] = (res, now + 120.0)
            return res

        # 2) Build reverse sell route for 80% of expected_out (absorbs up to 20% buy tax cleanly
        #    so the sell call does not revert on balance shortfall before we measure exact taxes!)
        sell_amt = max(1, (expected_out * 80) // 100)
        rs_sell = await self._kyber_get_route(addr, KYBER_NATIVE_ETH, sell_amt)
        if not isinstance(rs_sell, dict) or not rs_sell.get("amountOut"):
            res = RobinhoodAuditResult(
                passed=False,
                reason="evm_honeypot",
                owner_renounced=owner_renounced,
                is_proxy=is_proxy,
            )
            self._cache[addr] = (res, now + 300.0)
            return res

        built_sell = await self._kyber_build_route(rs_sell, slippage_bps=2500)
        if not isinstance(built_sell, dict) or not built_sell.get("data"):
            res = RobinhoodAuditResult(
                passed=False,
                reason="evm_honeypot",
                owner_renounced=owner_renounced,
                is_proxy=is_proxy,
            )
            self._cache[addr] = (res, now + 300.0)
            return res

        router = str(built_buy.get("routerAddress") or built_sell.get("routerAddress") or "").lower()
        approve_data = (
            "0x095ea7b3" + router.removeprefix("0x").rjust(64, "0") + ("f" * 64)
        )

        # 3) State-chained `eth_simulateV1` [buy, approve, sell] on Robinhood Nitro sequencer
        sim_payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_simulateV1",
            "params": [
                {
                    "blockStateCalls": [
                        {
                            "stateOverrides": {
                                PROBE_EOA: {"balance": hex(10 * 10**18)}
                            },
                            "calls": [
                                {
                                    "from": PROBE_EOA,
                                    "to": router,
                                    "value": hex(amt_in),
                                    "data": built_buy["data"],
                                },
                                {
                                    "from": PROBE_EOA,
                                    "to": addr,
                                    "data": approve_data,
                                },
                                {
                                    "from": PROBE_EOA,
                                    "to": router,
                                    "data": built_sell["data"],
                                },
                            ],
                        }
                    ],
                    "validation": False,
                    "traceTransfers": True,
                },
                "latest",
            ],
        }

        actual_bought = 0
        eth_returned = 0
        sim_ok = False
        try:
            async with self._rpc_gate.acquire():
                sim_resp = await self._http.post(self._rpc_url, json=sim_payload)
            sim_json = sim_resp.json() if sim_resp.status_code == 200 else {}
            blocks = sim_json.get("result")
            if isinstance(blocks, list) and blocks:
                calls_res = (blocks[0] or {}).get("calls") or []
                if len(calls_res) == 3:
                    statuses = [str(c.get("status") or "0x0") for c in calls_res]
                    if statuses != ["0x1", "0x1", "0x1"]:
                        res = RobinhoodAuditResult(
                            passed=False,
                            reason="evm_honeypot",
                            roundtrip_tax_bps=10000,
                            owner_renounced=owner_renounced,
                            is_proxy=is_proxy,
                        )
                        self._cache[addr] = (res, now + 600.0)
                        return res

                    # Sum ERC-20 Transfer(any -> PROBE_EOA) of `addr` in Call 0
                    probe_topic = "0x" + PROBE_EOA.removeprefix("0x").rjust(64, "0")
                    for lg in calls_res[0].get("logs") or []:
                        topics = lg.get("topics") or []
                        if (
                            str(lg.get("address") or "").lower() == addr
                            and len(topics) >= 3
                            and str(topics[0]).lower() == TOPIC_TRANSFER
                            and str(topics[2]).lower() == probe_topic
                        ):
                            actual_bought += int(str(lg.get("data") or "0x0"), 16)
                    if actual_bought <= 0 and calls_res[0].get("returnData"):
                        ret0 = str(calls_res[0]["returnData"]).removeprefix("0x")
                        if len(ret0) >= 64:
                            actual_bought = int(ret0[:64], 16)

                    ret2 = str(calls_res[2].get("returnData") or "").removeprefix("0x")
                    if len(ret2) >= 64:
                        eth_returned = int(ret2[:64], 16)
                    sim_ok = actual_bought > 0 and eth_returned > 0
        except Exception as exc:
            logger.debug("eth_simulateV1 probe error: %s", type(exc).__name__)

        if not sim_ok:
            # Stateless Kyber quote-retention fallback if RPC node skipped traceTransfers
            in_usd = float(rs_buy.get("amountInUsd") or 0.0)
            out_back_wei = int(rs_sell.get("amountOut") or 0)
            full_eth_back = (out_back_wei * 100) // 80
            if in_usd <= 0.0 or full_eth_back <= 0:
                res = RobinhoodAuditResult(
                    passed=False,
                    reason="evm_honeypot",
                    owner_renounced=owner_renounced,
                    is_proxy=is_proxy,
                )
                self._cache[addr] = (res, now + 300.0)
                return res
            raw_loss_bps = max(
                0, int(round((1.0 - (full_eth_back / float(amt_in))) * 10000.0))
            )
            buy_tax_bps = 0
        else:
            # Exact state-chained round-trip retention scaling `eth_returned` by `actual_bought / sell_amt`
            full_eth_back_f = float(eth_returned) * (float(actual_bought) / float(sell_amt))
            raw_loss_bps = max(
                0, int(round((1.0 - (full_eth_back_f / float(amt_in))) * 10000.0))
            )
            buy_shortfall_bps = max(
                0,
                int(round((1.0 - (float(actual_bought) / float(expected_out))) * 10000.0)),
            )
            buy_tax_bps = buy_shortfall_bps

        # Subtract expected AMM hop fees (2 hops * ~60-90 bps for v3/v4 pools + tiny probe impact on thin LP)
        impact_allowance_bps = 180
        if 0.0 < liquidity_usd < 4000.0:
            impact_allowance_bps = 260
        net_rt_tax_bps = max(0, raw_loss_bps - impact_allowance_bps)

        if buy_tax_bps > 50:
            est_buy_bps = buy_tax_bps
            est_sell_bps = max(0, net_rt_tax_bps - est_buy_bps)
        else:
            # When Kyber pre-accounted FOT in expected_out, split net round-trip tax evenly for display
            est_buy_bps = net_rt_tax_bps // 2
            est_sell_bps = net_rt_tax_bps - est_buy_bps

        # Allow small 50 bps estimation tolerance around `max_tax_bps` per side (and `2 * max_tax_bps` round-trip)
        passed = (
            est_buy_bps <= self._max_tax_bps + 50
            and est_sell_bps <= self._max_tax_bps + 50
            and net_rt_tax_bps <= (2 * self._max_tax_bps) + 80
        )
        res = RobinhoodAuditResult(
            passed=passed,
            reason="ok" if passed else "high_swap_tax",
            buy_tax_pct=est_buy_bps / 100.0,
            sell_tax_pct=est_sell_bps / 100.0,
            roundtrip_tax_bps=net_rt_tax_bps,
            owner_renounced=owner_renounced,
            is_proxy=is_proxy,
        )
        self._cache[addr] = (res, now + self.CACHE_TTL_SEC)
        return res
