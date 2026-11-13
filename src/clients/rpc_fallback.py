from __future__ import annotations

import logging
from typing import Any
import httpx
from pydantic import SecretStr

from src.models import SwapEvent
from src.rate_limit import AsyncRateGate

logger = logging.getLogger(__name__)


class SolanaRpcFallback:
    """
    Lightweight Alchemy Solana JSON-RPC fallback used ONLY when:
    1) BIRDEYE_API_KEY is not yet configured (or daily CU cap hits 100%), OR
    2) Jupiter `firstPool.createdAt` is null on an ancient SPL token.
    Never logs the RPC URL (which contains the API key path).
    """

    def __init__(
        self,
        rpc_url: SecretStr,
        rate_gate: AsyncRateGate,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._rpc_url = rpc_url
        self._gate = rate_gate
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=10.0)

    @property
    def enabled(self) -> bool:
        val = self._rpc_url.get_secret_value()
        return bool(val and "your-key" not in val and "[REDACTED]" not in val)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def _rpc_call(self, method: str, params: list[Any]) -> Any:
        if not self.enabled:
            return None
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        }
        async with self._gate.acquire():
            try:
                resp = await self._client.post(
                    self._rpc_url.get_secret_value(),
                    json=payload,
                    headers={"Content-Type": "application/json"},
                )
                if resp.status_code == 429:
                    logger.warning("RPC 429 rate limit on %s", method)
                    return None
                resp.raise_for_status()
                body = resp.json()
                return (body or {}).get("result")
            except httpx.HTTPError as exc:
                logger.warning("RPC error on %s: %s", method, type(exc).__name__)
                return None

    async def resolve_pool_or_vault(
        self,
        mint: str,
        graduated_pool: str | None = None,
        first_pool_id: str | None = None,
    ) -> str | None:
        if graduated_pool and graduated_pool != mint:
            return graduated_pool
        if first_pool_id and first_pool_id != mint:
            return first_pool_id

        # Universal fallback: largest SPL token account for a sub-$22k token is its pool/curve vault
        res = await self._rpc_call("getTokenLargestAccounts", [mint])
        values = (res or {}).get("value") if isinstance(res, dict) else None
        if isinstance(values, list) and values:
            top = values[0]
            if isinstance(top, dict) and top.get("address"):
                return str(top["address"])
        return None

    async def get_recent_activity_swaps(
        self,
        mint: str,
        graduated_pool: str | None = None,
        first_pool_id: str | None = None,
        limit: int = 30,
    ) -> tuple[list[SwapEvent], bool]:
        """
        Fetches recent transaction timestamps touching the token's primary pool/vault.
        Since raw signatures don't carry USD values without heavy getTransaction calls,
        successful non-errored txs are assigned nominal meaningful USD ($10) so the
        flatline timestamp delta can still be verified accurately at 0 Birdeye CUs.
        """
        if not self.enabled:
            return [], False

        target = await self.resolve_pool_or_vault(mint, graduated_pool, first_pool_id)
        if not target:
            return [], False

        rows = await self._rpc_call(
            "getSignaturesForAddress", [target, {"limit": min(50, max(5, limit))}]
        )
        if not isinstance(rows, list):
            return [], False

        events: list[SwapEvent] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            if row.get("err") is not None:
                continue
            bt = row.get("blockTime")
            if bt is None:
                continue
            try:
                ts = float(bt)
            except (TypeError, ValueError):
                continue
            sig = str(row.get("signature") or "").strip()
            events.append(
                SwapEvent(
                    tx_hash=sig,
                    timestamp=ts,
                    volume_usd=10.0,  # Above $5 dust floor for timestamp gap calculation
                    side="unknown",
                    owner="",
                )
            )
        events.sort(key=lambda e: e.timestamp, reverse=True)
        return events, True
