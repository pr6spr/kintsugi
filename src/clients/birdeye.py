from __future__ import annotations

import logging
from typing import Any
import httpx
from pydantic import SecretStr

from src.models import SwapEvent
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor

logger = logging.getLogger(__name__)


class BirdeyeClient:
    """
    CU-governed Birdeye REST client tailored for Birdeye Lite ($39/mo, 2.5M CUs, 15 RPS).
    - /defi/v3/token/list: 100 CUs per call
    - /defi/txs/token: ~10 CUs per call
    """

    BASE_URL = "https://public-api.birdeye.so"
    CU_COST_TOKEN_LIST = 100
    CU_COST_TXS_TOKEN = 10

    def __init__(
        self,
        api_key: SecretStr,
        rate_gate: AsyncRateGate,
        cu_governor: BirdeyeCuGovernor,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key
        self._gate = rate_gate
        self._governor = cu_governor
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=12.0)

    @property
    def enabled(self) -> bool:
        return bool(self._api_key.get_secret_value())

    async def can_turbo_sweep(self) -> bool:
        return self.enabled and await self._governor.has_budget(
            "turbo", self.CU_COST_TOKEN_LIST
        )

    async def can_fetch_txs(self) -> bool:
        return self.enabled and await self._governor.has_budget(
            "txs", self.CU_COST_TXS_TOKEN
        )

    async def next_cruise_interval_sec(self, base_interval_sec: float = 95.0) -> float:
        return await self._governor.recommended_cruise_interval_sec(
            base_interval_sec=base_interval_sec,
            cu_cost=self.CU_COST_TOKEN_LIST,
        )

    def update_api_key(self, new_key: SecretStr) -> None:
        self._api_key = new_key

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _headers(self) -> dict[str, str]:
        return {
            "X-API-KEY": self._api_key.get_secret_value(),
            "x-chain": "solana",
            "Accept": "application/json",
        }

    async def list_microcap_candidates(
        self,
        min_mcap: float,
        max_mcap: float,
        min_liquidity: float,
        sort_by: str = "volume_5m_usd",
        limit: int = 100,
        bucket: str = "screener",
        max_recent_listing_time: int | None = None,
        offset: int = 0,
        min_holder: int | None = None,
    ) -> list[str]:
        """
        Server-side bounded microcap query. Returns candidate mint addresses.
        Consumes 100 CUs from either 'screener' (cruise) or 'turbo' (catalyst burst) bucket.
        Passing `max_recent_listing_time` filters out brand-new (<90m) Pump.fun launches
        server-side so all 100 returned slots target >=90m microcaps down to ~$50 5m vol.
        """
        if not self.enabled:
            return []

        if not await self._governor.try_consume(bucket, self.CU_COST_TOKEN_LIST):
            logger.debug("Birdeye %s daily CU cap reached; skipping sweep", bucket)
            return []

        params: dict[str, Any] = {
            "sort_by": sort_by,
            "sort_type": "desc",
            "min_market_cap": int(min_mcap),
            "max_market_cap": int(max_mcap),
            "min_liquidity": int(min_liquidity),
            "offset": max(0, int(offset)),
            "limit": min(100, max(1, limit)),
        }
        if max_recent_listing_time is not None:
            params["max_recent_listing_time"] = int(max_recent_listing_time)
        if min_holder is not None and min_holder > 0:
            params["min_holder"] = int(min_holder)

        async with self._gate.acquire():
            try:
                resp = await self._client.get(
                    f"{self.BASE_URL}/defi/v3/token/list",
                    params=params,
                    headers=self._headers(),
                )
                if resp.status_code == 429:
                    logger.warning("Birdeye 429 rate limit on /defi/v3/token/list")
                    return []
                resp.raise_for_status()
                body = resp.json()
            except httpx.HTTPError as exc:
                logger.warning("Birdeye token/list error: %s", type(exc).__name__)
                return []

        items = ((body or {}).get("data") or {}).get("items") or []
        mints: list[str] = []
        for row in items:
            if isinstance(row, dict):
                addr = str(row.get("address") or "").strip()
                if addr:
                    mints.append(addr)
        return mints

    async def get_recent_swaps(
        self, mint: str, limit: int = 30, offset: int = 0
    ) -> tuple[list[SwapEvent], bool]:
        """
        Fetches recent token swap history to compute exact flatline silence gap
        and unique wakeup buyer wallets. Returns (swaps_newest_first, ok).
        """
        if not self.enabled:
            return [], False

        if not await self._governor.try_consume("txs", self.CU_COST_TXS_TOKEN):
            logger.debug("Birdeye 'txs' daily CU cap reached; falling back to RPC")
            return [], False

        params: dict[str, Any] = {
            "address": mint,
            "offset": offset,
            "limit": min(50, max(1, limit)),
            "tx_type": "swap",
            "sort_type": "desc",
        }

        async with self._gate.acquire():
            try:
                resp = await self._client.get(
                    f"{self.BASE_URL}/defi/txs/token",
                    params=params,
                    headers=self._headers(),
                )
                if resp.status_code == 429:
                    logger.warning("Birdeye 429 on /defi/txs/token")
                    return [], False
                resp.raise_for_status()
                body = resp.json()
            except httpx.HTTPError as exc:
                logger.warning("Birdeye txs/token error: %s", type(exc).__name__)
                return [], False

        items = ((body or {}).get("data") or {}).get("items") or []
        swaps: list[SwapEvent] = []
        for row in items:
            if not isinstance(row, dict):
                continue
            ts_raw = row.get("blockUnixTime") or row.get("block_unix_time") or 0
            try:
                ts = float(ts_raw)
            except (TypeError, ValueError):
                continue
            if ts <= 0:
                continue

            # Extract USD value across Birdeye v1/v3 swap formats
            vol_usd = 0.0
            for k in ("volumeUSD", "volume_usd", "txs_usd"):
                if row.get(k) is not None:
                    try:
                        vol_usd = abs(float(row[k]))
                        break
                    except (TypeError, ValueError):
                        pass

            if vol_usd == 0.0:
                # Derive from quote/base leg uiAmount * price if volumeUSD omitted
                for leg_key in ("quote", "base", "from", "to"):
                    leg = row.get(leg_key)
                    if isinstance(leg, dict):
                        amt = leg.get("uiAmount") or leg.get("ui_amount") or 0
                        price = leg.get("price") or leg.get("nearestPrice") or 0
                        try:
                            val = abs(float(amt) * float(price))
                            if val > vol_usd:
                                vol_usd = val
                        except (TypeError, ValueError):
                            pass

            side_raw = str(row.get("side") or "").lower().strip()
            if side_raw not in ("buy", "sell"):
                to_leg = row.get("to") if isinstance(row.get("to"), dict) else {}
                if str(to_leg.get("address") or "") == mint:
                    side_raw = "buy"
                else:
                    side_raw = "unknown"

            owner = str(row.get("owner") or row.get("source") or "").strip()
            tx_hash = str(row.get("txHash") or row.get("tx_hash") or "").strip()

            token_price_usd = 0.0
            for leg_key in ("base", "quote", "from", "to"):
                leg = row.get(leg_key)
                if isinstance(leg, dict) and str(leg.get("address") or "") == mint:
                    raw_px = leg.get("price") or leg.get("nearestPrice") or 0
                    try:
                        px_val = float(raw_px)
                    except (TypeError, ValueError):
                        px_val = 0.0
                    if px_val > 0.0:
                        token_price_usd = px_val
                        break
                    amt_raw = leg.get("uiAmount") or leg.get("ui_amount") or 0
                    try:
                        amt_val = abs(float(amt_raw))
                    except (TypeError, ValueError):
                        amt_val = 0.0
                    if vol_usd > 0.0 and amt_val > 0.0:
                        token_price_usd = vol_usd / amt_val
                        break

            swaps.append(
                SwapEvent(
                    tx_hash=tx_hash,
                    timestamp=ts,
                    volume_usd=vol_usd,
                    side=side_raw,
                    owner=owner,
                    price_usd=token_price_usd,
                )
            )

        swaps.sort(key=lambda s: s.timestamp, reverse=True)
        return swaps, True
