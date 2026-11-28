from __future__ import annotations

import asyncio
import logging
from datetime import datetime
import time
from typing import Any
import httpx
from pydantic import SecretStr

from src.models import NewLaunchEvent, TokenSnapshot
from src.rate_limit import AsyncRateGate

logger = logging.getLogger(__name__)


def parse_iso_ts(raw: Any) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val / 1000.0 if val > 1e12 else val
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None
        try:
            if s.endswith("Z"):
                s = s[:-1] + "+00:00"
            return datetime.fromisoformat(s).timestamp()
        except ValueError:
            return None
    return None


def _f(d: dict[str, Any] | None, key: str, default: float = 0.0) -> float:
    if not d:
        return default
    v = d.get(key)
    if v is None:
        return default
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def _i(d: dict[str, Any] | None, key: str, default: int = 0) -> int:
    if not d:
        return default
    v = d.get(key)
    if v is None:
        return default
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def parse_jupiter_token(item: dict[str, Any]) -> TokenSnapshot | None:
    mint = str(item.get("id") or "").strip()
    if not mint:
        return None

    first_pool = item.get("firstPool") if isinstance(item.get("firstPool"), dict) else {}
    created_ts = parse_iso_ts(first_pool.get("createdAt")) or parse_iso_ts(item.get("createdAt"))

    s5 = item.get("stats5m") if isinstance(item.get("stats5m"), dict) else {}
    s1 = item.get("stats1h") if isinstance(item.get("stats1h"), dict) else {}
    s6 = item.get("stats6h") if isinstance(item.get("stats6h"), dict) else {}
    s24 = item.get("stats24h") if isinstance(item.get("stats24h"), dict) else {}
    audit = item.get("audit") if isinstance(item.get("audit"), dict) else {}

    buy_5m = _f(s5, "buyVolume")
    sell_5m = _f(s5, "sellVolume")
    vol_5m = buy_5m + sell_5m

    buy_1h = _f(s1, "buyVolume")
    sell_1h = _f(s1, "sellVolume")
    vol_1h = buy_1h + sell_1h

    buy_6h = _f(s6, "buyVolume")
    sell_6h = _f(s6, "sellVolume")
    vol_6h = buy_6h + sell_6h

    vol_24h = _f(s24, "buyVolume") + _f(s24, "sellVolume")

    usd_price = _f(item, "usdPrice")
    supply = _f(item, "circSupply") or _f(item, "totalSupply")
    mcap = _f(item, "mcap") or _f(item, "fdv") or (usd_price * supply if usd_price > 0 and supply > 0 else 0.0)

    mint_auth_disabled = audit.get("mintAuthorityDisabled")
    freeze_auth_disabled = audit.get("freezeAuthorityDisabled")

    return TokenSnapshot(
        mint=mint,
        symbol=str(item.get("symbol") or "UNKNOWN").strip(),
        name=str(item.get("name") or "").strip(),
        mcap=mcap,
        liquidity=_f(item, "liquidity"),
        usd_price=usd_price,
        created_at_ts=created_ts,
        first_pool_id=str(first_pool.get("id")).strip() if first_pool.get("id") else None,
        graduated_pool=str(item.get("graduatedPool")).strip() if item.get("graduatedPool") else None,
        launchpad=str(item.get("launchpad")).strip() if item.get("launchpad") else None,
        meta_launchpad=str(item.get("metaLaunchpad")).strip() if item.get("metaLaunchpad") else None,
        holder_count=_i(item, "holderCount"),
        organic_score=_f(item, "organicScore"),
        vol_5m=vol_5m,
        buy_vol_5m=buy_5m,
        sell_vol_5m=sell_5m,
        buy_organic_vol_5m=_f(s5, "buyOrganicVolume"),
        vol_1h=vol_1h,
        buy_vol_1h=buy_1h,
        sell_vol_1h=sell_1h,
        buy_organic_vol_1h=_f(s1, "buyOrganicVolume"),
        vol_6h=vol_6h,
        buy_vol_6h=buy_6h,
        sell_vol_6h=sell_6h,
        vol_24h=vol_24h,
        num_buys_5m=_i(s5, "numBuys"),
        num_sells_5m=_i(s5, "numSells"),
        num_traders_5m=_i(s5, "numTraders"),
        num_organic_buyers_5m=_i(s5, "numOrganicBuyers"),
        num_net_buyers_5m=_i(s5, "numNetBuyers"),
        num_buys_1h=_i(s1, "numBuys"),
        num_sells_1h=_i(s1, "numSells"),
        num_traders_1h=_i(s1, "numTraders"),
        num_organic_buyers_1h=_i(s1, "numOrganicBuyers"),
        num_net_buyers_1h=_i(s1, "numNetBuyers"),
        num_net_buyers_6h=_i(s6, "numNetBuyers"),
        price_change_5m=_f(s5, "priceChange"),
        price_change_1h=_f(s1, "priceChange"),
        price_change_6h=_f(s6, "priceChange"),
        price_change_24h=_f(s24, "priceChange"),
        mint_authority_disabled=True if mint_auth_disabled is None else bool(mint_auth_disabled),
        freeze_authority_disabled=True if freeze_auth_disabled is None else bool(freeze_auth_disabled),
        top_holders_pct=_f(audit, "topHoldersPercentage"),
        dev_balance_pct=_f(audit, "devBalancePercentage"),
        dev_mints=_i(audit, "devMints"),
        dev_migrations=_i(audit, "devMigrations"),
    )


class JupiterClient:
    BASE_URL = "https://api.jup.ag/tokens/v2"
    QUOTE_URL = "https://api.jup.ag/swap/v1/quote"
    SOL_MINT = "So11111111111111111111111111111111111111112"
    RT_QUOTE_CACHE_TTL_SEC = 600.0

    def __init__(
        self,
        api_key: SecretStr,
        rate_gate: AsyncRateGate,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key
        self._gate = rate_gate
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=12.0)
        self._rt_quote_cache: dict[str, tuple[bool, float, float]] = {}

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _headers(self) -> dict[str, str]:
        key = self._api_key.get_secret_value()
        headers = {"Accept": "application/json"}
        if key:
            headers["x-api-key"] = key
        return headers

    async def _get_json(self, path: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        url = f"{self.BASE_URL}/{path.lstrip('/')}"
        async with self._gate.acquire():
            try:
                resp = await self._client.get(url, params=params, headers=self._headers())
                if resp.status_code == 429:
                    logger.warning("Jupiter 429 rate limit hit on %s", path)
                    return []
                resp.raise_for_status()
                data = resp.json()
                return data if isinstance(data, list) else []
            except httpx.HTTPError as exc:
                logger.warning("Jupiter request error on %s: %s", path, type(exc).__name__)
                return []

    async def get_by_mints(self, mints: list[str]) -> dict[str, TokenSnapshot]:
        """Batches mint lookups in concurrent chunks of 100 (gated by AsyncRateGate)."""
        unique = list(dict.fromkeys(m.strip() for m in mints if m.strip()))
        if not unique:
            return {}
        chunks = [unique[idx : idx + 100] for idx in range(0, len(unique), 100)]
        if len(chunks) == 1:
            batch_results = [await self._get_json("search", params={"query": ",".join(chunks[0])})]
        else:
            batch_results = await asyncio.gather(
                *(self._get_json("search", params={"query": ",".join(c)}) for c in chunks)
            )
        out: dict[str, TokenSnapshot] = {}
        for rows in batch_results:
            for item in rows:
                snap = parse_jupiter_token(item)
                if snap is not None:
                    out[snap.mint] = snap
        return out

    async def search_keyword(self, keyword: str) -> list[TokenSnapshot]:
        """Proactive OG search by symbol/name keyword (1 Jupiter credit)."""
        kw = keyword.strip()
        if not kw:
            return []
        rows = await self._get_json("search", params={"query": kw})
        snaps: list[TokenSnapshot] = []
        for item in rows:
            snap = parse_jupiter_token(item)
            if snap is not None:
                snaps.append(snap)
        return snaps

    async def get_recent_launches(self) -> list[NewLaunchEvent]:
        rows = await self._get_json("recent")
        events: list[NewLaunchEvent] = []
        for item in rows:
            mint = str(item.get("id") or "").strip()
            if not mint:
                continue
            first_pool = item.get("firstPool") if isinstance(item.get("firstPool"), dict) else {}
            ts = parse_iso_ts(first_pool.get("createdAt")) or parse_iso_ts(item.get("createdAt"))
            if ts is None:
                continue
            events.append(
                NewLaunchEvent(
                    mint=mint,
                    symbol=str(item.get("symbol") or "").strip(),
                    name=str(item.get("name") or "").strip(),
                    created_at_ts=ts,
                    deployer=str(item.get("dev") or "").strip(),
                    source="jupiter_recent",
                )
            )
        return events

    async def get_category(
        self, category: str = "toporganicscore", interval: str = "5m", limit: int = 100
    ) -> list[TokenSnapshot]:
        rows = await self._get_json(f"{category}/{interval}", params={"limit": limit})
        out: list[TokenSnapshot] = []
        for item in rows:
            snap = parse_jupiter_token(item)
            if snap is not None:
                out.append(snap)
        return out

    async def get_category_5m(
        self, category: str = "toporganicscore", limit: int = 100
    ) -> list[TokenSnapshot]:
        return await self.get_category(category=category, interval="5m", limit=limit)

    async def _get_quote_out_amount(
        self, input_mint: str, output_mint: str, amount: int
    ) -> int | None:
        """
        Returns integer `outAmount` on HTTP 200, `0` on definitive 4xx no-route/illiquid
        responses, or `None` on transient transport / 429 / 5xx failures (never cached).
        """
        if amount <= 0:
            return 0
        async with self._gate.acquire():
            try:
                resp = await self._client.get(
                    self.QUOTE_URL,
                    params={
                        "inputMint": input_mint,
                        "outputMint": output_mint,
                        "amount": str(amount),
                        "slippageBps": "500",
                    },
                    headers=self._headers(),
                )
                if resp.status_code == 429 or resp.status_code >= 500:
                    return None
                if resp.status_code != 200:
                    return 0
                body = resp.json()
                raw_out = (body or {}).get("outAmount") if isinstance(body, dict) else None
                return int(raw_out) if raw_out is not None else 0
            except (httpx.HTTPError, ValueError, TypeError):
                return None

    async def check_roundtrip_liquidity(
        self,
        mint: str,
        probe_sol_lamports: int = 2_000_000_000,
        max_loss_pct: float = 12.0,
        now_ts: float | None = None,
    ) -> tuple[bool, float]:
        """
        Probes two-sided executable liquidity via Jupiter Swap Quote API:
          1) `SOL -> mint` for `probe_sol_lamports` (default 2 SOL)
          2) `mint -> SOL` for the exact `outAmount` returned by leg 1
        Computes `roundtrip_loss_pct = (1.0 - back_lamports / probe_sol_lamports) * 100.0`,
        returning `(roundtrip_loss_pct <= max_loss_pct, roundtrip_loss_pct)` (cached 10m).
        Blocks single-sided DLMM traps while passing liquid Meteora DBC / DAMM v2 pools.
        """
        clean = (mint or "").strip()
        if not clean or probe_sol_lamports <= 0:
            return False, 100.0
        now = now_ts if now_ts is not None else time.time()

        cached = self._rt_quote_cache.get(clean)
        if cached is not None and (now - cached[2]) < self.RT_QUOTE_CACHE_TTL_SEC:
            return cached[1] <= max_loss_pct, cached[1]

        if len(self._rt_quote_cache) > 2000:
            self._rt_quote_cache = {
                m: v
                for m, v in self._rt_quote_cache.items()
                if (now - v[2]) < self.RT_QUOTE_CACHE_TTL_SEC
            }

        tokens_out = await self._get_quote_out_amount(
            self.SOL_MINT, clean, probe_sol_lamports
        )
        if tokens_out is None:
            return False, 100.0
        if tokens_out <= 0:
            self._rt_quote_cache[clean] = (False, 100.0, now)
            return False, 100.0

        back_lamports = await self._get_quote_out_amount(
            clean, self.SOL_MINT, tokens_out
        )
        if back_lamports is None:
            return False, 100.0
        if back_lamports <= 0:
            self._rt_quote_cache[clean] = (False, 100.0, now)
            return False, 100.0

        loss_pct = round(
            max(0.0, (1.0 - (back_lamports / float(probe_sol_lamports))) * 100.0), 2
        )
        passed = loss_pct <= max_loss_pct
        self._rt_quote_cache[clean] = (passed, loss_pct, now)
        return passed, loss_pct
