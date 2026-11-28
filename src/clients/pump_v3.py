from __future__ import annotations

from dataclasses import dataclass
import logging
import time
from typing import Any
import httpx

from src.models import NewLaunchEvent, TokenSnapshot
from src.rate_limit import AsyncRateGate

logger = logging.getLogger(__name__)

MAX_PLAUSIBLE_ATH_USD = 5_000_000_000.0
MAX_ATH_TO_MCAP_MULTIPLE = 2500.0


def _flt(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    try:
        out = float(val)
        return out if out == out else default
    except (TypeError, ValueError):
        return default


def _ts_seconds(val: Any) -> float | None:
    if val is None:
        return None
    try:
        raw = float(val)
    except (TypeError, ValueError):
        return None
    if raw <= 0:
        return None
    return raw / 1000.0 if raw > 1e12 else raw


def sanitize_pump_ath(raw_ath: Any, current_mcap: float) -> float:
    ath = _flt(raw_ath, 0.0)
    if ath <= 0.0 or ath > MAX_PLAUSIBLE_ATH_USD:
        return 0.0
    if current_mcap > 0.0 and ath > MAX_ATH_TO_MCAP_MULTIPLE * current_mcap:
        return 0.0
    return ath


@dataclass(slots=True)
class PumpCoinV3:
    mint: str
    symbol: str
    name: str
    verified: bool
    creator: str = ""
    verified_updated_at_ts: float = 0.0
    is_operator_bypass: bool = False
    pump_ath_mcap: float = 0.0
    mcap_usd: float = 0.0
    liquidity_usd: float = 0.0
    price_usd: float = 0.0
    created_at_ts: float | None = None
    complete: bool = False
    is_banned: bool = False
    pool_address: str | None = None
    volume_1h_usd: float = 0.0
    volume_24h_usd: float = 0.0

    def to_fallback_snapshot(self) -> TokenSnapshot:
        """
        Builds a conservative fallback TokenSnapshot when a dormant coin has not yet been
        warmed in Jupiter's active cache. Authorities default True only for Pump-program mints.
        """
        is_pump_prog = bool(self.mint.endswith("pump") or self.complete)
        grad_pool = self.pool_address if self.complete and self.pool_address else None
        return TokenSnapshot(
            mint=self.mint,
            symbol=self.symbol or "UNKNOWN",
            name=self.name or "",
            mcap=self.mcap_usd,
            liquidity=self.liquidity_usd,
            usd_price=self.price_usd,
            created_at_ts=self.created_at_ts,
            first_pool_id=self.pool_address,
            graduated_pool=grad_pool,
            launchpad="pump.fun",
            vol_1h=self.volume_1h_usd,
            vol_24h=self.volume_24h_usd,
            mint_authority_disabled=is_pump_prog,
            freeze_authority_disabled=is_pump_prog,
        )


def parse_pump_coin_v3(row: dict[str, Any]) -> PumpCoinV3 | None:
    if not isinstance(row, dict):
        return None
    mint = str(row.get("mint") or "").strip()
    if not mint:
        return None
    program = str(row.get("program") or "").strip().lower()
    if program == "non_launchpad":
        return None

    mcap = _flt(row.get("usd_market_cap")) or _flt(row.get("market_cap_usd"))
    liq = _flt(row.get("canonical_pool_liquidity_usd"))
    supply_raw = _flt(row.get("total_supply"))
    base_dec = int(_flt(row.get("base_decimals"), 6.0))
    whole_supply = supply_raw / (10**base_dec) if supply_raw > 0 else 1_000_000_000.0
    price = _flt(row.get("price_usd"))
    if price <= 0.0 and mcap > 0.0 and whole_supply > 0.0:
        price = mcap / whole_supply

    verified = bool(row.get("verified") is True)
    sv = row.get("security_verdict")
    ver_ts = 0.0
    is_bypass = False
    if isinstance(sv, dict):
        reasons = sv.get("reasons")
        reason_list = [str(r) for r in reasons] if isinstance(reasons, list) else []
        decided_by = str(sv.get("decided_by") or "").strip().lower()
        is_bypass = ("operator_bypass" in reason_list) or (decided_by == "bypass")
        if verified:
            ver_ts = _ts_seconds(sv.get("updated_at")) or 0.0

    pool_addr_raw = row.get("pump_swap_pool") or row.get("pool_address")
    pool_addr = str(pool_addr_raw).strip() if pool_addr_raw else None

    return PumpCoinV3(
        mint=mint,
        symbol=str(row.get("symbol") or "UNKNOWN").strip(),
        name=str(row.get("name") or "").strip(),
        verified=verified,
        creator=str(row.get("creator") or "").strip(),
        verified_updated_at_ts=ver_ts,
        is_operator_bypass=is_bypass,
        pump_ath_mcap=sanitize_pump_ath(row.get("ath_market_cap"), mcap),
        mcap_usd=mcap,
        liquidity_usd=liq,
        price_usd=price,
        created_at_ts=_ts_seconds(row.get("created_timestamp")),
        complete=bool(row.get("complete") is True),
        is_banned=bool(row.get("is_banned") is True or row.get("hidden") is True),
        pool_address=pool_addr,
        volume_1h_usd=_flt(row.get("volume_1h_usd")),
        volume_24h_usd=_flt(row.get("volume_24h_usd")),
    )


class PumpV3Client:
    """
    Concurrency-gated, 0-CU client for `https://frontend-api-v3.pump.fun`.
    Enforces strict semaphore + token-bucket rate limiting and exponential circuit-breaker
    backoff on 403/429/5xx or non-JSON responses (never attempts to bypass anti-bot gates).
    """

    BASE_URL = "https://frontend-api-v3.pump.fun"
    UNVERIFIED_CACHE_TTL_SEC = 600.0
    VERIFIED_CACHE_TTL_SEC = 3600.0

    def __init__(
        self,
        http_client: httpx.AsyncClient | None = None,
        max_concurrency: int = 2,
        max_rps: float = 1.8,
    ) -> None:
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(
            timeout=httpx.Timeout(connect=5.0, read=8.0, write=5.0, pool=5.0)
        )
        self._gate = AsyncRateGate(max_concurrency=max_concurrency, max_rps=max_rps)
        self._coin_cache: dict[str, tuple[PumpCoinV3 | None, float]] = {}
        self._backoff_until: float = 0.0
        self._consecutive_failures: int = 0
        self._last_warn_ts: float = 0.0

    async def close(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    def in_backoff(self, now_ts: float | None = None) -> bool:
        now = now_ts if now_ts is not None else time.time()
        return now < self._backoff_until

    def _trip_backoff(self, reason: str, now_ts: float) -> None:
        self._consecutive_failures += 1
        delay = min(300.0, 60.0 * (2 ** min(3, self._consecutive_failures - 1)))
        self._backoff_until = max(self._backoff_until, now_ts + delay)
        if (now_ts - self._last_warn_ts) >= 120.0:
            self._last_warn_ts = now_ts
            logger.warning(
                "PumpV3Client backing off %.0fs after %s (failures=%d)",
                delay,
                reason,
                self._consecutive_failures,
            )

    def _clear_backoff(self) -> None:
        self._consecutive_failures = 0
        self._backoff_until = 0.0

    async def get_all_from_feed(
        self,
        sort: str = "market_cap",
        offsets: tuple[int, ...] = (0,),
        limit: int = 50,
        now_ts: float | None = None,
    ) -> list[PumpCoinV3]:
        """
        Fetches `/coins` pages and returns ALL valid PumpCoinV3 rows (`verified=False` and
        `verified=True`) so Kintsugi can track exact `False -> True` green-checkmark transitions
        across the entire `$32.5k..$250k+` Pump.fun index with zero waiting for bids/activity.
        """
        now = now_ts if now_ts is not None else time.time()
        if self.in_backoff(now):
            return []

        found: dict[str, PumpCoinV3] = {}
        for off in offsets:
            if self.in_backoff(time.time()):
                break
            async with self._gate.acquire():
                req_ts = time.time()
                try:
                    resp = await self._http.get(
                        f"{self.BASE_URL}/coins",
                        params={
                            "offset": off,
                            "limit": limit,
                            "sort": sort,
                            "order": "DESC",
                            "includeNsfw": "true",
                        },
                        headers={"Accept": "application/json"},
                    )
                except httpx.HTTPError as exc:
                    self._trip_backoff(type(exc).__name__, req_ts)
                    break

                if resp.status_code in (403, 429) or resp.status_code >= 500:
                    self._trip_backoff(f"HTTP_{resp.status_code}", req_ts)
                    break
                if resp.status_code != 200:
                    continue

                try:
                    rows = resp.json()
                except ValueError:
                    self._trip_backoff("non_json_body", req_ts)
                    break

                self._clear_backoff()
                if not isinstance(rows, list) or not rows:
                    continue
                for raw in rows:
                    if not isinstance(raw, dict):
                        continue
                    parsed = parse_pump_coin_v3(raw)
                    if parsed is not None and not parsed.is_banned:
                        found[parsed.mint] = parsed

        return list(found.values())

    async def get_verified_from_feed(
        self,
        sort: str = "last_trade_timestamp",
        offsets: tuple[int, ...] = (0,),
        limit: int = 50,
        now_ts: float | None = None,
    ) -> list[PumpCoinV3]:
        rows = await self.get_all_from_feed(
            sort=sort, offsets=offsets, limit=limit, now_ts=now_ts
        )
        return [r for r in rows if r.verified]

    async def get_recent_launches(
        self,
        limit: int = 50,
        now_ts: float | None = None,
    ) -> list[NewLaunchEvent]:
        """
        Zero-CU first-party fallback for newly created Pump.fun tokens (`sort=created_timestamp`)
        whenever third-party `wss://pumpportal.fun/api/data` experiences upstream 5xx outages.
        """
        now = now_ts if now_ts is not None else time.time()
        rows = await self.get_all_from_feed(
            sort="created_timestamp",
            offsets=(0,),
            limit=limit,
            now_ts=now,
        )
        events = [
            NewLaunchEvent(
                mint=r.mint,
                symbol=r.symbol,
                name=r.name,
                created_at_ts=r.created_at_ts or now,
                deployer=r.creator,
                source="pump_v3",
            )
            for r in rows
        ]
        events.sort(key=lambda e: e.created_at_ts)
        return events

    async def get_coin_v3(
        self,
        mint: str,
        *,
        force_refresh: bool = False,
        now_ts: float | None = None,
    ) -> PumpCoinV3 | None:
        clean_mint = (mint or "").strip()
        if not clean_mint:
            return None

        now = now_ts if now_ts is not None else time.time()
        if not force_refresh:
            cached = self._coin_cache.get(clean_mint)
            if cached is not None and now < cached[1]:
                return cached[0]

        if self.in_backoff(now):
            return None

        if len(self._coin_cache) > 4000:
            self._coin_cache = {
                m: entry for m, entry in self._coin_cache.items() if entry[1] > now
            }

        async with self._gate.acquire():
            req_ts = time.time()
            try:
                resp = await self._http.get(
                    f"{self.BASE_URL}/coins-v3/{clean_mint}",
                    headers={"Accept": "application/json"},
                )
            except httpx.HTTPError as exc:
                self._trip_backoff(type(exc).__name__, req_ts)
                return None

            if resp.status_code == 404:
                self._clear_backoff()
                self._coin_cache[clean_mint] = (
                    None,
                    req_ts + self.UNVERIFIED_CACHE_TTL_SEC,
                )
                return None
            if resp.status_code in (403, 429) or resp.status_code >= 500:
                self._trip_backoff(f"HTTP_{resp.status_code}", req_ts)
                return None
            if resp.status_code != 200:
                return None

            try:
                body = resp.json()
            except ValueError:
                self._trip_backoff("non_json_body", req_ts)
                return None

            self._clear_backoff()
            parsed = parse_pump_coin_v3(body) if isinstance(body, dict) else None
            ttl = (
                self.VERIFIED_CACHE_TTL_SEC
                if (parsed is not None and parsed.verified)
                else self.UNVERIFIED_CACHE_TTL_SEC
            )
            self._coin_cache[clean_mint] = (parsed, req_ts + ttl)
            return parsed

    async def get_coins_by_creator(
        self,
        creator: str,
        limit: int = 20,
        now_ts: float | None = None,
    ) -> list[PumpCoinV3]:
        """Fetches historical coins launched by `creator` for deployer-lineage OG echo."""
        clean = (creator or "").strip()
        if not clean:
            return []
        now = now_ts if now_ts is not None else time.time()
        if self.in_backoff(now):
            return []

        async with self._gate.acquire():
            req_ts = time.time()
            try:
                resp = await self._http.get(
                    f"{self.BASE_URL}/coins-v2/user-created-coins/{clean}",
                    params={
                        "limit": max(1, min(50, limit)),
                        "offset": 0,
                        "includeNsfw": "true",
                    },
                    headers={"Accept": "application/json"},
                )
            except httpx.HTTPError as exc:
                self._trip_backoff(type(exc).__name__, req_ts)
                return []

            if resp.status_code in (403, 429) or resp.status_code >= 500:
                self._trip_backoff(f"HTTP_{resp.status_code}", req_ts)
                return []
            if resp.status_code != 200:
                return []

            try:
                body = resp.json()
            except ValueError:
                self._trip_backoff("non_json_body", req_ts)
                return []

            self._clear_backoff()
            rows = (
                body
                if isinstance(body, list)
                else (body.get("coins") if isinstance(body, dict) else [])
            )
            if not isinstance(rows, list):
                return []
            out: list[PumpCoinV3] = []
            for row in rows:
                parsed = parse_pump_coin_v3(row)
                if parsed is not None and not parsed.is_banned:
                    out.append(parsed)
            return out
