from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING, Any
import httpx

from src.config import ScannerConfig
from src.prefilter import evaluate_prefilter
from src.rate_limit import AsyncRateGate

if TYPE_CHECKING:
    from src.clients.jupiter import JupiterClient
    from src.state import StateStore
    from src.watcher import RevivalWatcher

logger = logging.getLogger(__name__)


def _parse_ts_sec(raw: Any) -> float | None:
    if raw is None:
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if val <= 0.0:
        return None
    return val / 1000.0 if val > 1e12 else val


class DexScreenerCatalystPoller:
    """
    0-Birdeye-CU Multi-Modal Catalyst Layer powered by DexScreener's public feeds:
      1) Polls `/token-profiles/latest/v1` and `/token-boosts/latest/v1` every 45s for
         Solana tokens, resolves snapshots in a single batched Jupiter `get_by_mints` call,
         and enrolls dormant >= 90m sub-$25k coins as `dex_paid_profile` / `dex_boost`.
      2) For hot/armed candidates, checks `/orders/v1/solana/{mint}` (cached 10m) to
         detect fresh paid CTO (`communityTakeover`) or `tokenProfile` payments within 30m.
    """

    PROFILES_URL = "https://api.dexscreener.com/token-profiles/latest/v1"
    BOOSTS_URL = "https://api.dexscreener.com/token-boosts/latest/v1"
    ORDERS_URL = "https://api.dexscreener.com/orders/v1/solana"
    ORDER_CACHE_TTL_SEC = 600.0
    FRESH_PAYMENT_WINDOW_SEC = 1800.0

    def __init__(
        self,
        config: ScannerConfig,
        store: StateStore,
        jupiter: JupiterClient,
        watcher: RevivalWatcher,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._cfg = config
        self._store = store
        self._jupiter = jupiter
        self._watcher = watcher
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=10.0)
        self._gate = AsyncRateGate(max_concurrency=2, max_rps=1.5)
        self._seen_catalysts: dict[str, float] = {}
        self._order_cache: dict[str, tuple[bool, float]] = {}

    async def close(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    async def _fetch_feed_mints(self, url: str) -> list[str]:
        async with self._gate.acquire():
            try:
                resp = await self._http.get(url, headers={"Accept": "application/json"})
                if resp.status_code != 200:
                    return []
                body = resp.json()
            except (httpx.HTTPError, ValueError):
                return []

        if not isinstance(body, list):
            return []
        mints: list[str] = []
        seen: set[str] = set()
        for item in body:
            if not isinstance(item, dict):
                continue
            chain_id = str(item.get("chainId") or "").strip().lower()
            if chain_id != "solana":
                continue
            addr = str(item.get("tokenAddress") or "").strip()
            if addr and addr not in seen:
                seen.add(addr)
                mints.append(addr)
        return mints

    async def poll_latest_catalysts(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        if len(self._seen_catalysts) > 4000:
            cutoff = now - 1800.0
            self._seen_catalysts = {
                m: ts for m, ts in self._seen_catalysts.items() if ts >= cutoff
            }

        profile_mints = await self._fetch_feed_mints(self.PROFILES_URL)
        boost_mints = await self._fetch_feed_mints(self.BOOSTS_URL)

        source_by_mint: dict[str, str] = {}
        for m in boost_mints:
            source_by_mint[m] = "dex_boost"
        for m in profile_mints:
            source_by_mint[m] = "dex_paid_profile"

        candidates = [
            m
            for m in source_by_mint
            if (now - self._seen_catalysts.get(m, 0.0)) >= 900.0
            and not self._store.should_skip_fast(m, now)
        ]
        if not candidates:
            return 0
        batch = candidates[:100]
        for m in batch:
            self._seen_catalysts[m] = now

        snaps = await self._jupiter.get_by_mints(batch)
        enrolled = 0
        for mint, snap in snaps.items():
            age_m = snap.age_minutes(now)
            if age_m is None or age_m < self._cfg.min_token_age_minutes:
                if snap.created_at_ts is not None and age_m is not None:
                    self._store.mark_young_fast(
                        mint, snap.created_at_ts, self._cfg.min_token_age_minutes
                    )
                continue
            if not (self._cfg.min_market_cap_usd <= snap.mcap <= self._cfg.ingest_max_market_cap_usd):
                continue
            verdict = evaluate_prefilter(
                snap,
                self._cfg,
                self._store,
                now_ts=now,
                proactive_catalyst=True,
                has_catalyst=False,
            )
            if not verdict.passed:
                verdict = evaluate_prefilter(snap, self._cfg, self._store, now_ts=now)
            if not verdict.passed:
                continue

            ok = await self._watcher.enroll_candidate(
                snap=snap,
                age_minutes=verdict.age_minutes,
                source_tag=source_by_mint.get(mint, "dex_paid_profile"),
                is_proactive_dormant=verdict.is_proactive_dormant,
                is_coiled_candidate=verdict.is_coiled_candidate,
                now_ts=now,
            )
            if ok:
                enrolled += 1
        return enrolled

    async def check_fresh_paid_cto(
        self, mint: str, now_ts: float | None = None
    ) -> bool:
        """
        Checks `/orders/v1/solana/{mint}` (cached 10m) for a paid `communityTakeover`
        or `tokenProfile` order with `paymentTimestamp` within the last 30 minutes.
        """
        clean = (mint or "").strip()
        if not clean:
            return False
        now = now_ts if now_ts is not None else time.time()
        cached = self._order_cache.get(clean)
        if cached is not None and (now - cached[1]) < self.ORDER_CACHE_TTL_SEC:
            return cached[0]

        if len(self._order_cache) > 2000:
            self._order_cache = {
                m: v
                for m, v in self._order_cache.items()
                if (now - v[1]) < self.ORDER_CACHE_TTL_SEC
            }

        is_fresh = False
        async with self._gate.acquire():
            try:
                resp = await self._http.get(
                    f"{self.ORDERS_URL}/{clean}",
                    headers={"Accept": "application/json"},
                )
                if resp.status_code != 200:
                    # Do NOT cache transient 429/5xx failures for 10m
                    return False
                body = resp.json()
                orders = (
                    body
                    if isinstance(body, list)
                    else (body.get("orders") if isinstance(body, dict) else [])
                )
                if isinstance(orders, list):
                    for order in orders:
                        if not isinstance(order, dict):
                            continue
                        otype = str(order.get("type") or "").strip().lower()
                        status = str(order.get("status") or "").strip().lower()
                        if otype not in ("communitytakeover", "tokenprofile"):
                            continue
                        if status and status not in ("approved", "paid", "processing", "completed"):
                            continue
                        pts = _parse_ts_sec(order.get("paymentTimestamp"))
                        if pts is not None and -60.0 <= (now - pts) <= self.FRESH_PAYMENT_WINDOW_SEC:
                            is_fresh = True
                            break
            except (httpx.HTTPError, ValueError):
                return False

        self._order_cache[clean] = (is_fresh, now)
        return is_fresh
