from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import logging
import re
import time
from typing import Any
import httpx

from src.clients.jupiter import JupiterClient, parse_iso_ts
from src.models import TokenSnapshot
from src.rate_limit import AsyncRateGate
from src.state import StateStore

logger = logging.getLogger(__name__)

ALNUM_WORD_RE = re.compile(r"[a-z0-9]+")

# Common Solana quote/routing mints excluded when inspecting DEX pair sides
SOL_QUOTE_MINTS: frozenset[str] = frozenset(
    {
        "So11111111111111111111111111111111111111112",   # WSOL
        "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
        "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
        "USD1ttGY1N17NEEHLmELoaybftRBUSErhqYiQzvEmuB",   # USD1
        "4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R",  # RAY
        "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",   # JUP
    }
)

BONDING_CURVE_DEX_IDS: frozenset[str] = frozenset(
    {
        "pumpfun",
        "pump.fun",
        "moonshot",
        "launchlab",
        "raydium-launchlab",
        "letsbonk",
        "boop",
    }
)


def normalize_alnum(text: str | None) -> str:
    return re.sub(r"[^a-z0-9]", "", (text or "").lower())


def matches_catalyst_lore(
    symbol: str | None, name: str | None, keyword: str
) -> tuple[bool, bool]:
    """
    Checks whether a candidate token's symbol or name genuinely represents `keyword`.
    Returns (matched, is_exact_identity):
      - is_exact_identity=True when normalized symbol == keyword OR normalized full name == keyword
        (e.g. $Sakura / 'Baby Punch' for keyword 'sakura').
      - matched=True when exact identity holds OR `keyword` (len >= 4) appears as a whole word
        in `name` or `symbol` (avoiding noisy substring collisions).
    """
    kw = normalize_alnum(keyword)
    if not kw:
        return False, False

    sym_clean = normalize_alnum(symbol)
    name_fold = (name or "").strip().casefold()
    name_clean = normalize_alnum(name)

    if sym_clean == kw or name_fold == kw or name_clean == kw:
        return True, True

    if len(kw) >= 4:
        sym_words = ALNUM_WORD_RE.findall((symbol or "").lower())
        name_words = ALNUM_WORD_RE.findall((name or "").lower())
        if kw in sym_words or kw in name_words:
            return True, False

    return False, False


@dataclass(slots=True)
class _MintHint:
    mint: str
    symbol: str = ""
    name: str = ""
    earliest_created_ts: float | None = None
    max_liquidity_usd: float = 0.0
    launchpad_hint: str | None = None
    graduated_hint: bool = False
    sources: set[str] = field(default_factory=set)

    def merge_created(self, ts: float | None) -> None:
        if ts is None or ts <= 0:
            return
        if self.earliest_created_ts is None or ts < self.earliest_created_ts:
            self.earliest_created_ts = ts


@dataclass(slots=True)
class OgCandidate:
    snapshot: TokenSnapshot
    og_rank: int
    is_exact_identity: bool
    sources: tuple[str, ...]


class OgFinder:
    """
    Async multi-source Solana OG discovery engine inspired by & improving upon `oldest.py`:
      - Queries DexScreener Search + Jupiter v2 Search + GeckoTerminal Pool Search (pages 1-2
        with `include=base_token,dex`) concurrently via `asyncio.gather` (0 Birdeye CUs).
      - Preserves the earliest authoritative creation timestamp across all pools/indexers.
      - Batch-enriches all discovered Solana mints in ONE `JupiterClient.get_by_mints` call.
      - Ranks all >=90m lore-matching tokens oldest-first (`og_rank = 1..N`) so true multi-day
        and multi-month OGs (like $Sakura `5qJndMjx...pump`) are never buried behind recent slops.
    """

    DEXSCREENER_SEARCH_URL = "https://api.dexscreener.com/latest/dex/search/"
    GECKO_SEARCH_URL = "https://api.geckoterminal.com/api/v2/search/pools"

    def __init__(
        self,
        jupiter: JupiterClient,
        store: StateStore,
        http_client: httpx.AsyncClient | None = None,
        dex_gate: AsyncRateGate | None = None,
        gecko_gate: AsyncRateGate | None = None,
        min_age_minutes: float = 90.0,
        gecko_max_pages: int = 2,
        avoid_meteora: bool = False,
    ) -> None:
        self._jupiter = jupiter
        self._store = store
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=10.0)
        self._dex_gate = dex_gate or AsyncRateGate(max_concurrency=2, max_rps=1.5)
        self._gecko_gate = gecko_gate or AsyncRateGate(max_concurrency=2, max_rps=0.4)
        self._min_age_minutes = min_age_minutes
        self._gecko_max_pages = gecko_max_pages
        self._avoid_meteora = avoid_meteora

    async def close(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    async def find_ogs(
        self,
        keyword: str,
        now_ts: float | None = None,
        min_canonical_holders: int = 0,
    ) -> list[OgCandidate]:
        kw = keyword.strip()
        if not kw:
            return []

        now = now_ts if now_ts is not None else time.time()

        dex_task = asyncio.create_task(self._fetch_dexscreener(kw))
        jup_task = asyncio.create_task(self._jupiter.search_keyword(kw))
        gecko_task = asyncio.create_task(self._fetch_geckoterminal(kw))

        dex_hints, jup_snaps, gecko_hints = await asyncio.gather(
            dex_task, jup_task, gecko_task, return_exceptions=True
        )

        hints: dict[str, _MintHint] = {}
        jup_by_mint: dict[str, TokenSnapshot] = {}

        if isinstance(dex_hints, list):
            for h in dex_hints:
                self._merge_hint(hints, h)
        if isinstance(gecko_hints, list):
            for h in gecko_hints:
                self._merge_hint(hints, h)
        if isinstance(jup_snaps, list):
            for snap in jup_snaps:
                jup_by_mint[snap.mint] = snap
                jh = _MintHint(
                    mint=snap.mint,
                    symbol=snap.symbol,
                    name=snap.name,
                    earliest_created_ts=snap.created_at_ts,
                    max_liquidity_usd=snap.liquidity,
                    launchpad_hint=snap.launchpad,
                    graduated_hint=bool(snap.graduated_pool),
                    sources={"jupiter"},
                )
                self._merge_hint(hints, jh)

        if not hints:
            return []

        # Batch-enrich any DexScreener / GeckoTerminal mints not already in jup_by_mint,
        # skipping mints already known to be <90m slops in StateStore's fast cache.
        missing_mints = [
            m
            for m in hints
            if m not in jup_by_mint and not self._store.is_young(m, now)
        ]
        if missing_mints:
            enriched = await self._jupiter.get_by_mints(missing_mints)
            jup_by_mint.update(enriched)

        valid_matches: list[tuple[TokenSnapshot, bool, tuple[str, ...]]] = []
        for mint, hint in hints.items():
            snap = jup_by_mint.get(mint)
            if snap is None:
                continue

            # Keep earliest authoritative creation timestamp across Dex/Gecko/Jupiter
            if hint.earliest_created_ts is not None and hint.earliest_created_ts > 0:
                if snap.created_at_ts is None or hint.earliest_created_ts < snap.created_at_ts:
                    snap.created_at_ts = hint.earliest_created_ts

            if snap.liquidity <= 0.0 and hint.max_liquidity_usd > 0.0:
                snap.liquidity = hint.max_liquidity_usd

            if not snap.launchpad and hint.launchpad_hint:
                snap.launchpad = hint.launchpad_hint

            if self._avoid_meteora and snap.is_meteora_launchpad:
                continue

            age_min = snap.age_minutes(now)
            if age_min is None:
                continue
            if age_min < self._min_age_minutes:
                if snap.created_at_ts is not None:
                    self._store.mark_young_fast(
                        snap.mint, snap.created_at_ts, self._min_age_minutes
                    )
                continue

            matched, is_exact = matches_catalyst_lore(snap.symbol, snap.name, kw)
            if not matched:
                # Check hint symbol/name in case an indexer normalized differently
                matched, is_exact = matches_catalyst_lore(hint.symbol, hint.name, kw)
            if not matched:
                continue

            srcs = tuple(sorted(hint.sources | {"jupiter"}))
            valid_matches.append((snap, is_exact, srcs))

        # Canonical OG Filtering: strip dead <12-holder aborted test deploys (e.g. 3-holder test mints)
        # whenever genuine >=12-holder OGs exist, so the real community OG claims OG #1!
        if min_canonical_holders > 0 and valid_matches:
            canonical_matches = [
                item
                for item in valid_matches
                if item[0].holder_count == 0
                or item[0].holder_count >= min_canonical_holders
                or (item[0].age_minutes(now) or 0.0) >= 90.0 * 1440.0
            ]
            if canonical_matches:
                valid_matches = canonical_matches

        # Sort oldest-first across 30-minute launch buckets; within the same 30m launch window,
        # prefer exact identity match and higher sticky holder count over aborted test deploys.
        valid_matches.sort(
            key=lambda item: (
                int((item[0].created_at_ts or float("inf")) // 1800.0)
                if item[0].created_at_ts is not None
                else 10**12,
                0 if item[1] else 1,
                -item[0].holder_count,
                item[0].created_at_ts if item[0].created_at_ts is not None else float("inf"),
                item[0].mint,
            )
        )

        results: list[OgCandidate] = []
        for rank_idx, (snap, is_exact, srcs) in enumerate(valid_matches, start=1):
            results.append(
                OgCandidate(
                    snapshot=snap,
                    og_rank=rank_idx,
                    is_exact_identity=is_exact,
                    sources=srcs,
                )
            )
        return results

    @staticmethod
    def _merge_hint(table: dict[str, _MintHint], incoming: _MintHint) -> None:
        cur = table.get(incoming.mint)
        if cur is None:
            table[incoming.mint] = incoming
            return
        cur.sources.update(incoming.sources)
        if not cur.symbol and incoming.symbol:
            cur.symbol = incoming.symbol
        if not cur.name and incoming.name:
            cur.name = incoming.name
        cur.merge_created(incoming.earliest_created_ts)
        if incoming.max_liquidity_usd > cur.max_liquidity_usd:
            cur.max_liquidity_usd = incoming.max_liquidity_usd
        if not cur.launchpad_hint and incoming.launchpad_hint:
            cur.launchpad_hint = incoming.launchpad_hint
        if incoming.graduated_hint:
            cur.graduated_hint = True

    async def _fetch_dexscreener(self, query: str) -> list[_MintHint]:
        async with self._dex_gate.acquire():
            try:
                resp = await self._http.get(
                    self.DEXSCREENER_SEARCH_URL,
                    params={"q": query},
                    headers={"Accept": "application/json"},
                )
                if resp.status_code != 200:
                    return []
                body = resp.json()
            except httpx.HTTPError as exc:
                logger.debug("DexScreener search error for '%s': %s", query, type(exc).__name__)
                return []

        pairs = (body or {}).get("pairs") if isinstance(body, dict) else None
        if not isinstance(pairs, list):
            return []

        out: dict[str, _MintHint] = {}
        for pair in pairs:
            if not isinstance(pair, dict) or pair.get("chainId") != "solana":
                continue
            dex_id = str(pair.get("dexId") or "").strip().lower()
            if self._avoid_meteora and "met" in dex_id:
                continue
            pair_created_ts = parse_iso_ts(pair.get("pairCreatedAt"))
            liq_obj = pair.get("liquidity") if isinstance(pair.get("liquidity"), dict) else {}
            try:
                liq_usd = float(liq_obj.get("usd") or 0.0)
            except (TypeError, ValueError):
                liq_usd = 0.0

            launchpad_hint = dex_id if dex_id in BONDING_CURVE_DEX_IDS else None

            for side_key in ("baseToken", "quoteToken"):
                tok = pair.get(side_key)
                if not isinstance(tok, dict):
                    continue
                mint = str(tok.get("address") or "").strip()
                if not mint or mint in SOL_QUOTE_MINTS:
                    continue
                sym = str(tok.get("symbol") or "").strip()
                name = str(tok.get("name") or "").strip()
                matched, _ = matches_catalyst_lore(sym, name, query)
                if not matched:
                    continue

                hint = _MintHint(
                    mint=mint,
                    symbol=sym,
                    name=name,
                    earliest_created_ts=pair_created_ts,
                    max_liquidity_usd=liq_usd if side_key == "baseToken" else 0.0,
                    launchpad_hint=launchpad_hint,
                    sources={"dexscreener"},
                )
                self._merge_hint(out, hint)

        return list(out.values())

    async def _fetch_geckoterminal(self, query: str) -> list[_MintHint]:
        out: dict[str, _MintHint] = {}
        for page in range(1, self._gecko_max_pages + 1):
            async with self._gecko_gate.acquire():
                try:
                    resp = await self._http.get(
                        self.GECKO_SEARCH_URL,
                        params={
                            "query": query,
                            "network": "solana",
                            "page": page,
                            "include": "base_token,dex",
                        },
                        headers={"Accept": "application/json;version=20230302"},
                    )
                    if resp.status_code != 200:
                        break
                    payload = resp.json()
                except httpx.HTTPError:
                    break

            if not isinstance(payload, dict):
                break
            pools = payload.get("data")
            if not isinstance(pools, list) or not pools:
                break

            included_tokens: dict[str, dict[str, Any]] = {}
            for item in payload.get("included") or []:
                if isinstance(item, dict) and item.get("type") == "token":
                    tid = str(item.get("id") or "")
                    if tid:
                        included_tokens[tid] = item

            for pool in pools:
                if not isinstance(pool, dict):
                    continue
                attr = pool.get("attributes") if isinstance(pool.get("attributes"), dict) else {}
                rel = pool.get("relationships") if isinstance(pool.get("relationships"), dict) else {}
                base_id = str(((rel.get("base_token") or {}).get("data") or {}).get("id") or "")
                if not base_id.startswith("solana_"):
                    continue
                mint = base_id[len("solana_") :].strip()
                if not mint or mint in SOL_QUOTE_MINTS:
                    continue

                tok_obj = included_tokens.get(base_id) or {}
                tok_attr = (
                    tok_obj.get("attributes")
                    if isinstance(tok_obj.get("attributes"), dict)
                    else {}
                )
                pool_name = str(attr.get("name") or "")
                base_label = pool_name.split("/")[0].strip() if pool_name else ""
                sym = str(tok_attr.get("symbol") or base_label).strip()
                name = str(tok_attr.get("name") or base_label).strip()

                matched, _ = matches_catalyst_lore(sym, name, query)
                if not matched:
                    continue

                dex_id = str(((rel.get("dex") or {}).get("data") or {}).get("id") or "").lower()
                if self._avoid_meteora and "met" in dex_id:
                    continue
                created_ts = parse_iso_ts(attr.get("pool_created_at"))
                try:
                    liq_usd = float(attr.get("reserve_in_usd") or 0.0)
                except (TypeError, ValueError):
                    liq_usd = 0.0

                launchpad_hint = dex_id if dex_id in BONDING_CURVE_DEX_IDS else None
                hint = _MintHint(
                    mint=mint,
                    symbol=sym,
                    name=name,
                    earliest_created_ts=created_ts,
                    max_liquidity_usd=liq_usd,
                    launchpad_hint=launchpad_hint,
                    sources={"geckoterminal"},
                )
                self._merge_hint(out, hint)

            if len(pools) < 20:
                break

        return list(out.values())
