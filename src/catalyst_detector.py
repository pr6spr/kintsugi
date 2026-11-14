from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import logging
import re
import time
from typing import Awaitable, Callable

from src.config import ScannerConfig
from src.models import NewLaunchEvent
from src.state import StateStore

logger = logging.getLogger(__name__)

TOKEN_RE = re.compile(r"[a-z0-9]{3,24}")
ORDINAL_OR_MULT_RE = re.compile(r"^\d+(?:st|nd|rd|th|x|k|m|b|s|d|h)$")

# High-frequency generic crypto/meme & English filler words excluded from triggering catalyst bursts
STOPWORDS: frozenset[str] = frozenset(
    {
        "sol", "solana", "coin", "coins", "aicoin", "token", "tokens", "meme", "memes",
        "memecoin", "pump", "pumpfun", "fun", "inu", "doge", "shib", "pepe",
        "cat", "cats", "kitty", "dog", "dogs", "puppy", "frog", "ape", "apes",
        "ai", "agi", "agent", "agents", "bot", "bots", "gpt", "llm",
        "official", "real", "original", "classic", "the", "and", "for", "with",
        "from", "this", "that", "your", "you", "are", "not", "all", "just",
        "baby", "mini", "micro", "super", "mega", "giga", "hyper", "ultra",
        "king", "queen", "lord", "god", "boss", "elon", "musk", "trump",
        "maga", "usa", "america", "american", "china", "chinese", "japan",
        "based", "chad", "chads", "wojak", "bull", "bear", "moon", "mars",
        "rich", "money", "cash", "gold", "dollar", "usd", "usdc", "usdt",
        "vip", "pro", "max", "plus", "new", "first", "one", "two", "zero",
        "cto", "dev", "dex", "swap", "dao", "nft", "web3", "crypto", "chain",
        "labs", "protocol", "network", "finance", "defi", "capital", "fund",
        "test", "testing", "launch", "free", "buy", "sell", "hold", "hodl",
        "sent", "send", "said", "says", "made", "make", "back", "good", "best",
        "next", "time", "life", "year", "days", "today", "live", "post", "tweet",
        "news", "play", "game", "world", "love", "like", "more", "most", "very",
        "here", "what", "when", "where", "will", "have", "been", "into", "over",
        # Generic English / social-meta filler words observed in live launch titles
        "actual", "actually", "name", "named", "names", "state", "states",
        "follow", "followed", "following", "followers", "founder", "founders",
        "artist", "artists", "creator", "creators", "survivor", "called", "calling",
        "about", "after", "before", "every", "other", "their", "there", "these",
        "those", "which", "while", "thing", "things", "people", "person", "human",
        "video", "photo", "image", "picture", "stream", "streaming", "watch",
        "watching", "tweeted", "posted", "account", "profile", "wallet", "wallets",
        "holder", "holders", "market", "trading", "trader", "traders", "volume",
        "price", "chart", "charts", "community", "takeover", "revival", "return",
        "returns", "only", "ever", "never", "some", "same", "such", "than", "then",
        "them", "they", "were", "also", "even", "still", "last", "long", "great",
        "little", "own", "right", "high", "small", "large", "early", "young",
        "again", "once", "always", "going", "gonna",
    }
)


def extract_keywords(symbol: str, name: str) -> set[str]:
    """
    Extracts normalized candidate lore keywords from a token's symbol & name.
    - Symbol allows length >= 3 (e.g. 'GUS', 'BOB', 'LEO')
    - Name words require length >= 4 to avoid noisy 3-letter English fragments
    """
    out: set[str] = set()
    sym_clean = re.sub(r"[^a-z0-9]", "", (symbol or "").lower())
    if (
        3 <= len(sym_clean) <= 20
        and not sym_clean.isdigit()
        and not ORDINAL_OR_MULT_RE.match(sym_clean)
        and sym_clean not in STOPWORDS
    ):
        out.add(sym_clean)

    for match in TOKEN_RE.findall((name or "").lower()):
        if (
            len(match) >= 4
            and not match.isdigit()
            and not ORDINAL_OR_MULT_RE.match(match)
            and match not in STOPWORDS
        ):
            out.add(match)
    return out


@dataclass(slots=True)
class ActiveCatalyst:
    keyword: str
    triggered_at: float
    expires_at: float
    last_search_at: float
    mint_count_90s: int


class CatalystDetector:
    """
    Turns new slop deployments (<90m old) into a zero-X-API catalyst sensor:
    1) Immediately registers every new launch into StateStore's young-mint negative cache.
    2) Tracks per-keyword deployment velocity in a 90s burst window vs 60m rolling baseline.
    3) Fires an async proactive search callback when a rare keyword bursts (>=4 unique mints,
       >=2 deployers when deployer known, and >=3x prior hourly rate).
    """

    SEARCH_COOLDOWN_SEC = 180.0

    def __init__(
        self,
        config: ScannerConfig,
        store: StateStore,
        on_keyword_burst: Callable[[str, int], Awaitable[None]] | None = None,
    ) -> None:
        self._cfg = config
        self._store = store
        self._on_burst = on_keyword_burst

        # Deduplicate launches seen on both PumpPortal WS and Jupiter /recent
        self._seen_launch_mints: dict[str, float] = {}
        # keyword -> deque of (timestamp, mint, deployer)
        self._history: dict[str, deque[tuple[float, str, str]]] = {}
        self._active: dict[str, ActiveCatalyst] = {}
        self._turbo_until_ts: float = 0.0

    def is_turbo_active(self, now_ts: float | None = None) -> bool:
        now = now_ts if now_ts is not None else time.time()
        return now < self._turbo_until_ts

    async def hydrate_from_store(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        rows = await self._store.load_active_catalysts(now)
        for kw, trig, exp, lsearch, cnt in rows:
            self._active[kw] = ActiveCatalyst(
                keyword=kw,
                triggered_at=trig,
                expires_at=exp,
                last_search_at=lsearch,
                mint_count_90s=cnt,
            )
        if self._active:
            logger.info(
                "Hydrated %d active catalyst(s) from SQLite: %s",
                len(self._active),
                list(self._active.keys()),
            )
        return len(self._active)

    def active_keywords(self, now_ts: float | None = None) -> dict[str, ActiveCatalyst]:
        now = now_ts if now_ts is not None else time.time()
        expired = [k for k, v in self._active.items() if v.expires_at <= now]
        for k in expired:
            self._active.pop(k, None)
        return dict(self._active)

    def match_candidate(
        self, symbol: str, name: str, now_ts: float | None = None
    ) -> tuple[bool, str | None, int]:
        """Returns (matched, keyword, burst_mint_count) if token matches an active catalyst."""
        active = self.active_keywords(now_ts)
        if not active:
            return False, None, 0
        kws = extract_keywords(symbol, name)
        best_kw: str | None = None
        best_count = 0
        for kw in kws:
            cat = active.get(kw)
            if cat is not None and cat.mint_count_90s > best_count:
                best_kw = kw
                best_count = cat.mint_count_90s
        if best_kw is not None:
            return True, best_kw, best_count
        return False, None, 0

    async def ingest_launch(
        self, evt: NewLaunchEvent, now_ts: float | None = None
    ) -> list[str]:
        """
        Processes a newly deployed token. Returns list of newly triggered burst keywords.
        """
        now = now_ts if now_ts is not None else evt.created_at_ts or time.time()

        # Always register young mint in negative cache first (O(1) fast path)
        self._store.mark_young_fast(
            evt.mint, evt.created_at_ts, self._cfg.min_token_age_minutes
        )

        if evt.mint in self._seen_launch_mints:
            return []
        self._seen_launch_mints[evt.mint] = now
        if len(self._seen_launch_mints) > 15000:
            cutoff = now - self._cfg.catalyst_baseline_seconds
            self._seen_launch_mints = {
                m: ts for m, ts in self._seen_launch_mints.items() if ts >= cutoff
            }

        keywords = extract_keywords(evt.symbol, evt.name)
        if not keywords:
            return []

        baseline_win = self._cfg.catalyst_baseline_seconds
        burst_win = self._cfg.catalyst_window_seconds
        prior_span = max(60.0, baseline_win - burst_win)

        triggered: list[str] = []
        for kw in keywords:
            dq = self._history.setdefault(kw, deque())
            dq.append((now, evt.mint, evt.deployer))

            # Evict entries older than 60m baseline
            baseline_cutoff = now - baseline_win
            while dq and dq[0][0] < baseline_cutoff:
                dq.popleft()

            burst_cutoff = now - burst_win
            burst_mints: set[str] = set()
            burst_deployers: set[str] = set()
            all_mints_60m: set[str] = set()

            for ts, mint, dep in dq:
                all_mints_60m.add(mint)
                if ts >= burst_cutoff:
                    burst_mints.add(mint)
                    if dep:
                        burst_deployers.add(dep)

            count_90s = len(burst_mints)
            if count_90s < self._cfg.catalyst_min_unique_mints:
                continue

            # Anti-single-deployer-spam check: if deployers are known, require >=2 wallets
            if burst_deployers and len(burst_deployers) < 2:
                continue

            prior_count = max(0, len(all_mints_60m) - count_90s)
            expected_90s = prior_count * (burst_win / prior_span)
            required = max(1.0, expected_90s) * self._cfg.catalyst_min_burst_multiple
            if count_90s < required:
                continue

            existing = self._active.get(kw)
            should_search = (
                existing is None
                or (now - existing.last_search_at) >= self.SEARCH_COOLDOWN_SEC
            )

            cat_obj = ActiveCatalyst(
                keyword=kw,
                triggered_at=existing.triggered_at if existing else now,
                expires_at=now + self._cfg.catalyst_active_ttl_seconds,
                last_search_at=now if should_search else existing.last_search_at,
                mint_count_90s=max(count_90s, existing.mint_count_90s if existing else 0),
            )
            self._active[kw] = cat_obj
            await self._store.upsert_active_catalyst(
                keyword=cat_obj.keyword,
                triggered_at=cat_obj.triggered_at,
                expires_at=cat_obj.expires_at,
                last_search_at=cat_obj.last_search_at,
                mint_count_90s=cat_obj.mint_count_90s,
            )
            self._turbo_until_ts = max(
                self._turbo_until_ts, now + self._cfg.birdeye_turbo_duration_sec
            )

            if should_search:
                triggered.append(kw)
                logger.info(
                    "CATALYST BURST DETECTED: keyword='%s' (%d new mints in %.0fs)",
                    kw,
                    count_90s,
                    burst_win,
                )
                if self._on_burst is not None:
                    await self._on_burst(kw, count_90s)

        return triggered
