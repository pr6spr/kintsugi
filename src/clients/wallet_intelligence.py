from __future__ import annotations

from dataclasses import dataclass, field
import logging
import time
from typing import TYPE_CHECKING, Any

from src.models import SwapEvent

if TYPE_CHECKING:
    from src.clients.rpc_fallback import SolanaRpcFallback
    from src.state import StateStore

logger = logging.getLogger(__name__)

# Well-known CEX hot wallets & public relayers excluded from private-funder Sybil clustering
KNOWN_CEX_FUNDERS: frozenset[str] = frozenset(
    {
        "5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9",  # Binance 2
        "2ojv9BAiHUrvsm9gxDe7fJSzbNZSJcxZvf8dqmWGHG8S",  # Binance 1
        "AC5RDfQFmDS1deWZos921JfqscXdByf8BKHs5ACWjtW2",  # Bybit
        "H8sMJSCQxfKiFTCfDR3DUMLPwcRbM61LGFJ8N4dK3WjS",  # Coinbase 1
        "GJRs4FwHtemZ5ZE9x3FNvJ8TMwitKTh21yxdRPqn7npE",  # Coinbase 2
        "2AQdpHJ2JpcEgPiATUXjQxA8QmafFegfQwSLWSprPicm",  # Coinbase Hot
        "5VCwKtCXgCJ6kit5FybXjvriW3xELsFDhYrPSqtJNmcD",  # OKX
        "ASTyfSima4LLAdDgoFGkgqoKowG1LZFDr9fAQrg7iaJZ",  # MEXC
        "BmFdpraQhkiDQE6SnfG5omcA1VwzqfXrwtNYBwWTymy6",  # KuCoin
        "u6PJ8DtQuPFnfmwHbGFULQ4u4EgjDiyYKjVEsynXq2w",  # Gate.io
        "FWznbcNXWQuHTawe9RxvQ2LdCENssh12dsznf4RiouN5",  # Kraken
        "11111111111111111111111111111111",              # System Program
    }
)


def is_vanity_bot_wallet(wallet: str) -> bool:
    """
    Returns True for known vanity-grinded Solana sniper/copy-bot wallet farms
    (e.g. `sssss...`, `ssssss...`, mixed-case `sSSS...`). Case-insensitive 4-char
    prefix match (`P(random base58) ~ 1.4e-6`).
    """
    return (wallet or "").strip().lower().startswith("ssss")


@dataclass(slots=True)
class BuyerCohortProfile:
    alpha_wallets: list[str] = field(default_factory=list)
    serial_scalpers: set[str] = field(default_factory=set)
    sybil_wallets: set[str] = field(default_factory=set)


class WalletIntelligenceEngine:
    """
    Persistent cross-token wallet reputation & Sybil-cluster engine built at 0 extra Birdeye CU
    by ingesting every existing Birdeye swap batch fetched by `RevivalWatcher`:
      - Tracks `(wallet, mint)` buy/sell history in `wallet_token_entries` (30-day rolling TTL).
      - Auto-classifies `serial_scalper` (`tokens_bought >= 5` & `fast_flip_rate >= 70%`) so
        MEV / copy-bot scalp rings are stripped before buyer-breadth gates.
      - Auto-promotes `alpha` leaders (`wins_2x >= 2`, `tokens_bought >= 3`, `fast_flip_rate < 35%`)
        from backfilled 2x+/5x+ outcomes.
      - Detects private 1-hop shared-funder Sybil rings (`>= 3` non-CEX buyers with identical funder)
        on pre-fire candidates only.
    """

    def __init__(self, store: StateStore) -> None:
        self._store = store
        self._rep_cache: dict[str, dict[str, Any]] = {}
        self._funding_checked_until: dict[str, float] = {}

    async def hydrate(self) -> int:
        reps = await self._store.get_all_wallet_reputations()
        self._rep_cache = {w: dict(r) for w, r in reps.items()}
        now = time.time()
        demoted_bots: list[tuple[str, str, int, int, int, int, float, str, float]] = []
        for w, rec in self._rep_cache.items():
            if rec.get("funding_root"):
                self._funding_checked_until[w] = now + 86400.0
            role = str(rec.get("role") or "neutral")
            if is_vanity_bot_wallet(w) and role not in ("serial_scalper", "sybil_bundler"):
                rec["role"] = "serial_scalper"
                rec["updated_at"] = now
                demoted_bots.append(
                    (
                        w,
                        "serial_scalper",
                        int(rec.get("tokens_bought") or 0),
                        int(rec.get("fast_flips") or 0),
                        int(rec.get("wins_2x") or 0),
                        int(rec.get("wins_5x") or 0),
                        float(rec.get("alpha_score") or 0.0),
                        str(rec.get("funding_root") or ""),
                        now,
                    )
                )
        if demoted_bots:
            await self._store.upsert_wallet_reputations(demoted_bots)
            logger.info(
                "Demoted %d vanity-bot (`ssss*`) wallet(s) from alpha/neutral to serial_scalper",
                len(demoted_bots),
            )
        if self._rep_cache:
            logger.info(
                "Hydrated %d wallet reputation profile(s) from SQLite",
                len(self._rep_cache),
            )
        return len(self._rep_cache)

    async def ingest_swaps(
        self,
        mint: str,
        swaps: list[SwapEvent],
        mcap_usd: float,
        now_ts: float | None = None,
    ) -> None:
        if not mint or not swaps:
            return
        now = now_ts if now_ts is not None else time.time()

        # Aggregate per-wallet buy/sell stats within this swap batch
        per_wallet: dict[str, dict[str, Any]] = {}
        for ev in swaps:
            wallet = (ev.owner or "").strip()
            if not wallet or ev.volume_usd < 5.0:
                continue
            side = (ev.side or "").lower()
            if side not in ("buy", "sell"):
                continue
            rec = per_wallet.get(wallet)
            if rec is None:
                rec = {
                    "first_buy_ts": 0.0,
                    "total_buy_usd": 0.0,
                    "total_sell_usd": 0.0,
                    "first_sell_ts": 0.0,
                    "buy_tx_count": 0,
                    "sell_tx_count": 0,
                }
                per_wallet[wallet] = rec

            if side == "buy":
                rec["total_buy_usd"] += float(ev.volume_usd)
                rec["buy_tx_count"] += 1
                if ev.timestamp > 0.0 and (
                    rec["first_buy_ts"] <= 0.0 or ev.timestamp < rec["first_buy_ts"]
                ):
                    rec["first_buy_ts"] = float(ev.timestamp)
            else:
                rec["total_sell_usd"] += float(ev.volume_usd)
                rec["sell_tx_count"] += 1
                if ev.timestamp > 0.0 and (
                    rec["first_sell_ts"] <= 0.0 or ev.timestamp < rec["first_sell_ts"]
                ):
                    rec["first_sell_ts"] = float(ev.timestamp)

        if not per_wallet:
            return

        entry_rows = [
            (
                w,
                mint,
                rec["first_buy_ts"]
                if rec["first_buy_ts"] > 0.0
                else (now if rec["buy_tx_count"] > 0 else 0.0),
                max(0.0, float(mcap_usd or 0.0)) if rec["buy_tx_count"] > 0 else 0.0,
                rec["total_buy_usd"],
                rec["total_sell_usd"],
                rec["first_sell_ts"]
                if rec["first_sell_ts"] > 0.0
                else (now if rec["sell_tx_count"] > 0 else 0.0),
                rec["buy_tx_count"],
                rec["sell_tx_count"],
            )
            for w, rec in per_wallet.items()
        ]
        await self._store.upsert_wallet_token_entries(entry_rows)

        # Refresh reputation counts & auto-classify serial scalpers for touched wallets
        stats = await self._store.get_wallet_entry_stats(per_wallet.keys())
        rep_updates: list[tuple[str, str, int, int, int, int, float, str, float]] = []
        for w, (tokens_bought, fast_flips) in stats.items():
            if tokens_bought <= 0 and w not in self._rep_cache:
                continue
            prev = self._rep_cache.get(w) or {
                "wallet": w,
                "role": "neutral",
                "tokens_bought": 0,
                "fast_flips": 0,
                "wins_2x": 0,
                "wins_5x": 0,
                "alpha_score": 0.0,
                "funding_root": "",
                "updated_at": now,
            }
            role = str(prev.get("role") or "neutral")
            wins_2x = int(prev.get("wins_2x") or 0)
            wins_5x = int(prev.get("wins_5x") or 0)
            funding_root = str(prev.get("funding_root") or "")
            flip_rate = (fast_flips / tokens_bought) if tokens_bought > 0 else 0.0

            if role != "sybil_bundler":
                if is_vanity_bot_wallet(w):
                    role = "serial_scalper"
                elif tokens_bought >= 5 and flip_rate >= 0.70:
                    role = "serial_scalper"
                elif tokens_bought >= 3 and wins_2x >= 2 and flip_rate < 0.35:
                    role = "alpha"
                elif role == "alpha" and flip_rate >= 0.35:
                    role = "neutral"
                elif role == "serial_scalper" and flip_rate < 0.60:
                    role = "neutral"

            alpha_score = self._compute_alpha_score(
                tokens_bought, fast_flips, wins_2x, wins_5x
            )
            updated = {
                "wallet": w,
                "role": role,
                "tokens_bought": tokens_bought,
                "fast_flips": fast_flips,
                "wins_2x": wins_2x,
                "wins_5x": wins_5x,
                "alpha_score": alpha_score,
                "funding_root": funding_root,
                "updated_at": now,
            }
            self._rep_cache[w] = updated
            rep_updates.append(
                (
                    w,
                    role,
                    tokens_bought,
                    fast_flips,
                    wins_2x,
                    wins_5x,
                    alpha_score,
                    funding_root,
                    now,
                )
            )
        if rep_updates:
            await self._store.upsert_wallet_reputations(rep_updates)

    @staticmethod
    def _compute_alpha_score(
        tokens_bought: int, fast_flips: int, wins_2x: int, wins_5x: int
    ) -> float:
        if tokens_bought <= 0:
            return 0.0
        win_rate = wins_2x / max(1, tokens_bought)
        flip_rate = fast_flips / max(1, tokens_bought)
        raw = (win_rate * 60.0) + (wins_2x * 8.0) + (wins_5x * 14.0) - (flip_rate * 50.0)
        return round(max(0.0, min(100.0, raw)), 2)

    def classify_buyers(self, buyer_wallets: set[str]) -> BuyerCohortProfile:
        profile = BuyerCohortProfile()
        if not buyer_wallets:
            return profile

        funder_groups: dict[str, list[str]] = {}
        for raw in buyer_wallets:
            w = (raw or "").strip()
            if not w:
                continue
            if is_vanity_bot_wallet(w):
                profile.serial_scalpers.add(w)
                continue
            rec = self._rep_cache.get(w)
            if not rec:
                continue
            role = str(rec.get("role") or "neutral")
            tb = int(rec.get("tokens_bought") or 0)
            ff = int(rec.get("fast_flips") or 0)
            w2 = int(rec.get("wins_2x") or 0)
            flip_rate = (ff / tb) if tb > 0 else 0.0
            funder = str(rec.get("funding_root") or "").strip()

            if role == "sybil_bundler":
                profile.sybil_wallets.add(w)
            elif role == "serial_scalper" or (tb >= 5 and flip_rate >= 0.70):
                profile.serial_scalpers.add(w)
            elif role == "alpha" and w2 >= 2 and flip_rate < 0.35 and tb >= 3:
                profile.alpha_wallets.append(w)

            if funder and funder not in KNOWN_CEX_FUNDERS:
                funder_groups.setdefault(funder, []).append(w)

        for _funder, members in funder_groups.items():
            if len(members) >= 3:
                for m in members:
                    profile.sybil_wallets.add(m)
                    if m in profile.alpha_wallets:
                        profile.alpha_wallets.remove(m)

        profile.alpha_wallets.sort(
            key=lambda w: float(self._rep_cache.get(w, {}).get("alpha_score", 0.0)),
            reverse=True,
        )
        return profile

    def get_top_alpha_wallets(
        self, limit: int = 25, min_win_rate: float = 0.15
    ) -> list[str]:
        """
        Returns active promoted `role == "alpha"` wallets (enforcing
        `tokens_bought >= 3`, `wins_2x >= 2`, `fast_flip_rate < 35%`, and
        `wins_2x / tokens_bought >= min_win_rate` so degraded fast-flippers and
        low-WR spray-bots are excluded from the live WSS stream) ordered by
        `(wins_5x, wins_2x, alpha_score)` descending, capped at `limit`.
        """
        if limit <= 0 or not self._rep_cache:
            return []
        min_wr = max(0.0, float(min_win_rate))
        candidates: list[tuple[int, int, float, str]] = []
        for w, rec in self._rep_cache.items():
            clean = (w or "").strip()
            if not clean or is_vanity_bot_wallet(clean):
                continue
            if str(rec.get("role") or "") != "alpha":
                continue
            tb = int(rec.get("tokens_bought") or 0)
            ff = int(rec.get("fast_flips") or 0)
            wins_5x = int(rec.get("wins_5x") or 0)
            wins_2x = int(rec.get("wins_2x") or 0)
            flip_rate = (ff / tb) if tb > 0 else 0.0
            win_rate = (wins_2x / tb) if tb > 0 else 0.0
            if tb < 3 or wins_2x < 2 or flip_rate >= 0.35 or win_rate < (min_wr - 1e-9):
                continue
            alpha_score = float(rec.get("alpha_score") or 0.0)
            candidates.append((wins_5x, wins_2x, alpha_score, clean))
        candidates.sort(key=lambda item: (item[0], item[1], item[2], item[3]), reverse=True)
        return [item[3] for item in candidates[:limit]]

    def format_alpha_wallet_summaries(
        self,
        wallets: list[str],
        *,
        sol_by_wallet: dict[str, float] | None = None,
        pinned_wallets: set[str] | None = None,
        limit: int = 4,
    ) -> list[str]:
        """
        Formats compact per-wallet win-rate summary chips from the in-memory
        `_rep_cache` (0 extra RPC / Birdeye calls) for Telegram notifications:
          - Auto-learned wallet: `ACT2..TwBb 67% (2/3, 2×5x)` (+ `, 0.45 SOL` when provided)
          - Manually pinned wallet without SQLite history: `PIN1..9999 pinned` (+ ` (0.45 SOL)`)
        Preserves caller order when `sol_by_wallet` is supplied; otherwise sorts by
        `(win_rate, wins_5x, wins_2x, alpha_score)` descending.
        """
        clean_unique: list[str] = []
        seen: set[str] = set()
        for raw in wallets or []:
            w = (raw or "").strip()
            if w and w not in seen:
                seen.add(w)
                clean_unique.append(w)
        if not clean_unique:
            return []

        pinned = pinned_wallets or set()

        def _sort_key(w: str) -> tuple[float, int, int, float]:
            rec = self._rep_cache.get(w) or {}
            tb = int(rec.get("tokens_bought") or 0)
            w2 = int(rec.get("wins_2x") or 0)
            w5 = int(rec.get("wins_5x") or 0)
            sc = float(rec.get("alpha_score") or 0.0)
            wr = (w2 / tb) if tb > 0 else (-1.0 if w not in pinned else -0.5)
            return (wr, w5, w2, sc)

        ordered = (
            clean_unique
            if sol_by_wallet is not None
            else sorted(clean_unique, key=_sort_key, reverse=True)
        )
        cap = max(1, int(limit))
        chips: list[str] = []
        for w in ordered[:cap]:
            short = f"{w[:4]}..{w[-4:]}" if len(w) >= 10 else w
            rec = self._rep_cache.get(w) or {}
            tb = int(rec.get("tokens_bought") or 0)
            w2 = int(rec.get("wins_2x") or 0)
            w5 = int(rec.get("wins_5x") or 0)
            sol_val = (
                float(sol_by_wallet.get(w, 0.0))
                if sol_by_wallet is not None
                else 0.0
            )
            if tb > 0:
                wr_pct = round(100.0 * w2 / tb)
                inner: list[str] = [f"{w2}/{tb}"]
                if w5 > 0:
                    inner.append(f"{w5}×5x")
                if sol_val > 0.0:
                    inner.append(f"{sol_val:.2f} SOL")
                chips.append(f"{short} {wr_pct:.0f}% ({', '.join(inner)})")
            else:
                tag = "pinned" if w in pinned else "new"
                if sol_val > 0.0:
                    chips.append(f"{short} {tag} ({sol_val:.2f} SOL)")
                else:
                    chips.append(f"{short} {tag}")

        extra = len(ordered) - len(ordered[:cap])
        if extra > 0:
            chips.append(f"+{extra} more")
        return chips

    def get_funding_root(self, wallet: str) -> str:
        """Returns the cached 1-hop SOL funding root for `wallet`, or empty string if unknown."""
        clean = (wallet or "").strip()
        if not clean:
            return ""
        rec = self._rep_cache.get(clean)
        if not rec:
            return ""
        return str(rec.get("funding_root") or "").strip()

    async def cache_funding_root(
        self, wallet: str, funder: str, now_ts: float | None = None
    ) -> None:
        """Persists a newly resolved 1-hop SOL funding root into cache + SQLite."""
        clean_w = (wallet or "").strip()
        clean_f = (funder or "").strip()
        if not clean_w or not clean_f:
            return
        now = now_ts if now_ts is not None else time.time()
        prev = self._rep_cache.get(clean_w)
        if prev is not None and str(prev.get("funding_root") or "").strip() == clean_f:
            self._funding_checked_until[clean_w] = now + 86400.0
            return
        base = prev or {
            "wallet": clean_w,
            "role": "neutral",
            "tokens_bought": 0,
            "fast_flips": 0,
            "wins_2x": 0,
            "wins_5x": 0,
            "alpha_score": 0.0,
            "funding_root": "",
            "updated_at": now,
        }
        updated = {
            "wallet": clean_w,
            "role": str(base.get("role") or "neutral"),
            "tokens_bought": int(base.get("tokens_bought") or 0),
            "fast_flips": int(base.get("fast_flips") or 0),
            "wins_2x": int(base.get("wins_2x") or 0),
            "wins_5x": int(base.get("wins_5x") or 0),
            "alpha_score": float(base.get("alpha_score") or 0.0),
            "funding_root": clean_f,
            "updated_at": now,
        }
        self._rep_cache[clean_w] = updated
        self._funding_checked_until[clean_w] = now + 86400.0
        await self._store.upsert_wallet_reputations(
            [
                (
                    clean_w,
                    updated["role"],
                    updated["tokens_bought"],
                    updated["fast_flips"],
                    updated["wins_2x"],
                    updated["wins_5x"],
                    updated["alpha_score"],
                    clean_f,
                    now,
                )
            ]
        )

    async def recompute_reputation_from_outcomes(
        self,
        mint: str,
        peak_mult: float,
        now_ts: float | None = None,
    ) -> int:
        """
        Promotes wallets that bought `mint` early (without fast-flipping inside 180s)
        when backfilled outcomes confirm `>= 2.0x` or `>= 5.0x`. Idempotent per tier
        via `wallet_outcome_credits` so +1h and +6h updates never double-credit a mint.
        """
        if not mint or peak_mult < 2.0:
            return 0
        now = now_ts if now_ts is not None else time.time()
        new_tier = 2 if peak_mult >= 5.0 else 1
        prev_tier = await self._store.get_wallet_outcome_credit_tier(mint)
        if new_tier <= prev_tier:
            return 0

        entries = await self._store.get_mint_entry_wallets(mint)
        if not entries:
            await self._store.set_wallet_outcome_credit_tier(mint, new_tier, peak_mult, now)
            return 0

        add_2x = 1 if prev_tier < 1 <= new_tier else 0
        add_5x = 1 if prev_tier < 2 <= new_tier else 0

        eligible_wallets: list[str] = []
        for row in entries:
            w = str(row["wallet"])
            tb = float(row["total_buy_usd"])
            ts = float(row["total_sell_usd"])
            fb = float(row["first_buy_ts"])
            fs = float(row["first_sell_ts"])
            is_fast_flip = (
                tb > 0.0
                and fb > 0.0
                and fs >= fb
                and (fs - fb) <= 180.0
                and ts >= 0.80 * tb
            )
            if not is_fast_flip:
                eligible_wallets.append(w)

        if not eligible_wallets:
            await self._store.set_wallet_outcome_credit_tier(mint, new_tier, peak_mult, now)
            return 0

        stats = await self._store.get_wallet_entry_stats(eligible_wallets)
        updates: list[tuple[str, str, int, int, int, int, float, str, float]] = []
        for w in eligible_wallets:
            prev = self._rep_cache.get(w) or {
                "wallet": w,
                "role": "neutral",
                "tokens_bought": 0,
                "fast_flips": 0,
                "wins_2x": 0,
                "wins_5x": 0,
                "alpha_score": 0.0,
                "funding_root": "",
                "updated_at": now,
            }
            tb_cnt, ff_cnt = stats.get(
                w, (int(prev.get("tokens_bought") or 1), int(prev.get("fast_flips") or 0))
            )
            wins_2x = int(prev.get("wins_2x") or 0) + add_2x
            wins_5x = int(prev.get("wins_5x") or 0) + add_5x
            role = str(prev.get("role") or "neutral")
            flip_rate = (ff_cnt / tb_cnt) if tb_cnt > 0 else 0.0
            funding_root = str(prev.get("funding_root") or "")

            if role != "sybil_bundler":
                if is_vanity_bot_wallet(w):
                    role = "serial_scalper"
                elif tb_cnt >= 5 and flip_rate >= 0.70:
                    role = "serial_scalper"
                elif tb_cnt >= 3 and wins_2x >= 2 and flip_rate < 0.35:
                    role = "alpha"
                elif role == "alpha" and flip_rate >= 0.35:
                    role = "neutral"

            alpha_score = self._compute_alpha_score(tb_cnt, ff_cnt, wins_2x, wins_5x)
            self._rep_cache[w] = {
                "wallet": w,
                "role": role,
                "tokens_bought": tb_cnt,
                "fast_flips": ff_cnt,
                "wins_2x": wins_2x,
                "wins_5x": wins_5x,
                "alpha_score": alpha_score,
                "funding_root": funding_root,
                "updated_at": now,
            }
            updates.append(
                (w, role, tb_cnt, ff_cnt, wins_2x, wins_5x, alpha_score, funding_root, now)
            )

        await self._store.upsert_wallet_reputations(updates)
        await self._store.set_wallet_outcome_credit_tier(mint, new_tier, peak_mult, now)
        return len(updates)

    async def check_shared_funding_roots(
        self,
        buyers: list[str],
        rpc: SolanaRpcFallback,
        now_ts: float | None = None,
    ) -> tuple[bool, str]:
        """
        Invoked ONLY on pre-fire candidates (~10-30 calls/day). Resolves 1-hop SOL funder
        for up to 6 uncached buyer wallets; if >= 3 non-CEX buyers share the exact same
        private funder wallet, tags the cluster `sybil_bundler` and returns
        `(True, "auto_sybil_funding_cluster")`.
        """
        clean_buyers = [w.strip() for w in dict.fromkeys(buyers) if w and w.strip()]
        if len(clean_buyers) < 3:
            return False, ""
        now = now_ts if now_ts is not None else time.time()

        if len(self._funding_checked_until) > 10_000:
            self._funding_checked_until = {
                k: exp for k, exp in self._funding_checked_until.items() if exp > now
            }

        uncached = [
            w
            for w in clean_buyers
            if now >= self._funding_checked_until.get(w, 0.0)
            and not str(self._rep_cache.get(w, {}).get("funding_root") or "")
        ][:6]

        new_funders: dict[str, str] = {}
        if rpc.enabled:
            for w in uncached:
                funder = await rpc.get_wallet_funding_root(w)
                if funder:
                    new_funders[w] = funder
                    self._funding_checked_until[w] = now + 86400.0
                else:
                    # Short retry TTL (15m) so transient RPC 429s / timeouts never permanently poison lookup
                    self._funding_checked_until[w] = now + 900.0

        funder_to_buyers: dict[str, list[str]] = {}
        for w in clean_buyers:
            funder = new_funders.get(w) or str(
                self._rep_cache.get(w, {}).get("funding_root") or ""
            )
            if funder and funder not in KNOWN_CEX_FUNDERS:
                funder_to_buyers.setdefault(funder, []).append(w)

        sybil_members: set[str] = set()
        for _funder, members in funder_to_buyers.items():
            if len(members) >= 3:
                sybil_members.update(members)

        # Persist newly discovered funding roots + any newly tagged sybil clusters
        touched = set(new_funders.keys()) | sybil_members
        if touched:
            rep_updates: list[tuple[str, str, int, int, int, int, float, str, float]] = []
            for w in touched:
                prev = self._rep_cache.get(w) or {
                    "wallet": w,
                    "role": "neutral",
                    "tokens_bought": 0,
                    "fast_flips": 0,
                    "wins_2x": 0,
                    "wins_5x": 0,
                    "alpha_score": 0.0,
                    "funding_root": "",
                    "updated_at": now,
                }
                funder = new_funders.get(w) or str(prev.get("funding_root") or "")
                role = "sybil_bundler" if w in sybil_members else str(prev.get("role") or "neutral")
                updated = {
                    "wallet": w,
                    "role": role,
                    "tokens_bought": int(prev.get("tokens_bought") or 0),
                    "fast_flips": int(prev.get("fast_flips") or 0),
                    "wins_2x": int(prev.get("wins_2x") or 0),
                    "wins_5x": int(prev.get("wins_5x") or 0),
                    "alpha_score": float(prev.get("alpha_score") or 0.0),
                    "funding_root": funder,
                    "updated_at": now,
                }
                self._rep_cache[w] = updated
                rep_updates.append(
                    (
                        w,
                        role,
                        updated["tokens_bought"],
                        updated["fast_flips"],
                        updated["wins_2x"],
                        updated["wins_5x"],
                        updated["alpha_score"],
                        funder,
                        now,
                    )
                )
            await self._store.upsert_wallet_reputations(rep_updates)

        if sybil_members:
            return True, "auto_sybil_funding_cluster"
        return False, ""
