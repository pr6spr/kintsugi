from __future__ import annotations

from dataclasses import replace
import logging
import time
from typing import Awaitable, Callable

from src.clients.robinhood_rpc import RobinhoodRpcClient, is_excluded_robinhood_base
from src.clients.robinhood_safety import RobinhoodAuditResult, RobinhoodSafetyInspector
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.scoring.coiled_score import (
    compute_coiled_breakout_score,
    compute_pre_pop_55m_change_pct,
)
from src.scoring.revival_score import RevivalScoreBreakdown, compute_revival_score
from src.state import StateStore

logger = logging.getLogger(__name__)

RobinhoodAlertCallback = Callable[
    [WatchedCandidate, TokenSnapshot, RevivalScoreBreakdown, str | None],
    Awaitable[bool],
]


class RobinhoodWatcher:
    """
    Two-tier persistent Robinhood Chain (`chainId = 4663`) Revival & Coiled Breakout watcher:
      - Enforces strict `>= 90m` anti-slop age gate (on-chain mint-transfer fallback when needed).
      - Enforces `$4,000 <= FDV <= $30,000` entry window (`<= $42,000` mid-hold, `Liq >= $1,500`).
      - Evaluates `HOOD REVIVAL` and `HOOD COILED` lanes (`64.0 <= score <= 80.9`) with `45s`
        hold confirmation, real EOA `tx.from` flipper-churn checks, and KyberSwap + `eth_simulateV1`
        honeypot & `<= 5.0%` buy/sell tax gating.
    """

    SCORE_VERSION = "v6.8-hood"
    WARM_SHARDS = 4

    def __init__(
        self,
        config: ScannerConfig,
        store: StateStore,
        rpc: RobinhoodRpcClient,
        safety: RobinhoodSafetyInspector,
        on_alert: RobinhoodAlertCallback,
    ) -> None:
        self._cfg = config
        self._store = store
        self._rpc = rpc
        self._safety = safety
        self._on_alert = on_alert
        self._ring: dict[str, WatchedCandidate] = {}
        self._verified_launchpad_mints: set[str] = set()
        self._warm_shard_idx: int = 0
        self._last_warm_poll_ts: float = 0.0

    @property
    def watched_count(self) -> int:
        return len(self._ring)

    def _lock_key(self, mint: str) -> str:
        return f"robinhood:{mint.lower()}"

    async def hydrate_from_store(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        await self._rpc.hydrate_from_store()
        rows = await self._store.load_robinhood_watched_candidates(now)
        ttl = self._cfg.watch_ttl_seconds
        for wc in rows:
            mint_l = wc.mint.lower()
            if (
                self._cfg.robinhood_launchpad_only
                and (len(wc.symbol.strip()) > 20 or len(wc.name.strip()) > 80)
            ):
                await self._store.remove_robinhood_watched_candidate(mint_l)
                await self._store.record_rejected(
                    self._lock_key(mint_l),
                    "non_launchpad:seo_spam_metadata",
                    86400.0,
                    now_ts=now,
                )
                continue
            wc.expires_at = min(wc.expires_at, wc.enrolled_at + ttl)
            if wc.expires_at > now:
                self._ring[mint_l] = wc
        if self._ring:
            logger.info(
                "Hydrated %d Robinhood watched candidate(s) from SQLite",
                len(self._ring),
            )
        return len(self._ring)

    async def _ensure_launchpad_eligible(
        self,
        mint: str,
        dex_id: str,
        symbol: str,
        name: str,
        created_at_ts: float | None,
        now_ts: float,
    ) -> tuple[bool, str, bool]:
        mint_l = mint.lower()
        if not self._cfg.robinhood_launchpad_only:
            return True, "", True
        if mint_l in self._verified_launchpad_mints:
            cached = self._rpc._launchpad_cache.get(mint_l)
            return True, (cached[1] if cached else "launchpad"), True
        ok_lp, lp_tag, definitive = await self._rpc.verify_launchpad_token(
            mint_l,
            dex_id=dex_id,
            symbol=symbol,
            name=name,
            created_at_ts=created_at_ts,
        )
        if ok_lp:
            self._verified_launchpad_mints.add(mint_l)
            return True, lp_tag, True
        if definitive:
            await self._store.record_rejected(
                self._lock_key(mint_l),
                f"non_launchpad:{lp_tag}",
                86400.0,
                now_ts=now_ts,
            )
        return False, lp_tag, definitive

    async def _scrub_legacy_watches_step(
        self, now_ts: float, limit: int = 3
    ) -> int:
        if not self._cfg.robinhood_launchpad_only or not self._ring:
            return 0
        unverified = [
            wc
            for m, wc in list(self._ring.items())
            if m not in self._verified_launchpad_mints
        ][:limit]
        evicted = 0
        for wc in unverified:
            mint_l = wc.mint.lower()
            ok_lp, lp_tag, definitive = await self._ensure_launchpad_eligible(
                mint_l,
                dex_id=wc.dex_id,
                symbol=wc.symbol,
                name=wc.name,
                created_at_ts=wc.created_at_ts,
                now_ts=now_ts,
            )
            if not ok_lp and definitive:
                self._ring.pop(mint_l, None)
                await self._store.remove_robinhood_watched_candidate(mint_l)
                evicted += 1
                logger.info(
                    "EVICTED NON-LAUNCHPAD [HOOD] %s (%s) | reason=%s",
                    wc.symbol,
                    mint_l,
                    lp_tag,
                )
        return evicted

    def _required_silence_minutes(self, age_minutes: float) -> float:
        if age_minutes >= 1440.0:
            return self._cfg.older_min_silence_minutes
        return self._cfg.same_day_min_silence_minutes

    async def enroll_candidate(
        self,
        snap: TokenSnapshot,
        source_tag: str = "rh_screener",
        now_ts: float | None = None,
    ) -> bool:
        if not self._cfg.robinhood_mode:
            return False
        now = now_ts if now_ts is not None else time.time()
        mint = snap.mint.strip().lower()
        if is_excluded_robinhood_base(mint, snap.symbol):
            return False
        lock_key = self._lock_key(mint)
        if self._store.should_skip_fast(lock_key, now):
            return False

        # Liquidity & FDV bounds
        if snap.liquidity < self._cfg.robinhood_min_liquidity_usd:
            return False
        if not (
            self._cfg.robinhood_min_mcap_usd
            <= snap.mcap
            <= self._cfg.robinhood_max_mcap_usd
        ):
            return False

        # Strict >= 90m anti-slop age gate (DexScreener pairCreatedAt or on-chain Transfer(0x0) proof)
        age_m = snap.age_minutes(now)
        min_age = self._cfg.robinhood_min_token_age_minutes
        if age_m is not None:
            if age_m < min_age:
                created_est = snap.created_at_ts or (now - age_m * 60.0)
                await self._store.record_young(lock_key, created_est, min_age)
                return False
        else:
            is_old = await self._rpc.verify_age_at_least_minutes(mint, min_age)
            if not is_old:
                await self._store.record_rejected(
                    lock_key, "young_unindexed_mint", 900.0, now_ts=now
                )
                return False
            age_m = min_age

        pool_key = (snap.first_pool_id or snap.graduated_pool or "").lower()
        pool_meta = self._rpc._pool_meta.get(pool_key) if pool_key else None
        dex_id = pool_meta.dex_id if pool_meta else "uniswap"
        q_sym = pool_meta.quote_symbol if pool_meta else "WETH"

        existing = self._ring.get(mint)
        if existing is not None:
            ok_lp_ex, _, def_ex = await self._ensure_launchpad_eligible(
                mint,
                dex_id=existing.dex_id or dex_id,
                symbol=snap.symbol or existing.symbol,
                name=snap.name or existing.name,
                created_at_ts=snap.created_at_ts or existing.created_at_ts,
                now_ts=now,
            )
            if not ok_lp_ex:
                if def_ex:
                    self._ring.pop(mint, None)
                    await self._store.remove_robinhood_watched_candidate(mint)
                return False
            existing.last_snapshot = snap
            if snap.vol_5m < 50.0 and snap.mcap > 0.0:
                existing.entry_mcap = min(existing.entry_mcap, snap.mcap)
            if snap.vol_5m >= 25.0:
                existing.hot_until_ts = max(
                    existing.hot_until_ts, now + self._cfg.watch_hot_window_seconds
                )
            return True

        # Classify candidate eligibility: dormant Revival watch OR Coiled consolidation floor
        prior_55m_vol = max(0.0, snap.vol_1h - snap.vol_5m)
        prior_limit = (
            self._cfg.older_prior_day_max_vol_usd
            if age_m >= 1440.0
            else self._cfg.same_day_prior_hour_max_vol_usd
        )
        is_quiet_revival = (
            prior_55m_vol <= prior_limit
            or (snap.vol_1h > 0.0 and (snap.vol_5m / snap.vol_1h) >= 0.70)
        )
        is_coiled_box = (
            self._cfg.coiled_mode
            and snap.vol_1h >= 600.0
            and abs(snap.price_change_1h) <= 65.0
        )
        if not is_quiet_revival and not is_coiled_box:
            return False

        ok_lp, lp_tag, _ = await self._ensure_launchpad_eligible(
            mint,
            dex_id=dex_id,
            symbol=snap.symbol,
            name=snap.name,
            created_at_ts=snap.created_at_ts,
            now_ts=now,
        )
        if not ok_lp:
            return False
        if lp_tag:
            snap.launchpad = lp_tag

        req_silence = self._required_silence_minutes(age_m)
        silence_verified = prior_55m_vol <= 5.0 and snap.vol_6h <= prior_limit
        silence_min = req_silence if silence_verified else 0.0
        hot_dur = (
            self._cfg.watch_hot_window_seconds
            if snap.vol_5m >= 25.0
            else self._cfg.watch_proactive_idle_hot_seconds
        )
        wc = WatchedCandidate(
            mint=mint,
            symbol=snap.symbol or "UNKNOWN",
            name=snap.name or snap.symbol or "",
            age_minutes=age_m,
            created_at_ts=snap.created_at_ts,
            enrolled_at=now,
            expires_at=now + self._cfg.watch_ttl_seconds,
            entry_mcap=snap.mcap,
            silence_minutes=silence_min,
            hot_until_ts=now + hot_dur,
            source_tag=source_tag,
            silence_verified=silence_verified,
            coiled_candidate=bool(is_coiled_box and not is_quiet_revival),
            chain="robinhood",
            pool_address=pool_key,
            dex_id=dex_id,
            quote_symbol=q_sym,
            last_snapshot=snap,
        )
        self._ring[mint] = wc
        await self._store.upsert_robinhood_watched_candidate(wc)
        logger.info(
            "WATCHING [HOOD] %s (%s) | mc=$%.0f | liq=$%.0f | age=%.0fm | dex=%s | lp=%s | lane=%s",
            wc.symbol,
            wc.mint,
            snap.mcap,
            snap.liquidity,
            age_m,
            dex_id,
            lp_tag or "any",
            "coiled" if wc.coiled_candidate else "revival",
        )
        await self._evaluate_candidate(wc, snap, now)
        return True

    async def run_discovery_sweep_once(self, now_ts: float | None = None) -> int:
        if not self._cfg.robinhood_mode:
            return 0
        now = now_ts if now_ts is not None else time.time()
        snaps = await self._rpc.sweep_dexscreener_robinhood(now_ts=now)
        snaps.sort(key=lambda s: s.buy_vol_5m, reverse=True)
        enrolled = 0
        for snap in snaps:
            if await self.enroll_candidate(snap, source_tag="rh_dex_sweep", now_ts=now):
                enrolled += 1
        return enrolled

    async def poll_once(self, now_ts: float | None = None) -> int:
        if not self._cfg.robinhood_mode:
            return 0
        now = now_ts if now_ts is not None else time.time()

        # 1) Stream real-time V2/V3/V4 Swap logs from Robinhood sequencer RPC
        touched_pools = await self._rpc.poll_recent_swaps(now_ts=now)
        unknown_pools = [
            pk for pk in touched_pools if pk not in self._rpc._pool_meta
        ]
        if unknown_pools:
            resolved = await self._rpc.fetch_pairs_by_pool_keys(
                unknown_pools[:25], now_ts=now
            )
            for meta in resolved.values():
                snap_new = self._rpc.build_snapshot(meta, now)
                await self.enroll_candidate(snap_new, source_tag="rh_swap_stream", now_ts=now)

        # Promote already-known pools that just printed swaps!
        for pk in touched_pools:
            meta = self._rpc._pool_meta.get(pk)
            if meta is None:
                continue
            mint = meta.base_token
            if mint not in self._ring:
                snap_touch = self._rpc.build_snapshot(meta, now)
                if snap_touch.buy_vol_5m >= 150.0:
                    await self.enroll_candidate(
                        snap_touch, source_tag="rh_swap_wakeup", now_ts=now
                    )
            else:
                if (
                    not self._cfg.robinhood_launchpad_only
                    or mint in self._verified_launchpad_mints
                ):
                    self._ring[mint].hot_until_ts = max(
                        self._ring[mint].hot_until_ts,
                        now + self._cfg.watch_hot_window_seconds,
                    )

        await self._scrub_legacy_watches_step(now, limit=3)

        if not self._ring:
            return 0

        # 2) Prune expired watches
        expired = [m for m, wc in self._ring.items() if wc.expires_at <= now]
        for m in expired:
            self._ring.pop(m, None)
            await self._store.remove_robinhood_watched_candidate(m)

        if not self._ring:
            return 0

        # 3) Select Hot tier (every 3s) + 1 staggered Warm shard (every 3s -> 12s full cycle)
        hot_mints = [m for m, wc in self._ring.items() if wc.is_hot(now)]
        warm_all = sorted(m for m in self._ring if m not in hot_mints)
        warm_due: list[str] = []
        if warm_all:
            shard = self._warm_shard_idx % self.WARM_SHARDS
            self._warm_shard_idx += 1
            warm_due = [
                m for idx, m in enumerate(warm_all) if idx % self.WARM_SHARDS == shard
            ]

        batch_mints = list(dict.fromkeys(hot_mints + warm_due))
        if not batch_mints:
            return 0

        snaps = await self._rpc.fetch_by_token_addresses(batch_mints, now_ts=now)
        dispatched = 0
        for mint in batch_mints:
            wc = self._ring.get(mint)
            snap = snaps.get(mint)
            if wc is None or snap is None:
                continue
            wc.last_snapshot = snap

            # Dormant trough entry_mcap re-anchoring
            if snap.vol_5m < 50.0 and snap.mcap > 0.0:
                wc.entry_mcap = min(wc.entry_mcap, snap.mcap)

            # Evict escaped >$45k runners or 3h dead zero-volume watches
            if (
                wc.armed_at_ts <= 0.0
                and snap.mcap >= self._cfg.robinhood_evict_mcap_usd
                and snap.liquidity >= 4000.0
            ):
                self._ring.pop(mint, None)
                await self._store.remove_robinhood_watched_candidate(mint)
                continue
            if (
                wc.armed_at_ts <= 0.0
                and (now - wc.enrolled_at) >= self._cfg.watch_idle_zero_vol_ttl_seconds
                and snap.vol_5m == 0.0
                and snap.vol_1h == 0.0
                and snap.vol_6h == 0.0
            ):
                self._ring.pop(mint, None)
                await self._store.remove_robinhood_watched_candidate(mint)
                continue

            if (
                snap.vol_5m >= 25.0
                and snap.mcap <= self._cfg.robinhood_armed_max_mcap_usd
                and (
                    not self._cfg.robinhood_launchpad_only
                    or mint in self._verified_launchpad_mints
                )
            ):
                wc.hot_until_ts = max(
                    wc.hot_until_ts, now + self._cfg.watch_hot_window_seconds
                )

            if await self._evaluate_candidate(wc, snap, now):
                dispatched += 1

        return dispatched

    @staticmethod
    def _audit_eoa_swaps_5m(
        events: list[SwapEvent], now_ts: float
    ) -> tuple[int, int, float, float]:
        """
        Returns `(net_accum_buyers_5m, total_buyers_5m, flipper_ratio_5m, off_15m_high_pct)`
        from EOA-resolved Swap events, stripping 1:1 wash-bot ping-pong (`buy - sell < $5`).
        """
        t_5m = now_ts - 300.0
        t_15m = now_ts - 900.0
        buy_by_owner: dict[str, float] = {}
        sell_by_owner: dict[str, float] = {}
        high_15m = 0.0
        latest_px = 0.0
        tx_5m = 0

        for ev in events:
            if ev.timestamp >= t_15m and ev.price_usd > high_15m:
                high_15m = ev.price_usd
            if ev.price_usd > 0.0:
                latest_px = ev.price_usd
            if ev.timestamp < t_5m or not ev.owner:
                continue
            tx_5m += 1
            if ev.side == "buy":
                buy_by_owner[ev.owner] = buy_by_owner.get(ev.owner, 0.0) + ev.volume_usd
            elif ev.side == "sell":
                sell_by_owner[ev.owner] = sell_by_owner.get(ev.owner, 0.0) + ev.volume_usd

        all_buyers = {w for w, b in buy_by_owner.items() if b >= 5.0}
        net_buyers = {
            w for w in all_buyers if (buy_by_owner.get(w, 0.0) - sell_by_owner.get(w, 0.0)) >= 5.0
        }
        flippers = {w for w in all_buyers if sell_by_owner.get(w, 0.0) >= 5.0}
        flip_ratio = (len(flippers) / len(all_buyers)) if all_buyers else 0.0
        off_high_pct = (
            max(0.0, ((high_15m - latest_px) / high_15m) * 100.0)
            if (high_15m > 0.0 and latest_px > 0.0)
            else 0.0
        )
        # Guard extreme wash churn (> 5.5 swaps/trader)
        traders_5m = len(set(buy_by_owner) | set(sell_by_owner))
        if traders_5m > 0 and (tx_5m / traders_5m) > 5.5 and len(net_buyers) < 4:
            return 0, len(all_buyers), 1.0, off_high_pct
        return len(net_buyers), len(all_buyers), flip_ratio, off_high_pct

    def _disarm(self, wc: WatchedCandidate) -> None:
        wc.armed_at_ts = 0.0
        wc.armed_mcap = 0.0
        wc.armed_peak_mcap = 0.0
        wc.armed_lane = ""

    async def _evaluate_candidate(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        lock_key = self._lock_key(wc.mint)
        if self._store.is_on_cooldown(lock_key, now_ts) or self._store.is_rejected(
            lock_key, now_ts
        ):
            return False

        ok_lp, _, def_eval = await self._ensure_launchpad_eligible(
            wc.mint,
            dex_id=wc.dex_id,
            symbol=wc.symbol,
            name=wc.name,
            created_at_ts=wc.created_at_ts,
            now_ts=now_ts,
        )
        if not ok_lp:
            self._disarm(wc)
            if def_eval:
                self._ring.pop(wc.mint.lower(), None)
                await self._store.remove_robinhood_watched_candidate(wc.mint.lower())
            return False

        age_m = wc.current_age_minutes(now_ts)
        wc.age_minutes = age_m
        if age_m < self._cfg.robinhood_min_token_age_minutes:
            return False
        if snap.liquidity < self._cfg.robinhood_min_liquidity_usd:
            return False

        # If already armed in 45s hold confirmation, evaluate hold follow-through!
        if wc.armed_at_ts > 0.0:
            return await self._evaluate_armed_hold(wc, snap, now_ts)

        # Initial entry FDV window ($4,000 .. $30,000)
        if not (
            self._cfg.robinhood_min_mcap_usd
            <= snap.mcap
            <= self._cfg.robinhood_max_mcap_usd
        ):
            return False

        # Try Revival lane first when eligible, then Coiled Breakout lane
        if self._cfg.revival_mode and not wc.coiled_candidate:
            if await self._try_arm_revival(wc, snap, now_ts):
                return self._cfg.sniper_confirm_hold_seconds <= 0.0 and await self._evaluate_armed_hold(
                    wc, snap, now_ts
                )
        if self._cfg.coiled_mode:
            if await self._try_arm_coiled(wc, snap, now_ts):
                return self._cfg.sniper_confirm_hold_seconds <= 0.0 and await self._evaluate_armed_hold(
                    wc, snap, now_ts
                )
        return False

    async def _try_arm_revival(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        net_buy_5m = snap.buy_vol_5m - snap.sell_vol_5m
        if snap.buy_vol_5m < self._cfg.sniper_min_buy_vol_organic_usd:
            return False
        if net_buy_5m < self._cfg.sniper_min_net_inflow_organic_usd:
            return False
        if not (
            self._cfg.sniper_min_price_change_5m_pct
            <= snap.price_change_5m
            <= self._cfg.sniper_max_price_change_5m_pct
        ):
            return False
        if snap.price_change_1h < self._cfg.sniper_min_price_change_1h_pct:
            return False

        # Verify on-chain silence gap & real EOA buyers once volume clears $900 prefilter
        req_silence = self._required_silence_minutes(wc.age_minutes)
        if not wc.silence_verified and wc.pool_address:
            sil = await self._rpc.verify_silence_gap(
                wc.pool_address,
                required_silence_minutes=req_silence,
                min_meaningful_swap_usd=self._cfg.min_meaningful_swap_usd,
                cluster_max_gap_seconds=self._cfg.cluster_max_gap_seconds,
                now_ts=now_ts,
            )
            if not sil.passed:
                return False
            wc.silence_verified = True
            wc.silence_minutes = max(wc.silence_minutes, sil.silence_minutes)
            if sil.wakeup_unique_buyers > 0:
                wc.tape_unique_buyers = max(
                    wc.tape_unique_buyers, sil.wakeup_unique_buyers
                )

        if wc.pool_address and (now_ts - wc.last_tape_check_ts) >= 15.0:
            wc.last_tape_check_ts = now_ts
            events = await self._rpc.fetch_pool_swap_events(
                wc.pool_address,
                lookback_minutes=20.0,
                resolve_eoa_senders=True,
                now_ts=now_ts,
            )
            net_b, _, _, _ = self._audit_eoa_swaps_5m(events, now_ts)
            if net_b > 0:
                wc.tape_unique_buyers = net_b

        buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        if buyers < self._cfg.sniper_min_buyers_organic:
            return False

        min_skew = self._cfg.sniper_min_buy_skew
        if (
            buyers >= self._cfg.sniper_stampede_min_net_buyers
            and net_buy_5m >= self._cfg.sniper_stampede_min_net_inflow_usd
        ):
            min_skew = self._cfg.sniper_stampede_min_buy_skew
        if snap.buy_skew_5m < min_skew:
            return False

        bd = compute_revival_score(
            silence_minutes=max(req_silence, wc.silence_minutes),
            organic_buyers_5m=buyers,
            buy_skew_5m=snap.buy_skew_5m,
            catalyst_echo=False,
            mcap_usd=snap.mcap,
            net_buy_5m_usd=net_buy_5m,
            price_change_5m=snap.price_change_5m,
        )
        if bd.total_score < self._cfg.sniper_min_alert_score:
            return False
        if bd.total_score > self._cfg.sniper_max_alert_score:
            await self._store.record_rejected(
                self._lock_key(wc.mint),
                "score_above_sniper_max",
                self._cfg.sniper_max_score_cooldown_sec,
                now_ts=now_ts,
            )
            await self._store.record_alert_call(
                wc,
                snap,
                replace(bd, label="HOOD REVIVAL"),
                effective_buyers_5m=buyers,
                now_ts=now_ts,
                score_version=self.SCORE_VERSION,
                dispatched=False,
                suppressed_reason="score_above_sniper_max",
                setup_type="hood_revival",
                chain="robinhood",
            )
            return False

        wc.armed_at_ts = now_ts
        wc.armed_mcap = snap.mcap
        wc.armed_peak_mcap = snap.mcap
        wc.armed_lane = "hood_revival"
        wc.hot_until_ts = max(wc.hot_until_ts, now_ts + self._cfg.watch_hot_window_seconds)
        logger.info(
            "ARMED SNIPER [HOOD REVIVAL] %s (%s) | mc=$%.0f | score=%.1f | holding %.0fs",
            wc.symbol,
            wc.mint,
            snap.mcap,
            bd.total_score,
            self._cfg.sniper_confirm_hold_seconds,
        )
        return True

    async def _try_arm_coiled(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        net_1h = snap.net_buy_1h
        net_5m = snap.buy_vol_5m - snap.sell_vol_5m
        if net_1h < self._cfg.coiled_min_net_inflow_1h_usd:
            return False
        if snap.buy_skew_1h < self._cfg.coiled_min_buy_skew_1h:
            return False
        pre_55m = compute_pre_pop_55m_change_pct(
            snap.price_change_1h, snap.price_change_5m
        )
        if not (
            self._cfg.coiled_min_pre_pop_55m_change_pct
            <= pre_55m
            <= self._cfg.coiled_max_pre_pop_55m_change_pct
        ):
            return False
        if not (
            self._cfg.coiled_min_price_change_5m_pct
            <= snap.price_change_5m
            <= self._cfg.coiled_max_price_change_5m_pct
        ):
            return False
        if snap.buy_vol_5m < self._cfg.coiled_min_buy_vol_5m_usd or net_5m < self._cfg.coiled_min_net_inflow_5m_usd:
            return False
        if not (
            self._cfg.coiled_min_buy_skew_5m
            <= snap.buy_skew_5m
            <= self._cfg.coiled_max_buy_skew_5m
        ):
            return False

        if wc.pool_address and (now_ts - wc.last_tape_check_ts) >= 20.0:
            wc.last_tape_check_ts = now_ts
            events = await self._rpc.fetch_pool_swap_events(
                wc.pool_address,
                lookback_minutes=65.0,
                resolve_eoa_senders=True,
                now_ts=now_ts,
            )
            net_b5, _, _, _ = self._audit_eoa_swaps_5m(events, now_ts)
            if net_b5 > 0:
                wc.tape_unique_buyers = net_b5
            buyers_1h_wallets = {
                e.owner for e in events if e.side == "buy" and e.volume_usd >= 5.0 and e.owner
            }
            if buyers_1h_wallets:
                wc.accum_tape_wallets = len(buyers_1h_wallets)

        buyers_5m = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        buyers_1h = max(buyers_5m, snap.num_organic_buyers_1h, wc.accum_tape_wallets)
        if buyers_5m < 8 or buyers_1h < self._cfg.coiled_min_buyers_1h:
            return False

        avg_5m_prior = max(1.0, max(0.0, snap.vol_1h - snap.vol_5m) / 11.0)
        vol_accel = snap.vol_5m / avg_5m_prior
        bd = compute_coiled_breakout_score(
            mcap_usd=snap.mcap,
            liquidity_usd=snap.liquidity,
            is_graduated_amm=True,
            net_buy_1h_usd=net_1h,
            net_buy_5m_usd=net_5m,
            buy_skew_1h=snap.buy_skew_1h,
            buy_skew_5m=snap.buy_skew_5m,
            effective_buyers_1h=buyers_1h,
            effective_buyers_5m=buyers_5m,
            price_change_1h=snap.price_change_1h,
            price_change_5m=snap.price_change_5m,
            vol_accel_ratio=vol_accel,
        )
        if bd.total_score < self._cfg.coiled_min_alert_score:
            return False
        if bd.total_score > self._cfg.coiled_max_alert_score:
            await self._store.record_rejected(
                self._lock_key(wc.mint),
                "score_above_sniper_max",
                self._cfg.sniper_max_score_cooldown_sec,
                now_ts=now_ts,
            )
            return False

        wc.armed_at_ts = now_ts
        wc.armed_mcap = snap.mcap
        wc.armed_peak_mcap = snap.mcap
        wc.armed_lane = "hood_coiled"
        wc.hot_until_ts = max(wc.hot_until_ts, now_ts + self._cfg.watch_hot_window_seconds)
        logger.info(
            "ARMED SNIPER [HOOD COILED] %s (%s) | mc=$%.0f | score=%.1f | holding %.0fs",
            wc.symbol,
            wc.mint,
            snap.mcap,
            bd.total_score,
            self._cfg.sniper_confirm_hold_seconds,
        )
        return True

    async def _evaluate_armed_hold(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        wc.armed_peak_mcap = max(wc.armed_peak_mcap, snap.mcap)
        if snap.mcap > self._cfg.robinhood_armed_max_mcap_usd:
            self._disarm(wc)
            return False
        if (
            snap.mcap < wc.armed_mcap * self._cfg.sniper_confirm_hold_min_ratio
            or snap.mcap < wc.armed_peak_mcap * self._cfg.sniper_confirm_hold_min_peak_ratio
        ):
            self._disarm(wc)
            return False
        if snap.buy_skew_5m < 0.70:
            self._disarm(wc)
            return False

        if (now_ts - wc.armed_at_ts) < self._cfg.sniper_confirm_hold_seconds:
            return False

        lane = wc.armed_lane or "hood_revival"
        # Pre-fire EOA Swap-tape audit (flippers + 15m wick check)
        buyers_5m = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        if wc.pool_address:
            events = await self._rpc.fetch_pool_swap_events(
                wc.pool_address,
                lookback_minutes=20.0,
                resolve_eoa_senders=True,
                now_ts=now_ts,
            )
            if events:
                net_b, _, flip_ratio, off_high = self._audit_eoa_swaps_5m(events, now_ts)
                if net_b < (5 if lane == "hood_revival" else 8):
                    self._disarm(wc)
                    return False
                buyers_5m = net_b
                wc.tape_unique_buyers = net_b
                if off_high > self._cfg.sniper_max_off_15m_high_pct:
                    self._disarm(wc)
                    return False
                is_stampede_exempt = (
                    net_b >= self._cfg.sniper_stampede_min_net_buyers
                    and snap.mcap >= wc.armed_mcap * self._cfg.sniper_stampede_min_hold_expansion
                )
                if (
                    not is_stampede_exempt
                    and flip_ratio > self._cfg.sniper_max_flipper_buyer_ratio
                ):
                    self._disarm(wc)
                    return False

        # Recompute post-hold score inside sweet spot [64.0, 80.9]
        net_5m = snap.buy_vol_5m - snap.sell_vol_5m
        if lane == "hood_coiled":
            buyers_1h = max(buyers_5m, snap.num_organic_buyers_1h, wc.accum_tape_wallets)
            avg_5m_prior = max(1.0, max(0.0, snap.vol_1h - snap.vol_5m) / 11.0)
            bd = compute_coiled_breakout_score(
                mcap_usd=snap.mcap,
                liquidity_usd=snap.liquidity,
                is_graduated_amm=True,
                net_buy_1h_usd=snap.net_buy_1h,
                net_buy_5m_usd=net_5m,
                buy_skew_1h=snap.buy_skew_1h,
                buy_skew_5m=snap.buy_skew_5m,
                effective_buyers_1h=buyers_1h,
                effective_buyers_5m=buyers_5m,
                price_change_1h=snap.price_change_1h,
                price_change_5m=snap.price_change_5m,
                vol_accel_ratio=snap.vol_5m / avg_5m_prior,
            )
            bd = replace(bd, label="HOOD COILED")
        else:
            req_sil = self._required_silence_minutes(wc.age_minutes)
            bd = compute_revival_score(
                silence_minutes=max(req_sil, wc.silence_minutes),
                organic_buyers_5m=buyers_5m,
                buy_skew_5m=snap.buy_skew_5m,
                catalyst_echo=False,
                mcap_usd=snap.mcap,
                net_buy_5m_usd=net_5m,
                price_change_5m=snap.price_change_5m,
            )
            bd = replace(bd, label="HOOD REVIVAL")

        if not (self._cfg.sniper_min_alert_score <= bd.total_score <= self._cfg.sniper_max_alert_score):
            self._disarm(wc)
            if bd.total_score > self._cfg.sniper_max_alert_score:
                await self._store.record_rejected(
                    self._lock_key(wc.mint),
                    "score_above_sniper_max",
                    self._cfg.sniper_max_score_cooldown_sec,
                    now_ts=now_ts,
                )
            return False

        # Pre-fire EVM Honeypot & <= 5.0% Tax Gate (`eth_simulateV1` + KyberSwap)
        audit: RobinhoodAuditResult = await self._safety.audit_token(
            wc.mint, liquidity_usd=snap.liquidity, now_ts=now_ts
        )
        if not audit.passed:
            self._disarm(wc)
            await self._store.record_rejected(
                self._lock_key(wc.mint), audit.reason, 3600.0, now_ts=now_ts
            )
            await self._store.record_alert_call(
                wc,
                snap,
                bd,
                effective_buyers_5m=buyers_5m,
                now_ts=now_ts,
                score_version=self.SCORE_VERSION,
                dispatched=False,
                suppressed_reason=audit.reason,
                setup_type=lane,
                chain="robinhood",
            )
            logger.info(
                "BLOCKED [HOOD] %s (%s) | reason=%s | rt_tax=%dbps",
                wc.symbol,
                wc.mint,
                audit.reason,
                audit.roundtrip_tax_bps,
            )
            return False

        # Claim synchronous deduplication lock BEFORE async Telegram dispatch
        lock_key = self._lock_key(wc.mint)
        if not self._store.claim_alert_slot_sync(
            lock_key, self._cfg.alert_cooldown_seconds, now_ts
        ):
            self._disarm(wc)
            return False

        self._disarm(wc)
        evm_audit_html = audit.format_audit_html(wc.dex_id)
        delivered = await self._on_alert(wc, snap, bd, evm_audit_html)
        if not delivered:
            self._store.release_alert_slot_sync(lock_key)
            return False

        await self._store.persist_alert(
            lock_key,
            wc.symbol,
            snap.mcap,
            bd.total_score,
            self._cfg.alert_cooldown_seconds,
            now_ts=now_ts,
        )
        await self._store.record_alert_call(
            wc,
            snap,
            bd,
            effective_buyers_5m=buyers_5m,
            now_ts=now_ts,
            score_version=self.SCORE_VERSION,
            dispatched=True,
            suppressed_reason="",
            setup_type=lane,
            chain="robinhood",
        )
        # Evict dispatched candidate (on 24h cooldown > 8h watch TTL)
        self._ring.pop(wc.mint, None)
        await self._store.remove_robinhood_watched_candidate(wc.mint)
        return True
