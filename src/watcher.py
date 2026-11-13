from __future__ import annotations

import logging
import time
from typing import Awaitable, Callable

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import SilenceAuditResult, SwapEvent, TokenSnapshot, WatchedCandidate
from src.scoring.revival_score import RevivalScoreBreakdown, compute_revival_score
from src.state import StateStore

logger = logging.getLogger(__name__)


def _required_silence_minutes(
    age_minutes: float,
    cfg: ScannerConfig,
    catalyst_echo: bool = False,
    is_multi_wave_older: bool = False,
) -> float:
    if catalyst_echo:
        return cfg.catalyst_min_silence_minutes
    if age_minutes < 1440.0:
        return cfg.same_day_min_silence_minutes
    if is_multi_wave_older:
        return cfg.multi_wave_min_silence_minutes
    return cfg.older_min_silence_minutes


def analyze_silence_gap(
    swaps: list[SwapEvent],
    token_created_at_ts: float | None,
    age_minutes: float,
    cfg: ScannerConfig,
    now_ts: float | None = None,
    page_saturated: bool = False,
    prior_window_quiet_from_jupiter: bool = False,
    catalyst_echo: bool = False,
    is_multi_wave_older: bool = False,
) -> SilenceAuditResult:
    """
    Computes exact flatline duration immediately preceding the current wakeup cluster,
    stripping micro-dust swaps (< $5.00) so bump bots neither fake wakeups nor break flatlines.
    """
    now = now_ts if now_ts is not None else time.time()
    required_min = _required_silence_minutes(
        age_minutes=age_minutes,
        cfg=cfg,
        catalyst_echo=catalyst_echo,
        is_multi_wave_older=is_multi_wave_older,
    )

    meaningful = [
        s for s in swaps if s.volume_usd >= cfg.min_meaningful_swap_usd and s.timestamp > 0
    ]
    meaningful.sort(key=lambda s: s.timestamp, reverse=True)

    # Zero meaningful swaps in history: token has been silent since creation
    if not meaningful:
        silent_min = age_minutes
        if silent_min >= required_min:
            return SilenceAuditResult(
                passed=True,
                reason="silent_since_creation",
                silence_minutes=silent_min,
                wakeup_cluster_start_ts=now,
                wakeup_unique_buyers=0,
                wakeup_buy_usd=0.0,
            )
        return SilenceAuditResult(
            passed=False,
            reason="insufficient_silence_since_creation",
            silence_minutes=silent_min,
        )

    latest_ts = meaningful[0].timestamp
    # If even the newest swap is older than required_min, token is currently flatlined
    gap_from_now_min = max(0.0, (now - latest_ts) / 60.0)
    if gap_from_now_min >= required_min:
        return SilenceAuditResult(
            passed=True,
            reason="currently_flatlined",
            silence_minutes=gap_from_now_min,
            wakeup_cluster_start_ts=now,
            wakeup_unique_buyers=0,
            wakeup_buy_usd=0.0,
        )

    # Walk backward across the active wakeup cluster (trades < cluster_max_gap_seconds apart)
    cluster: list[SwapEvent] = [meaningful[0]]
    prior_swap: SwapEvent | None = None

    for idx in range(1, len(meaningful)):
        prev_in_cluster = cluster[-1]
        cand = meaningful[idx]
        delta_sec = prev_in_cluster.timestamp - cand.timestamp
        if delta_sec <= cfg.cluster_max_gap_seconds:
            cluster.append(cand)
        else:
            prior_swap = cand
            break

    cluster_start_ts = cluster[-1].timestamp
    buyers = {
        s.owner for s in cluster if s.side == "buy" and s.owner
    }
    buy_usd = sum(s.volume_usd for s in cluster if s.side == "buy")

    if prior_swap is not None:
        silence_min = max(0.0, (cluster_start_ts - prior_swap.timestamp) / 60.0)
    elif not page_saturated and token_created_at_ts is not None:
        # Entire lifetime swap history fit in 1 page and all swaps are in the wakeup cluster!
        silence_min = max(0.0, (cluster_start_ts - token_created_at_ts) / 60.0)
    elif page_saturated and prior_window_quiet_from_jupiter:
        # Rapid 30+ swap wakeup burst overflowed 1 page, but Jupiter confirmed 0 prior hour/day vol
        silence_min = max(required_min, 55.0 if age_minutes < 1440.0 else 60.0)
    else:
        silence_min = 0.0

    if silence_min < required_min:
        return SilenceAuditResult(
            passed=False,
            reason=f"silence_gap_too_short ({silence_min:.1f}m < {required_min:.0f}m)",
            silence_minutes=silence_min,
            wakeup_cluster_start_ts=cluster_start_ts,
            wakeup_unique_buyers=len(buyers),
            wakeup_buy_usd=buy_usd,
        )

    return SilenceAuditResult(
        passed=True,
        reason="verified_flatline_revival",
        silence_minutes=silence_min,
        wakeup_cluster_start_ts=cluster_start_ts,
        wakeup_unique_buyers=len(buyers),
        wakeup_buy_usd=buy_usd,
    )


class RevivalWatcher:
    """
    Manages Silence-Gap verification and the Two-Tier 48-Hour Persistent Watchlist:
      - Hot Tier (first 15m or upon >=$25 5m volume / catalyst wakeup, up to 100 mints): polled every 3s
      - Warm Tier (15m..48h, up to 800 total mints): polled every 30s at 0 Birdeye CUs
    Implements Multi-OG Disambiguation & SQLite persistence across restarts/releases.
    """

    def __init__(
        self,
        config: ScannerConfig,
        store: StateStore,
        jupiter: JupiterClient,
        birdeye: BirdeyeClient,
        rpc_fallback: SolanaRpcFallback,
        catalyst_detector: CatalystDetector,
        on_alert: Callable[[WatchedCandidate, TokenSnapshot, RevivalScoreBreakdown], Awaitable[bool]],
    ) -> None:
        self._cfg = config
        self._store = store
        self._jupiter = jupiter
        self._birdeye = birdeye
        self._rpc = rpc_fallback
        self._catalyst = catalyst_detector
        self._on_alert = on_alert
        self._ring: dict[str, WatchedCandidate] = {}
        self._last_warm_poll_ts: float = 0.0

    @property
    def active_count(self) -> int:
        return len(self._ring)

    def hot_count(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        return min(
            self._cfg.watch_hot_max_candidates,
            sum(
                1
                for wc in self._ring.values()
                if wc.is_hot(now) and not self._store.is_on_cooldown(wc.mint, now)
            ),
        )

    def warm_count(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        return max(0, len(self._ring) - self.hot_count(now))

    async def hydrate_from_store(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        restored = await self._store.load_watched_candidates(now)
        restored.sort(key=lambda c: (1 if c.catalyst_echo else 0, c.enrolled_at), reverse=True)
        for wc in restored[: self._cfg.watch_max_candidates]:
            self._ring[wc.mint] = wc
        logger.info(
            "Hydrated %d persistent watched candidate(s) from SQLite (hot=%d warm=%d)",
            len(self._ring),
            self.hot_count(now),
            self.warm_count(now),
        )
        return len(self._ring)

    async def flush_to_store(self) -> None:
        if self._ring:
            await self._store.flush_watched_candidates(self._ring.values())

    async def verify_silence_for_snapshot(
        self,
        snap: TokenSnapshot,
        age_minutes: float,
        now_ts: float,
        catalyst_echo: bool = False,
    ) -> SilenceAuditResult:
        prior_55m = max(0.0, snap.vol_1h - snap.vol_5m)
        prior_23h = max(0.0, snap.vol_24h - snap.vol_1h)
        is_multi_wave_older = (
            age_minutes >= 1440.0 and prior_23h > self._cfg.older_prior_day_max_vol_usd
        )
        prior_quiet = (
            prior_55m <= 50.0
            if (age_minutes < 1440.0 or is_multi_wave_older or catalyst_echo)
            else prior_23h <= 100.0
        )

        swaps, ok = await self._birdeye.get_recent_swaps(snap.mint, limit=30)
        used_rpc = False
        if not ok:
            swaps, ok = await self._rpc.get_recent_activity_swaps(
                snap.mint,
                graduated_pool=snap.graduated_pool,
                first_pool_id=snap.first_pool_id,
                limit=30,
            )
            used_rpc = ok

        if not ok:
            # Neither Birdeye nor RPC available: fall back to strict Jupiter zero-prior-volume proof
            if prior_quiet:
                inferred = (
                    55.0
                    if (age_minutes < 1440.0 or is_multi_wave_older)
                    else min(age_minutes, 1380.0)
                )
                req = _required_silence_minutes(
                    age_minutes, self._cfg, catalyst_echo, is_multi_wave_older
                )
                if inferred >= req:
                    return SilenceAuditResult(
                        passed=True,
                        reason="inferred_jupiter_zero_prior_vol",
                        silence_minutes=inferred,
                        wakeup_cluster_start_ts=now_ts,
                    )
            return SilenceAuditResult(False, "tape_unavailable")

        res = analyze_silence_gap(
            swaps=swaps,
            token_created_at_ts=snap.created_at_ts,
            age_minutes=age_minutes,
            cfg=self._cfg,
            now_ts=now_ts,
            page_saturated=(len(swaps) >= 30),
            prior_window_quiet_from_jupiter=prior_quiet,
            catalyst_echo=catalyst_echo,
            is_multi_wave_older=is_multi_wave_older,
        )
        res.used_rpc_fallback = used_rpc
        return res

    async def enroll_candidate(
        self,
        snap: TokenSnapshot,
        age_minutes: float,
        source_tag: str = "screener",
        is_proactive_dormant: bool = False,
        forced_keyword: str | None = None,
        forced_burst_count: int = 0,
        og_rank: int | None = None,
        now_ts: float | None = None,
    ) -> bool:
        now = now_ts if now_ts is not None else time.time()
        if self._store.should_skip_fast(snap.mint, now):
            return False

        matched, kw, count = self._catalyst.match_candidate(snap.symbol, snap.name, now)
        if forced_keyword:
            matched = True
            kw = forced_keyword
            count = max(count, forced_burst_count)

        ttl = (
            self._cfg.watch_catalyst_ttl_seconds
            if matched
            else self._cfg.watch_ttl_seconds
        )

        # Already watching (e.g. sitting in Warm Tier): refresh metadata, promote to Hot Tier, & check ignition
        if snap.mint in self._ring:
            wc = self._ring[snap.mint]
            changed = False
            if matched:
                if not wc.catalyst_echo or wc.matched_keyword != kw:
                    changed = True
                wc.catalyst_echo = True
                wc.matched_keyword = kw
                wc.catalyst_mint_count = max(wc.catalyst_mint_count, count)
            if og_rank is not None and (wc.og_rank is None or og_rank < wc.og_rank):
                wc.og_rank = og_rank
                changed = True
            if matched or snap.vol_5m >= 25.0:
                wc.hot_until_ts = max(wc.hot_until_ts, now + self._cfg.watch_hot_window_seconds)
                changed = True
            wc.expires_at = max(wc.expires_at, now + ttl)
            wc.last_snapshot = snap
            wc.peak_organic_buyers = max(wc.peak_organic_buyers, snap.num_organic_buyers_5m)
            if changed:
                await self._store.upsert_watched_candidate(wc)
            await self._evaluate_ignition(wc, snap, now)
            return True

        # Lazy 0-CU enrollment for proactive dormant OGs: Jupiter already proved the prior 55m was quiet,
        # so defer Birdeye swap-tape verification until real human buyers actually bid the token!
        last_tape_ts = 0.0
        if is_proactive_dormant:
            if snap.vol_24h == 0.0:
                silence_min = min(age_minutes, 1440.0)
            elif snap.vol_6h == 0.0:
                silence_min = min(age_minutes, 360.0)
            elif snap.vol_1h == 0.0:
                silence_min = min(age_minutes, 60.0)
            else:
                silence_min = min(age_minutes, 30.0)
            tape_buyers = 0
        else:
            audit = await self.verify_silence_for_snapshot(
                snap, age_minutes, now, catalyst_echo=matched
            )
            if not audit.passed:
                await self._store.record_rejected(snap.mint, audit.reason, ttl_seconds=1200.0, now_ts=now)
                return False
            silence_min = audit.silence_minutes
            tape_buyers = audit.wakeup_unique_buyers
            last_tape_ts = now

        # Enforce total 48h ring capacity by evicting oldest Warm non-catalyst candidate first
        if len(self._ring) >= self._cfg.watch_max_candidates:
            victim = min(
                self._ring.values(),
                key=lambda c: (1 if c.is_hot(now) else 0, 1 if c.catalyst_echo else 0, c.expires_at),
            )
            self._ring.pop(victim.mint, None)
            await self._store.remove_watched_candidate(victim.mint)

        baseline_mcap = snap.mcap
        if not is_proactive_dormant and snap.price_change_5m > 5.0:
            baseline_mcap = snap.mcap / (1.0 + snap.price_change_5m / 100.0)

        wc = WatchedCandidate(
            mint=snap.mint,
            symbol=snap.symbol,
            name=snap.name,
            created_at_ts=snap.created_at_ts,
            age_minutes=age_minutes,
            enrolled_at=now,
            expires_at=now + ttl,
            hot_until_ts=now + self._cfg.watch_hot_window_seconds,
            entry_mcap=max(1.0, baseline_mcap),
            silence_minutes=silence_min,
            tape_unique_buyers=tape_buyers,
            catalyst_echo=matched,
            matched_keyword=kw,
            catalyst_mint_count=count,
            source_tag=source_tag,
            og_rank=og_rank,
            peak_organic_buyers=snap.num_organic_buyers_5m,
            last_tape_check_ts=last_tape_ts,
            last_snapshot=snap,
        )
        self._ring[snap.mint] = wc
        await self._store.upsert_watched_candidate(wc)

        rank_str = f" | og=#{og_rank}" if og_rank is not None else ""
        logger.info(
            "WATCHING %s (%s) | mc=$%.0f | age=%.0fm | flatline=%.0fm | catalyst=%s%s",
            wc.symbol,
            wc.mint[:8],
            snap.mcap,
            age_minutes,
            silence_min,
            kw or "none",
            rank_str,
        )

        # Evaluate immediately in case snapshot already satisfies full ignition
        await self._evaluate_ignition(wc, snap, now)
        return True

    async def poll_once(self, now_ts: float | None = None) -> int:
        """
        Polls Hot Tier candidates every 3s and Warm Tier candidates every 30s
        using batched 100-mint Jupiter lookups (0 Birdeye CUs).
        Candidates remain in the DB-backed watchlist until their full 48h TTL expires.
        """
        now = now_ts if now_ts is not None else time.time()
        expired = [m for m, wc in self._ring.items() if wc.expires_at <= now]
        for m in expired:
            self._ring.pop(m, None)
            await self._store.remove_watched_candidate(m)

        if not self._ring:
            return 0

        all_hot = [
            wc
            for wc in self._ring.values()
            if wc.is_hot(now) and not self._store.is_on_cooldown(wc.mint, now)
        ]
        if len(all_hot) > self._cfg.watch_hot_max_candidates:
            all_hot.sort(
                key=lambda c: (1 if c.catalyst_echo else 0, c.hot_until_ts),
                reverse=True,
            )
            hot_set = {c.mint for c in all_hot[: self._cfg.watch_hot_max_candidates]}
        else:
            hot_set = {c.mint for c in all_hot}

        warm_mints = [m for m in self._ring if m not in hot_set]
        due_warm = bool(warm_mints) and (
            (now - self._last_warm_poll_ts) >= self._cfg.watch_warm_poll_interval_sec
        )
        if due_warm:
            self._last_warm_poll_ts = now

        mints_to_poll = list(hot_set) + (warm_mints if due_warm else [])
        if not mints_to_poll:
            return 0

        snapshots = await self._jupiter.get_by_mints(mints_to_poll)

        alerts_fired = 0
        for mint in mints_to_poll:
            wc = self._ring.get(mint)
            if wc is None:
                continue
            snap = snapshots.get(mint)
            if snap is None:
                continue

            on_cooldown = self._store.is_on_cooldown(mint, now)
            promoted = False
            # Refresh catalyst match in case slop bots reacted AFTER wakeup started or hours later!
            if not wc.catalyst_echo:
                matched, kw, count = self._catalyst.match_candidate(snap.symbol, snap.name, now)
                if matched:
                    wc.catalyst_echo = True
                    wc.matched_keyword = kw
                    wc.catalyst_mint_count = count
                    if not on_cooldown:
                        wc.hot_until_ts = max(wc.hot_until_ts, now + self._cfg.watch_hot_window_seconds)
                    promoted = True

            # Auto-promote Warm candidate back into 3s Hot Tier on any sub-$22k wakeup trade!
            if (
                mint not in hot_set
                and not on_cooldown
                and snap.vol_5m >= 25.0
                and snap.mcap <= self._cfg.ingest_max_market_cap_usd
            ):
                wc.hot_until_ts = now + self._cfg.watch_hot_window_seconds
                promoted = True
                logger.info(
                    "PROMOTED TO HOT %s (%s) | mc=$%.0f | vol5m=$%.0f",
                    wc.symbol,
                    wc.mint[:8],
                    snap.mcap,
                    snap.vol_5m,
                )

            # Reset stale tape buyers when idle, and prevent 48h SOL/USD drift from distorting entry_mcap
            if snap.vol_5m == 0.0:
                wc.tape_unique_buyers = 0
                if (
                    snap.vol_1h == 0.0
                    and self._cfg.min_market_cap_usd <= snap.mcap <= self._cfg.ingest_max_market_cap_usd
                ):
                    wc.entry_mcap = snap.mcap

            wc.last_snapshot = snap
            wc.peak_organic_buyers = max(wc.peak_organic_buyers, snap.num_organic_buyers_5m)
            if promoted:
                await self._store.upsert_watched_candidate(wc)

            if not on_cooldown and await self._evaluate_ignition(wc, snap, now):
                alerts_fired += 1

        return alerts_fired

    async def _evaluate_ignition(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        if self._store.is_on_cooldown(wc.mint, now_ts):
            return False

        if snap.mcap > self._cfg.alert_max_market_cap_usd or snap.mcap < self._cfg.min_market_cap_usd:
            return False

        req_buy_vol = (
            self._cfg.min_buy_volume_with_catalyst_usd
            if wc.catalyst_echo
            else self._cfg.min_buy_volume_5m_usd
        )
        if snap.buy_vol_5m < req_buy_vol:
            return False

        if snap.buy_skew_5m < self._cfg.min_buy_skew:
            return False

        expansion = snap.mcap / max(1.0, wc.entry_mcap)
        if expansion < self._cfg.min_watch_mcap_expansion and snap.price_change_5m < 5.0:
            return False

        req_buyers = (
            self._cfg.min_organic_buyers_with_catalyst
            if wc.catalyst_echo
            else self._cfg.min_organic_buyers
        )

        # Run wallet-level swap-tape verification when:
        #   (a) Candidate was enrolled lazily at 0 CUs (`last_tape_check_ts == 0`), OR
        #   (b) Jupiter's `numOrganicBuyers` lags on an ungraduated curve while `num_traders_5m`
        #       or `num_buys_5m` shows multi-wallet buy activity!
        was_unverified = wc.last_tape_check_ts == 0.0
        needs_tape_audit = (
            was_unverified
            or (
                max(snap.num_organic_buyers_5m, wc.tape_unique_buyers) < req_buyers
                and (snap.num_traders_5m >= req_buyers or snap.num_buys_5m >= req_buyers)
            )
        )
        if (
            needs_tape_audit
            and (self._birdeye.enabled or self._rpc.enabled)
            and (now_ts - wc.last_tape_check_ts >= 60.0)
        ):
            age_now = wc.current_age_minutes(now_ts)
            audit = await self.verify_silence_for_snapshot(
                snap, age_now, now_ts, catalyst_echo=wc.catalyst_echo
            )
            wc.last_tape_check_ts = now_ts
            if not audit.passed:
                # Keep candidate in the 48h watchlist (throttled for 60s) rather than deleting it!
                return False
            wc.silence_minutes = (
                audit.silence_minutes
                if was_unverified
                else max(wc.silence_minutes, audit.silence_minutes)
            )
            wc.tape_unique_buyers = max(wc.tape_unique_buyers, audit.wakeup_unique_buyers)

        effective_buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        if effective_buyers < req_buyers and not self._birdeye.enabled and not self._rpc.enabled:
            if snap.num_traders_5m >= req_buyers and snap.num_net_buyers_5m >= req_buyers:
                effective_buyers = snap.num_traders_5m

        if effective_buyers < req_buyers:
            return False

        wc.age_minutes = wc.current_age_minutes(now_ts)
        breakdown = compute_revival_score(
            silence_minutes=wc.silence_minutes,
            organic_buyers_5m=effective_buyers,
            buy_skew_5m=snap.buy_skew_5m,
            catalyst_echo=wc.catalyst_echo,
        )
        if breakdown.total_score < self._cfg.min_alert_score:
            return False

        # CRITICAL: Synchronous atomic lock BEFORE awaiting network I/O
        if not self._store.claim_alert_slot_sync(
            wc.mint, self._cfg.alert_cooldown_seconds, now_ts
        ):
            return False

        dispatched = await self._on_alert(wc, snap, breakdown)
        if not dispatched:
            self._store.release_alert_slot_sync(wc.mint)
            return False

        await self._store.persist_alert(
            mint=wc.mint,
            symbol=wc.symbol,
            mcap_usd=snap.mcap,
            score=breakdown.total_score,
            cooldown_seconds=self._cfg.alert_cooldown_seconds,
            now_ts=now_ts,
        )
        # Keep in the 48h watchlist (demoted to Warm Tier while on cooldown) for any future multi-wave play
        wc.hot_until_ts = 0.0
        wc.entry_mcap = snap.mcap
        wc.tape_unique_buyers = 0
        wc.last_tape_check_ts = 0.0
        await self._store.upsert_watched_candidate(wc)
        return True
