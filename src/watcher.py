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


def analyze_silence_gap(
    swaps: list[SwapEvent],
    token_created_at_ts: float | None,
    age_minutes: float,
    cfg: ScannerConfig,
    now_ts: float | None = None,
    page_saturated: bool = False,
    prior_window_quiet_from_jupiter: bool = False,
) -> SilenceAuditResult:
    """
    Computes exact flatline duration immediately preceding the current wakeup cluster,
    stripping micro-dust swaps (< $5.00) so bump bots neither fake wakeups nor break flatlines.
    """
    now = now_ts if now_ts is not None else time.time()
    required_min = (
        cfg.same_day_min_silence_minutes
        if age_minutes < 1440.0
        else cfg.older_min_silence_minutes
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
        silence_min = max(required_min, 60.0 if age_minutes < 1440.0 else 180.0)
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
    Manages Silence-Gap verification and the 3-second batched WATCHING ring (up to 80 mints).
    Implements Multi-OG Disambiguation: dormant keyword matches wait silently until human
    buyers actually bid one, then triggers atomic deduplicated alerts <= $20,000 MC.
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

    @property
    def active_count(self) -> int:
        return len(self._ring)

    async def verify_silence_for_snapshot(
        self, snap: TokenSnapshot, age_minutes: float, now_ts: float
    ) -> SilenceAuditResult:
        prior_quiet = (
            max(0.0, snap.vol_1h - snap.vol_5m) <= 50.0
            if age_minutes < 1440.0
            else max(0.0, snap.vol_24h - snap.vol_1h) <= 100.0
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
                inferred = 55.0 if age_minutes < 1440.0 else min(age_minutes, 1380.0)
                req = (
                    self._cfg.same_day_min_silence_minutes
                    if age_minutes < 1440.0
                    else self._cfg.older_min_silence_minutes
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

        # Already watching: refresh catalyst metadata if newly matched
        if snap.mint in self._ring:
            wc = self._ring[snap.mint]
            if matched and not wc.catalyst_echo:
                wc.catalyst_echo = True
                wc.matched_keyword = kw
                wc.catalyst_mint_count = count
                wc.expires_at = max(wc.expires_at, now + self._cfg.watch_catalyst_ttl_seconds)
            return True

        # Zero-CU optimization for unbid proactive OGs: if Jupiter already shows $0 volume
        # for the entire 1h (<24h age) or 24h (>=24h age), flatline is guaranteed without spending CUs!
        if is_proactive_dormant and snap.vol_5m == 0.0:
            if age_minutes < 1440.0 and snap.vol_1h == 0.0:
                silence_min = min(age_minutes, 60.0)
                tape_buyers = 0
            elif age_minutes >= 1440.0 and snap.vol_24h == 0.0:
                silence_min = min(age_minutes, 1440.0)
                tape_buyers = 0
            else:
                audit = await self.verify_silence_for_snapshot(snap, age_minutes, now)
                if not audit.passed:
                    await self._store.record_rejected(snap.mint, audit.reason, ttl_seconds=900.0, now_ts=now)
                    return False
                silence_min = audit.silence_minutes
                tape_buyers = audit.wakeup_unique_buyers
        else:
            audit = await self.verify_silence_for_snapshot(snap, age_minutes, now)
            if not audit.passed:
                await self._store.record_rejected(snap.mint, audit.reason, ttl_seconds=1200.0, now_ts=now)
                return False
            silence_min = audit.silence_minutes
            tape_buyers = audit.wakeup_unique_buyers

        # Enforce ring capacity by evicting oldest non-catalyst candidate first
        if len(self._ring) >= self._cfg.watch_max_candidates:
            victim = min(
                self._ring.values(),
                key=lambda c: (1 if c.catalyst_echo else 0, c.expires_at),
            )
            self._ring.pop(victim.mint, None)

        ttl = (
            self._cfg.watch_catalyst_ttl_seconds
            if matched
            else self._cfg.watch_ttl_seconds
        )
        baseline_mcap = snap.mcap
        # If caught mid-wakeup via screener, estimate pre-spike mcap from 5m price change
        if not is_proactive_dormant and snap.price_change_5m > 5.0:
            baseline_mcap = snap.mcap / (1.0 + snap.price_change_5m / 100.0)

        wc = WatchedCandidate(
            mint=snap.mint,
            symbol=snap.symbol,
            name=snap.name,
            age_minutes=age_minutes,
            enrolled_at=now,
            expires_at=now + ttl,
            entry_mcap=max(1.0, baseline_mcap),
            silence_minutes=silence_min,
            tape_unique_buyers=tape_buyers,
            catalyst_echo=matched,
            matched_keyword=kw,
            catalyst_mint_count=count,
            source_tag=source_tag,
            peak_organic_buyers=snap.num_organic_buyers_5m,
            last_snapshot=snap,
        )
        self._ring[snap.mint] = wc
        logger.info(
            "WATCHING %s (%s) | mc=$%.0f | age=%.0fm | flatline=%.0fm | catalyst=%s",
            wc.symbol,
            wc.mint[:8],
            snap.mcap,
            age_minutes,
            silence_min,
            kw or "none",
        )

        # Evaluate immediately in case snapshot already satisfies full ignition
        await self._evaluate_ignition(wc, snap, now)
        return True

    async def poll_once(self, now_ts: float | None = None) -> int:
        """
        Polls all watched candidates in ONE batched Jupiter call (1 credit per <=100 mints).
        Returns number of alerts fired.
        """
        now = now_ts if now_ts is not None else time.time()
        expired = [
            m
            for m, wc in self._ring.items()
            if wc.expires_at <= now or self._store.is_on_cooldown(m, now)
        ]
        for m in expired:
            self._ring.pop(m, None)

        if not self._ring:
            return 0

        mints = list(self._ring.keys())
        snapshots = await self._jupiter.get_by_mints(mints)

        alerts_fired = 0
        for mint, wc in list(self._ring.items()):
            snap = snapshots.get(mint)
            if snap is None:
                continue

            # Evict immediately if blown well past $20k ceiling without firing
            if snap.mcap > self._cfg.ingest_max_market_cap_usd * 1.25:
                self._ring.pop(mint, None)
                continue

            # Refresh catalyst match in case slop bots reacted 10s AFTER wakeup started!
            if not wc.catalyst_echo:
                matched, kw, count = self._catalyst.match_candidate(snap.symbol, snap.name, now)
                if matched:
                    wc.catalyst_echo = True
                    wc.matched_keyword = kw
                    wc.catalyst_mint_count = count

            wc.last_snapshot = snap
            wc.peak_organic_buyers = max(wc.peak_organic_buyers, snap.num_organic_buyers_5m)
            if await self._evaluate_ignition(wc, snap, now):
                alerts_fired += 1

        return alerts_fired

    async def _evaluate_ignition(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        if snap.mcap > self._cfg.alert_max_market_cap_usd or snap.mcap < self._cfg.min_market_cap_usd:
            return False

        effective_buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        req_buyers = (
            self._cfg.min_organic_buyers_with_catalyst
            if wc.catalyst_echo
            else self._cfg.min_organic_buyers
        )
        if effective_buyers < req_buyers:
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
        if expansion < self._cfg.min_watch_mcap_expansion:
            return False

        # If this was a zero-CU proactive OG, run 1 final Birdeye swap check if enabled
        # to enrich exact multi-month silence duration & confirm distinct buyer wallets
        if wc.tape_unique_buyers == 0 and self._birdeye.enabled:
            audit = await self.verify_silence_for_snapshot(snap, wc.age_minutes, now_ts)
            if not audit.passed:
                self._ring.pop(wc.mint, None)
                await self._store.record_rejected(wc.mint, audit.reason, 1200.0, now_ts)
                return False
            wc.silence_minutes = max(wc.silence_minutes, audit.silence_minutes)
            wc.tape_unique_buyers = audit.wakeup_unique_buyers
            effective_buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)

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
            self._ring.pop(wc.mint, None)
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
        self._ring.pop(wc.mint, None)
        return True
