from __future__ import annotations

import logging
import math
import statistics
import time
from typing import TYPE_CHECKING, Any, Awaitable, Callable
import httpx

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.pump_v3 import PumpCoinV3, PumpV3Client
from src.clients.rpc_fallback import SolanaRpcFallback
from src.clients.wallet_tracker import TrackedWalletChecker
from src.config import ScannerConfig
from src.models import (
    CoiledTapeResult,
    LiveTradeEvent,
    SilenceAuditResult,
    SwapEvent,
    TokenSnapshot,
    WatchedCandidate,
)

if TYPE_CHECKING:
    from src.clients.dexscreener_catalysts import DexScreenerCatalystPoller
    from src.clients.pumpportal import PumpPortalStream
    from src.clients.wallet_intelligence import WalletIntelligenceEngine
    from src.regime import MarketRegimeGovernor
from src.prefilter import evaluate_coiled_prefilter, required_coiled_graduated_liquidity
from src.rate_limit import AsyncRateGate
from src.scoring.coiled_score import (
    compute_coiled_breakout_score,
    compute_pre_pop_55m_change_pct,
)
from src.scoring.revival_score import RevivalScoreBreakdown, compute_revival_score
from src.scoring.stealth_score import compute_stealth_accumulation_score
from src.scoring.verified_score import compute_pump_verified_score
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


def _net_accumulating_buyers(swaps: list[SwapEvent], min_usd: float) -> set[str]:
    """
    Counts unique wallets with net positive USD accumulation >= min_usd,
    excluding ping-pong wash wallets and 1:1 round-trip scalpers that bought and dumped.
    """
    net_by_owner: dict[str, float] = {}
    bought_owners: set[str] = set()
    for s in swaps:
        if not s.owner:
            continue
        if s.side == "buy" and s.volume_usd >= min_usd:
            bought_owners.add(s.owner)
            net_by_owner[s.owner] = net_by_owner.get(s.owner, 0.0) + s.volume_usd
        elif s.side == "sell":
            net_by_owner[s.owner] = net_by_owner.get(s.owner, 0.0) - s.volume_usd
    return {w for w in bought_owners if net_by_owner.get(w, 0.0) >= min_usd}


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
    prior_idx: int = -1

    for idx in range(1, len(meaningful)):
        prev_in_cluster = cluster[-1]
        cand = meaningful[idx]
        delta_sec = prev_in_cluster.timestamp - cand.timestamp
        if delta_sec <= cfg.cluster_max_gap_seconds:
            cluster.append(cand)
        else:
            prior_swap = cand
            prior_idx = idx
            break

    cluster_start_ts = cluster[-1].timestamp
    buyers = _net_accumulating_buyers(cluster, cfg.min_meaningful_swap_usd)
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

    # If a tiny scout buy (<= $150 total) occurred within 30m before the main wakeup wave,
    # look past that single scout pre-cluster so a $15 test buy doesn't mask a 30-day flatline.
    if (
        silence_min < required_min
        and prior_swap is not None
        and prior_idx >= 1
        and (now - prior_swap.timestamp) <= 1800.0
    ):
        scout_cluster: list[SwapEvent] = [prior_swap]
        pre_scout_swap: SwapEvent | None = None
        for j in range(prior_idx + 1, len(meaningful)):
            if (scout_cluster[-1].timestamp - meaningful[j].timestamp) <= cfg.cluster_max_gap_seconds:
                scout_cluster.append(meaningful[j])
            else:
                pre_scout_swap = meaningful[j]
                break
        scout_vol = sum(s.volume_usd for s in scout_cluster)
        if scout_vol <= 150.0:
            if pre_scout_swap is not None:
                pre_scout_silence = max(
                    0.0, (scout_cluster[-1].timestamp - pre_scout_swap.timestamp) / 60.0
                )
            elif not page_saturated and token_created_at_ts is not None:
                pre_scout_silence = max(
                    0.0, (scout_cluster[-1].timestamp - token_created_at_ts) / 60.0
                )
            else:
                pre_scout_silence = 0.0
            if pre_scout_silence >= required_min:
                silence_min = pre_scout_silence
                buyers |= _net_accumulating_buyers(scout_cluster, cfg.min_meaningful_swap_usd)
                buy_usd += sum(s.volume_usd for s in scout_cluster if s.side == "buy")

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

    DEXSCREENER_TOKENS_URL = "https://api.dexscreener.com/tokens/v1/solana"
    SCORE_VERSION = "v7.2"

    def __init__(
        self,
        config: ScannerConfig,
        store: StateStore,
        jupiter: JupiterClient,
        birdeye: BirdeyeClient,
        rpc_fallback: SolanaRpcFallback,
        catalyst_detector: CatalystDetector,
        on_alert: Callable[[WatchedCandidate, TokenSnapshot, RevivalScoreBreakdown], Awaitable[bool]],
        dex_http_client: httpx.AsyncClient | None = None,
        pump_v3: PumpV3Client | None = None,
        on_verified_info: Callable[[TokenSnapshot, float, float, float, float], Awaitable[bool]] | None = None,
        wallet_tracker: TrackedWalletChecker | None = None,
        wallet_intel: WalletIntelligenceEngine | None = None,
        pump_stream: PumpPortalStream | None = None,
        regime_governor: MarketRegimeGovernor | None = None,
        dex_catalysts: DexScreenerCatalystPoller | None = None,
        on_alert_dispatched: Callable[[WatchedCandidate, TokenSnapshot, str, float], Awaitable[None]] | None = None,
    ) -> None:
        self._cfg = config
        self._store = store
        self._jupiter = jupiter
        self._birdeye = birdeye
        self._rpc = rpc_fallback
        self._catalyst = catalyst_detector
        self._on_alert = on_alert
        self._dex_http = dex_http_client
        self._pump_v3 = pump_v3
        self._on_verified_info = on_verified_info
        self._wallet_tracker = wallet_tracker
        self._wallet_intel = wallet_intel
        self._pump_stream = pump_stream
        self._regime_governor = regime_governor
        self._dex_catalysts = dex_catalysts
        self._on_alert_dispatched = on_alert_dispatched
        self._dex_pool_gate = AsyncRateGate(max_concurrency=2, max_rps=2.0)
        self._meteora_pool_cache: dict[str, tuple[bool, float]] = {}
        self._ring: dict[str, WatchedCandidate] = {}
        self._armed_live_trades: dict[str, list[LiveTradeEvent]] = {}
        self._warm_shard_last_ts: list[float] = []
        self._keyword_alert_history: dict[str, list[float]] = {}
        self._shadow_logged_until: dict[str, float] = {}
        self._coiled_buyer_tape_ts: dict[str, float] = {}
        self._verified_checked_until: dict[str, float] = {}
        self._alerts_dispatched_count: int = 0
        self._verified_info_dispatched_count: int = 0

    def attach_pump_stream(self, pump_stream: PumpPortalStream) -> None:
        self._pump_stream = pump_stream

    def attach_dex_catalysts(self, dex_catalysts: DexScreenerCatalystPoller) -> None:
        self._dex_catalysts = dex_catalysts

    def attach_on_alert_dispatched(
        self,
        callback: Callable[[WatchedCandidate, TokenSnapshot, str, float], Awaitable[None]] | None,
    ) -> None:
        self._on_alert_dispatched = callback

    async def _notify_alert_dispatched(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        setup_type: str,
        now_ts: float,
    ) -> None:
        if self._on_alert_dispatched is None:
            return
        try:
            await self._on_alert_dispatched(wc, snap, setup_type, now_ts)
        except Exception as exc:
            logger.debug(
                "on_alert_dispatched hook failed for %s: %s",
                wc.mint,
                type(exc).__name__,
            )

    def _arm_candidate(
        self, wc: WatchedCandidate, snap: TokenSnapshot, lane: str, now_ts: float
    ) -> None:
        wc.armed_at_ts = now_ts
        wc.armed_mcap = snap.mcap
        wc.armed_peak_mcap = snap.mcap
        wc.armed_lane = lane
        self._armed_live_trades[wc.mint] = []
        if self._pump_stream is not None:
            self._pump_stream.subscribe_token_trades(wc.mint)

    def _disarm_candidate(self, wc: WatchedCandidate) -> None:
        wc.armed_at_ts = 0.0
        wc.armed_mcap = 0.0
        wc.armed_peak_mcap = 0.0
        wc.armed_lane = ""
        self._armed_live_trades.pop(wc.mint, None)
        if self._pump_stream is not None:
            self._pump_stream.unsubscribe_token_trades(wc.mint)

    async def handle_live_trade(self, evt: LiveTradeEvent) -> None:
        wc = self._ring.get(evt.mint)
        if wc is None or wc.armed_at_ts <= 0.0:
            return
        buf = self._armed_live_trades.setdefault(evt.mint, [])
        buf.append(evt)
        if len(buf) > 500:
            del buf[: len(buf) - 500]

    def _evaluate_live_armed_trades(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> tuple[bool, bool]:
        """
        Evaluates live PumpPortal `subscribeTokenTrade` events during an armed hold.
        Returns `(early_abort, early_fire)`.
        Gracefully returns `(False, False)` when adaptive hold is disabled or stream is unavailable.
        """
        if not self._cfg.adaptive_hold_enabled or wc.armed_at_ts <= 0.0:
            return False, False
        trades = self._armed_live_trades.get(wc.mint)
        if not trades:
            return False, False

        held_sec = now_ts - wc.armed_at_ts
        buy_tokens: dict[str, float] = {}
        sell_tokens: dict[str, float] = {}
        buy_sol: dict[str, float] = {}
        sell_sol: dict[str, float] = {}
        for ev in trades:
            trader = (ev.trader or "").strip()
            if not trader:
                continue
            if ev.side == "buy":
                buy_tokens[trader] = buy_tokens.get(trader, 0.0) + max(0.0, ev.token_amount)
                buy_sol[trader] = buy_sol.get(trader, 0.0) + max(0.0, ev.sol_amount)
            elif ev.side == "sell":
                sell_tokens[trader] = sell_tokens.get(trader, 0.0) + max(0.0, ev.token_amount)
                sell_sol[trader] = sell_sol.get(trader, 0.0) + max(0.0, ev.sol_amount)

        # Ignition buyers: known top-3 ignition wallets OR any >= 1.5 SOL buyer during wakeup/hold
        ignition_set: set[str] = set(wc.ignition_wallets[:3])
        for trader, sol in buy_sol.items():
            if sol >= 1.5:
                ignition_set.add(trader)
        if not ignition_set and buy_sol:
            top3 = sorted(buy_sol.items(), key=lambda kv: kv[1], reverse=True)[:3]
            ignition_set.update(w for w, s in top3 if s >= 0.5)

        # 1) Instant Early-Abort (>= 5s): any ignition buyer dumps >= 50% of their bought tokens
        if held_sec >= 5.0 and ignition_set:
            for trader in ignition_set:
                b_tok = buy_tokens.get(trader, 0.0)
                s_tok = sell_tokens.get(trader, 0.0)
                s_sol = sell_sol.get(trader, 0.0)
                if b_tok > 0.0 and s_tok >= 0.50 * b_tok:
                    return True, False
                if trader in wc.ignition_wallets[:3] and b_tok <= 0.0 and s_sol >= 0.5:
                    return True, False

        # 2) Adaptive Early-Fire: requires live healthy WS trade stream, revival lane, sub-$10k MCap
        stream_ok = self._pump_stream is not None and self._pump_stream.trade_stream_healthy
        if (
            not stream_ok
            or wc.armed_lane != "revival"
            or snap.mcap > 10000.0
        ):
            return False, False

        peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
        if (
            snap.mcap < wc.armed_mcap * self._cfg.sniper_confirm_hold_min_ratio
            or snap.mcap < peak_base * self._cfg.sniper_confirm_hold_min_peak_ratio
        ):
            return False, False

        ignition_sold = any(sell_sol.get(w, 0.0) > 0.0 or sell_tokens.get(w, 0.0) > 0.0 for w in ignition_set)
        if ignition_sold:
            return False, False

        bundler_addrs = self._tracked_bundler_addrs()
        hold_buyers = {w for w, s in buy_sol.items() if s > 0.0 and w not in bundler_addrs}
        if self._wallet_intel is not None and hold_buyers:
            cohort = self._wallet_intel.classify_buyers(hold_buyers)
            hold_buyers -= cohort.serial_scalpers
            hold_buyers -= cohort.sybil_wallets
            if cohort.alpha_wallets:
                self._merge_alpha_wallets(wc, cohort.alpha_wallets)

        net_hold_sol = sum(buy_sol.values()) - sum(sell_sol.values())
        if held_sec >= 18.0 and len(hold_buyers) >= 3 and net_hold_sol >= 2.5:
            return False, True
        if held_sec >= 12.0 and wc.alpha_wallet_hits >= 2 and net_hold_sol >= 1.0:
            return False, True

        return False, False

    def _pinned_alpha_wallets(self) -> set[str]:
        raw = (self._cfg.alpha_wallets_extra or "").strip()
        if not raw:
            return set()
        return {tok.strip() for tok in raw.replace(",", " ").split() if tok.strip()}

    def _merge_alpha_wallets(
        self, wc: WatchedCandidate | None, wallets: list[str]
    ) -> None:
        if wc is None or not wallets:
            return
        seen = set(wc.alpha_wallets)
        merged = list(wc.alpha_wallets)
        for raw in wallets:
            w = (raw or "").strip()
            if w and w not in seen:
                seen.add(w)
                merged.append(w)
        wc.alpha_wallets = merged[:5]
        wc.alpha_wallet_hits = max(wc.alpha_wallet_hits, len(wc.alpha_wallets))
        if self._wallet_intel is not None and wc.alpha_wallets:
            wc.alpha_wallet_summaries = self._wallet_intel.format_alpha_wallet_summaries(
                wc.alpha_wallets,
                pinned_wallets=self._pinned_alpha_wallets(),
                limit=4,
            )

    @property
    def verified_info_dispatched_count(self) -> int:
        return self._verified_info_dispatched_count

    def _tracked_bundler_addrs(self) -> frozenset[str]:
        if self._wallet_tracker is None:
            return frozenset()
        return self._wallet_tracker.addresses

    def select_unchecked_watch_mints(
        self, limit: int, now_ts: float | None = None
    ) -> list[str]:
        """
        Returns up to `limit` watched mints not yet verified and whose last Pump.fun v3
        check is older than 15m, prioritizing active/recent watches so 0-trade silent
        checkmark flips on dormant OGs are discovered promptly.
        """
        if limit <= 0 or not self._ring:
            return []
        now = now_ts if now_ts is not None else time.time()
        if len(self._verified_checked_until) > 4000:
            self._verified_checked_until = {
                m: exp for m, exp in self._verified_checked_until.items() if exp > now
            }
        candidates = [
            wc
            for wc in self._ring.values()
            if not wc.pump_verified
            and not self._store.has_pump_verified(wc.mint)
            and now >= self._verified_checked_until.get(wc.mint, 0.0)
        ]
        candidates.sort(
            key=lambda w: (
                1 if w.is_hot(now) else 0,
                w.enrolled_at,
            ),
            reverse=True,
        )
        picked = [w.mint for w in candidates[:limit]]
        for m in picked:
            self._verified_checked_until[m] = now + 900.0
        return picked

    async def maybe_dispatch_verified_info(
        self,
        snap: TokenSnapshot,
        coin: PumpCoinV3,
        age_minutes: float,
        now_ts: float | None = None,
        *,
        confirmed_transition: bool = False,
    ) -> bool:
        """
        Records `coin` in `pump_verified_mints` and dispatches the immediate one-shot
        `[NEW PUMP VERIFIED]` Telegram alert (0 buyer/activity gates, isolated from Paper)
        when EITHER:
          1) `confirmed_transition=True` (proven `verified: False -> True` flip in SQLite), OR
          2) unseen mint spotted with `updated_at <= pump_verified_info_max_age_sec` & low 1h vol.
        """
        now = now_ts if now_ts is not None else time.time()
        if not coin.verified or coin.is_banned:
            return False

        already_pinged = self._store.has_pump_verified_info_pinged(snap.mint)
        ver_ts = coin.verified_updated_at_ts
        if confirmed_transition:
            is_fresh_flip = True
            if ver_ts <= 0.0 or (now - ver_ts) > self._cfg.pump_verified_info_max_age_sec:
                ver_ts = now
        else:
            is_fresh_flip = (
                ver_ts > 0.0
                and 0.0 <= (now - ver_ts) <= self._cfg.pump_verified_info_max_age_sec
                and snap.vol_1h <= 5000.0
            )
        can_ping = (
            self._cfg.pump_verified_mode
            and self._cfg.pump_verified_info_ping_enabled
            and self._on_verified_info is not None
            and not already_pinged
            and is_fresh_flip
            and age_minutes >= self._cfg.min_token_age_minutes
            and self._cfg.min_market_cap_usd <= snap.mcap <= self._cfg.pump_verified_info_max_mcap_usd
            and snap.mint_authority_disabled
            and snap.freeze_authority_disabled
            and snap.dev_balance_pct <= self._cfg.max_dev_balance_pct
            and not (self._cfg.avoid_meteora and snap.is_meteora_launchpad)
        )

        if not can_ping:
            await self._store.persist_pump_verified_mint(
                mint=snap.mint,
                symbol=snap.symbol or coin.symbol,
                name=snap.name or coin.name,
                verified_updated_at=ver_ts,
                pump_ath_mcap=coin.pump_ath_mcap,
                now_ts=now,
            )
            return False

        if not self._store.claim_pump_verified_info_sync(
            snap.mint,
            verified_updated_at=ver_ts,
            pump_ath_mcap=coin.pump_ath_mcap,
            now_ts=now,
        ):
            return False

        sent = await self._on_verified_info(
            snap, ver_ts, coin.pump_ath_mcap, age_minutes, now
        )
        if not sent:
            self._store.release_pump_verified_info_sync(snap.mint)
            await self._store.persist_pump_verified_mint(
                mint=snap.mint,
                symbol=snap.symbol or coin.symbol,
                name=snap.name or coin.name,
                verified_updated_at=ver_ts,
                pump_ath_mcap=coin.pump_ath_mcap,
                info_pinged_at=0.0,
                now_ts=now,
            )
            return False

        self._verified_info_dispatched_count += 1
        await self._store.persist_pump_verified_mint(
            mint=snap.mint,
            symbol=snap.symbol or coin.symbol,
            name=snap.name or coin.name,
            verified_updated_at=ver_ts,
            pump_ath_mcap=coin.pump_ath_mcap,
            info_pinged_at=now,
            now_ts=now,
        )
        return True

    async def is_meteora_primary_pool(self, mint: str, now_ts: float) -> bool:
        """
        Zero-CU DexScreener pair check right before arming/firing to catch tokens whose
        launchpad metadata says non-Meteora (e.g. RINGSPAD `raydium-launchlab`) while their
        only or dominant active DEX pool is actually a Meteora DAMM/DLMM/DBC pool (`meteora`, `meteoradbc`).
        Preserves real PumpSwap/Raydium tokens that merely have a tiny Meteora arb side-pool.
        """
        if not self._cfg.avoid_meteora or self._dex_http is None:
            return False

        cached = self._meteora_pool_cache.get(mint)
        if cached is not None and now_ts < cached[1]:
            return cached[0]

        if len(self._meteora_pool_cache) > 2000:
            self._meteora_pool_cache = {
                m: v for m, v in self._meteora_pool_cache.items() if v[1] > now_ts
            }

        url = f"{self.DEXSCREENER_TOKENS_URL}/{mint}"
        async with self._dex_pool_gate.acquire():
            try:
                resp = await self._dex_http.get(
                    url, headers={"Accept": "application/json"}
                )
                if resp.status_code != 200:
                    return False
                payload = resp.json()
            except Exception:
                return False

        if not isinstance(payload, list):
            return False

        def _f_pair(d: Any) -> float:
            try:
                return float(d or 0.0)
            except (TypeError, ValueError):
                return 0.0

        base_pairs = [
            p
            for p in payload
            if isinstance(p, dict)
            and str((p.get("baseToken") or {}).get("address") or "").strip() == mint
        ]
        if not base_pairs:
            self._meteora_pool_cache[mint] = (False, now_ts + 300.0)
            return False

        met_pairs = [
            p for p in base_pairs if "met" in str(p.get("dexId") or "").strip().lower()
        ]
        non_met_pairs = [
            p
            for p in base_pairs
            if "met" not in str(p.get("dexId") or "").strip().lower()
        ]

        is_met = False
        if met_pairs:
            if not non_met_pairs:
                is_met = True
            else:
                best_non_met_liq = max(
                    _f_pair((p.get("liquidity") or {}).get("usd")) for p in non_met_pairs
                )
                best_met_liq = max(
                    _f_pair((p.get("liquidity") or {}).get("usd")) for p in met_pairs
                )
                best_non_met_vol = max(
                    _f_pair((p.get("volume") or {}).get("m5")) for p in non_met_pairs
                )
                best_met_vol = max(
                    _f_pair((p.get("volume") or {}).get("m5")) for p in met_pairs
                )
                has_real_non_met = any(
                    str(p.get("dexId") or "").strip().lower()
                    in (
                        "pumpfun",
                        "pumpswap",
                        "raydium",
                        "launchlab",
                        "raydium-launchlab",
                        "letsbonk",
                    )
                    and (
                        _f_pair((p.get("liquidity") or {}).get("usd")) >= 1000.0
                        or _f_pair((p.get("volume") or {}).get("m5")) >= 250.0
                    )
                    for p in non_met_pairs
                )
                if (
                    not has_real_non_met
                    and best_met_liq >= best_non_met_liq
                    and best_met_vol >= best_non_met_vol
                ):
                    is_met = True

        self._meteora_pool_cache[mint] = (is_met, now_ts + 600.0)
        return is_met

    async def check_meteora_gate(
        self, mint: str, snap: TokenSnapshot, now_ts: float
    ) -> str | None:
        """
        Checks Meteora pool eligibility:
          - Legacy mode (`meteora_quote_gate_enabled=False`): blanket-blocks Meteora
            primary pools / launchpads as `"meteora_pool"`.
          - Smart Quote-Gate mode (`meteora_quote_gate_enabled=True`): verifies
            2-SOL Jupiter round-trip liquidity; passes liquid Meteora DBC/DAMM v2
            pools (`loss <= meteora_max_roundtrip_loss_pct`) and blocks single-sided
            illiquid DLMM traps as `"meteora_illiquid_roundtrip"`.
        """
        is_met_pool = await self.is_meteora_primary_pool(mint, now_ts)
        is_met_lp = snap.is_meteora_launchpad
        if not is_met_pool and not (self._cfg.avoid_meteora and is_met_lp):
            return None
        if not self._cfg.meteora_quote_gate_enabled:
            return "meteora_pool"
        ok_rt, _loss_pct = await self._jupiter.check_roundtrip_liquidity(
            mint,
            max_loss_pct=self._cfg.meteora_max_roundtrip_loss_pct,
            now_ts=now_ts,
        )
        return None if ok_rt else "meteora_illiquid_roundtrip"

    @property
    def alerts_dispatched_count(self) -> int:
        return self._alerts_dispatched_count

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
        max_og = (
            max(
                self._cfg.sniper_max_catalyst_og_rank,
                self._cfg.sniper_dominant_catalyst_max_og_rank,
            )
            if self._cfg.sniper_mode
            else 0
        )
        for wc in restored:
            if (
                self._cfg.revival_mode
                and max_og > 0
                and wc.catalyst_echo
                and wc.og_rank is not None
                and wc.og_rank > max_og
            ):
                await self._store.remove_watched_candidate(wc.mint)
                continue
            ttl = (
                self._cfg.watch_catalyst_ttl_seconds
                if wc.catalyst_echo
                else self._cfg.watch_ttl_seconds
            )
            clamped_exp = min(wc.expires_at, wc.enrolled_at + ttl)
            if clamped_exp <= now or (
                self._store.is_on_cooldown(wc.mint, now)
                and self._store.cooldown_until(wc.mint) >= clamped_exp
            ):
                await self._store.remove_watched_candidate(wc.mint)
                continue
            if clamped_exp != wc.expires_at:
                wc.expires_at = clamped_exp
                await self._store.upsert_watched_candidate(wc)
            if len(self._ring) < self._cfg.watch_max_candidates:
                self._ring[wc.mint] = wc
        self._keyword_alert_history = await self._store.load_recent_catalyst_alert_times(
            now - self._cfg.catalyst_alert_window_sec
        )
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
        if ok and swaps:
            if self._wallet_tracker is not None:
                self._wallet_tracker.record_recent_swaps(snap.mint, swaps)
            if self._wallet_intel is not None:
                await self._wallet_intel.ingest_swaps(snap.mint, swaps, snap.mcap, now_ts)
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
        # Strip tracked bundlers, serial scalpers & Sybil wallets from wakeup buyer count
        # AND extract top-5 pre-arm ignition wallets so live armed early-abort works from t=0!
        if not used_rpc and swaps and res.wakeup_cluster_start_ts > 0.0:
            bundler_addrs = self._tracked_bundler_addrs()
            wakeup_swaps = [
                s
                for s in swaps
                if s.timestamp >= res.wakeup_cluster_start_ts - 1.0
                and s.volume_usd >= self._cfg.min_meaningful_swap_usd
                and s.owner
                and s.owner not in bundler_addrs
            ]
            net_by_w: dict[str, float] = {}
            bought_w: set[str] = set()
            for s in wakeup_swaps:
                if s.side == "buy":
                    bought_w.add(s.owner)
                    net_by_w[s.owner] = net_by_w.get(s.owner, 0.0) + s.volume_usd
                elif s.side == "sell":
                    net_by_w[s.owner] = net_by_w.get(s.owner, 0.0) - s.volume_usd
            clean_buyers = {
                w
                for w in bought_w
                if net_by_w.get(w, 0.0) >= self._cfg.min_meaningful_swap_usd
            }
            if self._wallet_intel is not None and clean_buyers:
                cohort = self._wallet_intel.classify_buyers(clean_buyers)
                clean_buyers -= cohort.serial_scalpers
                clean_buyers -= cohort.sybil_wallets
                res.wakeup_alpha_hits = len(cohort.alpha_wallets)
                res.wakeup_alpha_wallets = list(cohort.alpha_wallets[:5])
            if wakeup_swaps:
                res.wakeup_unique_buyers = len(clean_buyers)
                res.wakeup_ignition_wallets = sorted(
                    clean_buyers,
                    key=lambda w: net_by_w.get(w, 0.0),
                    reverse=True,
                )[:5]
        return res

    async def count_recent_unique_buyers(
        self,
        snap: TokenSnapshot,
        now_ts: float,
        window_seconds: float = 300.0,
    ) -> tuple[int, bool]:
        """
        Lightweight wallet-level buyer count for candidates whose flatline silence
        was ALREADY verified (`wc.silence_verified == True`), used when Jupiter's
        `numOrganicBuyers` lags at 0 on an ungraduated bonding curve.
        Never re-penalizes the token for trades that occurred while on our watchlist.
        Note: SolanaRpcFallback only returns signature timestamps without wallet `owner`,
        so if Birdeye swap tape is unavailable/capped we return `(0, False)` so caller
        can fall back cleanly to Jupiter's `num_traders_5m` / `num_net_buyers_5m`.
        """
        swaps, ok = await self._birdeye.get_recent_swaps(snap.mint, limit=30)
        if not ok:
            return 0, False
        if swaps:
            if self._wallet_tracker is not None:
                self._wallet_tracker.record_recent_swaps(snap.mint, swaps)
            if self._wallet_intel is not None:
                await self._wallet_intel.ingest_swaps(snap.mint, swaps, snap.mcap, now_ts)

        cutoff = now_ts - window_seconds
        bundler_addrs = self._tracked_bundler_addrs()
        recent_swaps = [
            s
            for s in swaps
            if s.timestamp >= cutoff and (not s.owner or s.owner not in bundler_addrs)
        ]
        net_by_w: dict[str, float] = {}
        bought_w: set[str] = set()
        for s in recent_swaps:
            if not s.owner:
                continue
            if s.side == "buy" and s.volume_usd >= self._cfg.min_meaningful_swap_usd:
                bought_w.add(s.owner)
                net_by_w[s.owner] = net_by_w.get(s.owner, 0.0) + s.volume_usd
            elif s.side == "sell":
                net_by_w[s.owner] = net_by_w.get(s.owner, 0.0) - s.volume_usd
        buyers = {
            w
            for w in bought_w
            if net_by_w.get(w, 0.0) >= self._cfg.min_meaningful_swap_usd
        }
        wc_ref = self._ring.get(snap.mint)
        if self._wallet_intel is not None and buyers:
            cohort = self._wallet_intel.classify_buyers(buyers)
            buyers -= cohort.serial_scalpers
            buyers -= cohort.sybil_wallets
            if wc_ref is not None:
                wc_ref.alpha_wallet_hits = max(wc_ref.alpha_wallet_hits, len(cohort.alpha_wallets))
                if cohort.alpha_wallets:
                    self._merge_alpha_wallets(wc_ref, cohort.alpha_wallets)
        if wc_ref is not None and buyers:
            wc_ref.ignition_wallets = sorted(
                buyers, key=lambda w: net_by_w.get(w, 0.0), reverse=True
            )[:5]
        return len(buyers), True

    async def verify_pre_fire_tape(
        self,
        snap: TokenSnapshot,
        now_ts: float,
        armed_mcap: float = 0.0,
        lane: str = "revival",
        wc: WatchedCandidate | None = None,
    ) -> str | None:
        """
        Final pre-dispatch swap-tape & bundler anti-PnD check executed ONLY once a setup
        has passed all gates and completed its hold confirmation:
          0) Rejects hostile Sybil bundler clusters (`tracked_cluster_bundle`,
             `tracked_cluster_inflated_vol`, `tracked_cluster_inflated_skew`,
             `auto_sybil_funding_cluster`) via on-chain ATA holdings, swap-tape stripping,
             and 1-hop shared-funding-root checks.
          1) Rejects post-wick mid-dumps (`post_wick_dump`) where live price is >25%
             below the highest meaningful swap execution price in the last 15 minutes.
          2) Rejects sniper flip-ring churn (`sniper_flip_churn`) where >=30% of
             distinct non-bundler 5m buyer wallets already sold inside the same 5m window.
          3) Rejects burner-wallet farms (`low_sol_burner_buyers`) via a single batched
             `getMultipleAccounts` SOL balance lookup and records terminal diversity +
             top ignition wallets for Raijin prewarm.
        """
        bundler_addrs = self._tracked_bundler_addrs()
        swaps, ok = await self._birdeye.get_recent_swaps(snap.mint, limit=50)
        if ok and swaps:
            if self._wallet_tracker is not None:
                self._wallet_tracker.record_recent_swaps(snap.mint, swaps)
            if self._wallet_intel is not None:
                await self._wallet_intel.ingest_swaps(snap.mint, swaps, snap.mcap, now_ts)

        # 0a) On-chain bundler overhang / multi-wallet split check (0 Birdeye CUs; works even if swaps unavailable)
        if self._wallet_tracker is not None and self._wallet_tracker.enabled:
            presence = await self._wallet_tracker.check_mint(snap.mint, snap)
            if presence.is_bundled_overhang:
                return "tracked_cluster_bundle"

        if not ok:
            swaps, ok = await self._rpc.get_recent_activity_swaps(
                snap.mint,
                graduated_pool=snap.graduated_pool,
                first_pool_id=snap.first_pool_id,
                limit=50,
            )
        if not ok or not swaps:
            return None

        # 0b) Swap-tape bundler stripping & Sybil check
        if bundler_addrs:
            cutoff_15m_b = now_ts - 900.0
            cluster_15m = {
                s.owner
                for s in swaps
                if cutoff_15m_b <= s.timestamp <= (now_ts + 15.0)
                and s.owner in bundler_addrs
            }
            if len(cluster_15m) >= 2:
                return "tracked_cluster_bundle"

            cutoff_5m_b = now_ts - 300.0
            cluster_buy_5m_usd = sum(
                max(0.0, s.volume_usd)
                for s in swaps
                if cutoff_5m_b <= s.timestamp <= (now_ts + 15.0)
                and s.side == "buy"
                and s.owner in bundler_addrs
            )
            if cluster_buy_5m_usd > 0.0 and lane in ("revival", "coiled"):
                adj_buy_5m = max(0.0, snap.buy_vol_5m - cluster_buy_5m_usd)
                if lane == "coiled":
                    req_buy_5m = max(
                        self._cfg.coiled_min_buy_vol_5m_usd,
                        self._cfg.coiled_buy_5m_mcap_ratio * snap.mcap,
                    )
                    req_skew = self._cfg.coiled_min_buy_skew_5m
                else:
                    req_buy_5m = (
                        self._cfg.sniper_mid_mcap_min_buy_vol_usd
                        if snap.mcap >= self._cfg.sniper_mid_mcap_threshold_usd
                        else self._cfg.sniper_min_buy_vol_organic_usd
                    )
                    req_skew = self._cfg.sniper_min_buy_skew
                if adj_buy_5m < req_buy_5m:
                    return "tracked_cluster_inflated_vol"
                adj_tot = adj_buy_5m + snap.sell_vol_5m
                adj_skew = (adj_buy_5m / adj_tot) if adj_tot > 0.0 else 0.0
                if adj_skew < req_skew:
                    return "tracked_cluster_inflated_skew"

        min_px_vol = max(10.0, self._cfg.min_meaningful_swap_usd)
        if snap.usd_price > 0.0 and self._cfg.sniper_max_off_15m_high_pct > 0.0:
            cutoff_15m = now_ts - 900.0
            priced_15m = [
                s.price_usd
                for s in swaps
                if cutoff_15m <= s.timestamp <= (now_ts + 15.0)
                and s.volume_usd >= min_px_vol
                and s.price_usd > 0.0
            ]
            if priced_15m:
                max_px_15m = max(priced_15m)
                floor_ratio = 1.0 - (self._cfg.sniper_max_off_15m_high_pct / 100.0)
                if snap.usd_price < max_px_15m * floor_ratio:
                    return "post_wick_dump"

        if self._cfg.sniper_max_flipper_buyer_ratio > 0.0:
            cutoff_5m = now_ts - 300.0
            win_5m = [
                s
                for s in swaps
                if cutoff_5m <= s.timestamp <= (now_ts + 15.0)
                and s.volume_usd >= self._cfg.min_meaningful_swap_usd
                and s.owner
                and s.owner not in bundler_addrs
            ]
            buyers = {s.owner for s in win_5m if s.side == "buy"}
            sellers = {s.owner for s in win_5m if s.side == "sell"}
            if len(buyers) >= 6:
                flippers = buyers & sellers
                net_holders = len(buyers - sellers)
                held_expansion = (snap.mcap / armed_mcap) if armed_mcap > 0.0 else 1.0
                is_mev_stampede = (
                    net_holders >= self._cfg.sniper_stampede_min_net_buyers
                    and held_expansion >= self._cfg.sniper_stampede_min_hold_expansion
                )
                if (
                    not is_mev_stampede
                    and (len(flippers) / len(buyers)) >= self._cfg.sniper_max_flipper_buyer_ratio
                ):
                    return "sniper_flip_churn"

        # 3) Wallet Intelligence cohort classification, 1-hop Sybil cluster check,
        #    1-call SOL balance burner-farm guard, and terminal attribution
        cutoff_5m_q = now_ts - 300.0
        win_5m_q = [
            s
            for s in swaps
            if cutoff_5m_q <= s.timestamp <= (now_ts + 15.0)
            and s.volume_usd >= self._cfg.min_meaningful_swap_usd
            and s.owner
            and s.owner not in bundler_addrs
        ]
        net_buy_by_wallet: dict[str, float] = {}
        buy_sigs: list[str] = []
        for s in win_5m_q:
            if s.side == "buy":
                net_buy_by_wallet[s.owner] = net_buy_by_wallet.get(s.owner, 0.0) + s.volume_usd
                if s.tx_hash:
                    buy_sigs.append(s.tx_hash)
            elif s.side == "sell":
                net_buy_by_wallet[s.owner] = net_buy_by_wallet.get(s.owner, 0.0) - s.volume_usd

        buyers_5m_set = {w for w, net in net_buy_by_wallet.items() if net > 0.0}
        if not buyers_5m_set:
            buyers_5m_set = {s.owner for s in win_5m_q if s.side == "buy"}

        target_wc = wc or self._ring.get(snap.mint)
        clean_buyers = set(buyers_5m_set)
        fresh_5m_ignition: list[str] = []
        if self._wallet_intel is not None and buyers_5m_set:
            cohort = self._wallet_intel.classify_buyers(buyers_5m_set)
            if len(cohort.sybil_wallets) >= 3:
                return "auto_sybil_funding_cluster"
            clean_buyers -= cohort.serial_scalpers
            clean_buyers -= cohort.sybil_wallets
            if target_wc is not None:
                target_wc.alpha_wallet_hits = max(
                    target_wc.alpha_wallet_hits, len(cohort.alpha_wallets)
                )
                if cohort.alpha_wallets:
                    self._merge_alpha_wallets(target_wc, cohort.alpha_wallets)
            ranked_clean = sorted(
                clean_buyers,
                key=lambda w: net_buy_by_wallet.get(w, 0.0),
                reverse=True,
            )
            fresh_5m_ignition = ranked_clean[:5]
            if target_wc is not None and fresh_5m_ignition:
                target_wc.ignition_wallets = list(fresh_5m_ignition)
            if self._rpc.enabled and len(ranked_clean) >= 3:
                is_sybil, sybil_reason = await self._wallet_intel.check_shared_funding_roots(
                    ranked_clean[:6], self._rpc, now_ts=now_ts
                )
                if is_sybil:
                    return sybil_reason or "auto_sybil_funding_cluster"
        elif target_wc is not None and clean_buyers:
            ranked_clean = sorted(
                clean_buyers,
                key=lambda w: net_buy_by_wallet.get(w, 0.0),
                reverse=True,
            )
            fresh_5m_ignition = ranked_clean[:5]
            target_wc.ignition_wallets = list(fresh_5m_ignition)

        # On quiet Stealth Accumulation floors, most accumulating buys occur across 5m..60m;
        # build `ignition_wallets` from fresh 5m buyers topped up with the current 1h swap
        # batch (replacing stale pre-existing wallets) so IgnitionExitWatcher monitors the
        # true floor-building cohort even if 0-2 buys printed in the latest 5m.
        if (
            lane == "stealth"
            and target_wc is not None
            and len(fresh_5m_ignition) < 5
        ):
            cutoff_1h_q = now_ts - 3600.0
            net_1h: dict[str, float] = {}
            for s in swaps:
                if (
                    cutoff_1h_q <= s.timestamp <= (now_ts + 30.0)
                    and s.volume_usd >= self._cfg.min_meaningful_swap_usd
                    and s.owner
                    and s.owner not in bundler_addrs
                ):
                    if s.side == "buy":
                        net_1h[s.owner] = net_1h.get(s.owner, 0.0) + s.volume_usd
                    elif s.side == "sell":
                        net_1h[s.owner] = net_1h.get(s.owner, 0.0) - s.volume_usd
            accum_1h = {w for w, net in net_1h.items() if net > 0.0}
            if self._wallet_intel is not None and accum_1h:
                c1h = self._wallet_intel.classify_buyers(accum_1h)
                accum_1h -= c1h.serial_scalpers
                accum_1h -= c1h.sybil_wallets
                target_wc.alpha_wallet_hits = max(
                    target_wc.alpha_wallet_hits, len(c1h.alpha_wallets)
                )
                if c1h.alpha_wallets:
                    self._merge_alpha_wallets(target_wc, c1h.alpha_wallets)
            ranked_1h = sorted(
                accum_1h,
                key=lambda w: net_1h.get(w, 0.0),
                reverse=True,
            )
            merged_w: list[str] = list(fresh_5m_ignition)
            seen_w = set(merged_w)
            for w in ranked_1h:
                if w not in seen_w:
                    merged_w.append(w)
                    seen_w.add(w)
                    if len(merged_w) >= 5:
                        break
            if merged_w:
                target_wc.ignition_wallets = merged_w[:5]

        # 1-Call Native SOL Balance Burner-Wallet Guard + Retail Terminal Attribution
        if self._rpc.enabled and len(clean_buyers) >= 5:
            balances = await self._rpc.get_wallets_sol_balances(list(clean_buyers)[:20])
            if len(balances) >= 5:
                sol_vals = list(balances.values())
                med_sol = statistics.median(sol_vals)
                frac_low = sum(
                    1 for v in sol_vals if v < self._cfg.sniper_burner_sol_threshold
                ) / len(sol_vals)
                if target_wc is not None:
                    target_wc.median_buyer_sol = med_sol
                if (
                    self._cfg.sniper_min_median_buyer_sol > 0.0
                    and med_sol < self._cfg.sniper_min_median_buyer_sol
                    and frac_low >= self._cfg.sniper_max_burner_buyer_fraction
                ):
                    return "low_sol_burner_buyers"
            if buy_sigs and target_wc is not None:
                term_counts = await self._rpc.classify_tx_terminals(buy_sigs[:5], max_txs=5)
                target_wc.terminal_diversity = len(
                    [k for k, v in term_counts.items() if k != "unknown" and v > 0]
                )

        return None

    async def verify_coiled_absorption_tape(
        self,
        snap: TokenSnapshot,
        now_ts: float,
    ) -> CoiledTapeResult:
        """
        10-CU wallet-level swap-tape audit for Coiled Breakout candidates:
          1) Requires distinct net-accumulating wallets (`buyers - sellers`) holding meaningful USD.
          2) Enforces Cohort Retention Ratio >= 65% (blocks wash-bot / bump-bot churn).
          3) Enforces Single-Whale Share <= 60% (blocks single-insider TWAP spoofing).
          4) Enforces Anti-Sybil Clip Variance (CV >= 0.08 across >=6 buyers; blocks bundle splitters).
          5) Enforces >=12m buy time dispersion unless rapid breakout saturated 50 swaps AND
             Jupiter's 1h-5m delta already proves sustained prior-55m net absorption.
        """
        req_wallets = 5 if snap.mcap <= 25000.0 else (7 if snap.mcap <= 75000.0 else 8)
        if not self._birdeye.enabled or not await self._birdeye.can_fetch_txs():
            org_ratio = snap.buy_organic_vol_1h / max(1.0, snap.buy_vol_1h)
            eff_1h = max(snap.num_organic_buyers_1h, snap.num_net_buyers_1h)
            if eff_1h >= req_wallets and (org_ratio >= 0.55 or snap.num_organic_buyers_1h >= req_wallets):
                return CoiledTapeResult(
                    passed=True,
                    reason="inferred_jupiter_1h_organic_absorption",
                    accum_wallets=eff_1h,
                    retention_ratio=max(self._cfg.coiled_min_retention_ratio, min(0.90, snap.buy_skew_1h)),
                )
            return CoiledTapeResult(False, "tape_unavailable")

        swaps, ok = await self._birdeye.get_recent_swaps(snap.mint, limit=50)
        if not ok or not swaps:
            return CoiledTapeResult(False, "tape_unavailable")
        if self._wallet_tracker is not None:
            self._wallet_tracker.record_recent_swaps(snap.mint, swaps)
        if self._wallet_intel is not None:
            await self._wallet_intel.ingest_swaps(snap.mint, swaps, snap.mcap, now_ts)

        min_swap_usd = max(5.0, self._cfg.min_meaningful_swap_usd)
        cutoff_1h = now_ts - 3600.0
        recent_1h = [
            s
            for s in swaps
            if cutoff_1h <= s.timestamp <= (now_ts + 30.0) and s.volume_usd >= min_swap_usd
        ]
        if not recent_1h:
            return CoiledTapeResult(False, "insufficient_accum_wallets")

        bundler_addrs = self._tracked_bundler_addrs()
        if bundler_addrs:
            cluster_1h = {s.owner for s in recent_1h if s.owner and s.owner in bundler_addrs}
            if len(cluster_1h) >= 2:
                return CoiledTapeResult(False, "tracked_cluster_bundle")
            recent_1h = [s for s in recent_1h if not s.owner or s.owner not in bundler_addrs]
            if not recent_1h:
                return CoiledTapeResult(False, "insufficient_accum_wallets")

        bought_by_owner: dict[str, float] = {}
        net_by_owner: dict[str, float] = {}
        buy_times: list[float] = []
        for s in recent_1h:
            if s.side == "buy":
                buy_times.append(s.timestamp)
            if not s.owner:
                continue
            if s.side == "buy":
                bought_by_owner[s.owner] = bought_by_owner.get(s.owner, 0.0) + s.volume_usd
                net_by_owner[s.owner] = net_by_owner.get(s.owner, 0.0) + s.volume_usd
            elif s.side == "sell":
                net_by_owner[s.owner] = net_by_owner.get(s.owner, 0.0) - s.volume_usd

        min_wallet_net = 15.0 if snap.mcap <= 35000.0 else 35.0
        accum_owners = {
            w: net
            for w, net in net_by_owner.items()
            if bought_by_owner.get(w, 0.0) >= min_wallet_net and net >= min_wallet_net
        }

        page_saturated = len(swaps) >= 35
        eff_req_wallets = max(4, req_wallets - 1) if page_saturated else req_wallets
        if len(accum_owners) < eff_req_wallets:
            return CoiledTapeResult(
                False,
                "insufficient_accum_wallets",
                accum_wallets=len(accum_owners),
            )

        gross_owned_buy_usd = sum(bought_by_owner.values())
        retained_net_usd = sum(accum_owners.values())
        retention_ratio = retained_net_usd / max(1.0, gross_owned_buy_usd)
        if retention_ratio < self._cfg.coiled_min_retention_ratio:
            return CoiledTapeResult(
                False,
                "wash_bot_absorption_churn",
                accum_wallets=len(accum_owners),
                retention_ratio=retention_ratio,
            )

        top_wallet_share = max(accum_owners.values()) / max(1.0, retained_net_usd)
        if top_wallet_share > self._cfg.coiled_max_single_wallet_share:
            return CoiledTapeResult(
                False,
                "single_whale_concentration",
                accum_wallets=len(accum_owners),
                retention_ratio=retention_ratio,
                top_wallet_share=top_wallet_share,
            )

        wallet_buy_totals = [bought_by_owner[w] for w in accum_owners]
        if len(wallet_buy_totals) >= 6:
            mean_clip = sum(wallet_buy_totals) / len(wallet_buy_totals)
            if mean_clip > 0.0:
                var_clip = sum((x - mean_clip) ** 2 for x in wallet_buy_totals) / len(wallet_buy_totals)
                cv = math.sqrt(var_clip) / mean_clip
                if cv < 0.08:
                    return CoiledTapeResult(
                        False,
                        "sybil_splitter_clips",
                        accum_wallets=len(accum_owners),
                        retention_ratio=retention_ratio,
                        top_wallet_share=top_wallet_share,
                    )

        span_sec = (max(buy_times) - min(buy_times)) if len(buy_times) >= 2 else 0.0
        prior_55m_buy = max(0.0, snap.buy_vol_1h - snap.buy_vol_5m)
        prior_55m_net = snap.net_buy_1h - (snap.buy_vol_5m - snap.sell_vol_5m)
        eff_1h = max(snap.num_organic_buyers_1h, snap.num_net_buyers_1h)
        eff_5m = max(snap.num_organic_buyers_5m, snap.num_net_buyers_5m)
        prior_55m_buyers = max(0, eff_1h - eff_5m)
        req_prior_buy = max(
            self._cfg.coiled_min_prior_55m_buy_usd,
            self._cfg.coiled_prior_55m_buy_mcap_ratio * snap.mcap,
        )
        jup_proves_prior_span = (
            page_saturated
            and prior_55m_buy >= req_prior_buy
            and (prior_55m_net >= 300.0 or prior_55m_buyers >= 8)
        )
        if span_sec < self._cfg.coiled_min_tape_span_seconds and not jup_proves_prior_span:
            return CoiledTapeResult(
                False,
                "single_spike_not_coiled",
                accum_wallets=len(accum_owners),
                retention_ratio=retention_ratio,
                top_wallet_share=top_wallet_share,
                span_seconds=span_sec,
            )

        return CoiledTapeResult(
            passed=True,
            reason="verified_coiled_absorption",
            accum_wallets=len(accum_owners),
            retention_ratio=retention_ratio,
            top_wallet_share=top_wallet_share,
            span_seconds=span_sec,
        )

    async def verify_stealth_accumulation_tape(
        self,
        snap: TokenSnapshot,
        now_ts: float,
    ) -> CoiledTapeResult:
        """
        10-CU wallet-level swap-tape audit for Pre-Breakout Stealth Accumulation (`🧲 [STEALTH ACCUMULATION]`):
          1) Rejects post-wick fades (`post_wick_dump`: >15% below 15m swap high).
          2) Requires >=6 / >=8 / >=10 distinct net-accumulating wallets (`buyers - sellers`).
          3) Enforces Cohort Retention Ratio >= 72% (blocks wash/volume-bot churn).
          4) Enforces Single-Whale Share <= 55% (blocks single-wallet TWAP spoofing).
          5) Enforces Anti-Sybil Clip Variance (CV >= 0.10 across >=6 wallets).
          6) Enforces >=3 distinct 5m buy buckets spanning >=18m (1080s), unless >=35 swaps
             saturated the page AND Jupiter's prior-55m delta proves >=10 prior buyers.
        """
        req_wallets = 6 if snap.mcap <= 25000.0 else (8 if snap.mcap <= 75000.0 else 10)
        prior_55m_buy = max(0.0, snap.buy_vol_1h - snap.buy_vol_5m)
        req_prior_buy = max(
            self._cfg.stealth_min_prior_55m_buy_usd,
            self._cfg.stealth_prior_55m_buy_mcap_ratio * snap.mcap,
        )
        if not self._birdeye.enabled or not await self._birdeye.can_fetch_txs():
            org_ratio = snap.buy_organic_vol_1h / max(1.0, snap.buy_vol_1h)
            eff_1h = max(snap.num_organic_buyers_1h, snap.num_net_buyers_1h)
            if (
                eff_1h >= req_wallets
                and prior_55m_buy >= req_prior_buy
                and (org_ratio >= 0.60 or snap.num_organic_buyers_1h >= req_wallets)
            ):
                return CoiledTapeResult(
                    passed=True,
                    reason="inferred_jupiter_1h_stealth_absorption",
                    accum_wallets=eff_1h,
                    retention_ratio=max(
                        self._cfg.stealth_min_retention_ratio, min(0.90, snap.buy_skew_1h)
                    ),
                    active_5m_buckets=self._cfg.stealth_min_active_5m_buckets,
                )
            return CoiledTapeResult(False, "tape_unavailable")

        swaps, ok = await self._birdeye.get_recent_swaps(snap.mint, limit=50)
        if not ok or not swaps:
            return CoiledTapeResult(False, "tape_unavailable")
        if self._wallet_tracker is not None:
            self._wallet_tracker.record_recent_swaps(snap.mint, swaps)
        if self._wallet_intel is not None:
            await self._wallet_intel.ingest_swaps(snap.mint, swaps, snap.mcap, now_ts)

        min_px_vol = max(10.0, self._cfg.min_meaningful_swap_usd)
        if snap.usd_price > 0.0 and self._cfg.stealth_max_off_15m_high_pct > 0.0:
            cutoff_15m = now_ts - 900.0
            priced_15m = [
                s.price_usd
                for s in swaps
                if cutoff_15m <= s.timestamp <= (now_ts + 30.0)
                and s.volume_usd >= min_px_vol
                and s.price_usd > 0.0
            ]
            if priced_15m:
                max_px_15m = max(priced_15m)
                floor_ratio = 1.0 - (self._cfg.stealth_max_off_15m_high_pct / 100.0)
                if snap.usd_price < max_px_15m * floor_ratio:
                    return CoiledTapeResult(False, "post_wick_dump")

        min_swap_usd = max(5.0, self._cfg.min_meaningful_swap_usd)
        cutoff_1h = now_ts - 3600.0
        recent_1h = [
            s
            for s in swaps
            if cutoff_1h <= s.timestamp <= (now_ts + 30.0) and s.volume_usd >= min_swap_usd
        ]
        if not recent_1h:
            return CoiledTapeResult(False, "insufficient_accum_wallets")

        bundler_addrs = self._tracked_bundler_addrs()
        if bundler_addrs:
            cluster_1h = {s.owner for s in recent_1h if s.owner and s.owner in bundler_addrs}
            if len(cluster_1h) >= 2:
                return CoiledTapeResult(False, "tracked_cluster_bundle")
            recent_1h = [s for s in recent_1h if not s.owner or s.owner not in bundler_addrs]
            if not recent_1h:
                return CoiledTapeResult(False, "insufficient_accum_wallets")

        bought_by_owner: dict[str, float] = {}
        net_by_owner: dict[str, float] = {}
        buy_times: list[float] = []
        for s in recent_1h:
            if s.side == "buy":
                buy_times.append(s.timestamp)
            if not s.owner:
                continue
            if s.side == "buy":
                bought_by_owner[s.owner] = bought_by_owner.get(s.owner, 0.0) + s.volume_usd
                net_by_owner[s.owner] = net_by_owner.get(s.owner, 0.0) + s.volume_usd
            elif s.side == "sell":
                net_by_owner[s.owner] = net_by_owner.get(s.owner, 0.0) - s.volume_usd

        min_wallet_net = 20.0 if snap.mcap <= 35000.0 else 40.0
        accum_owners = {
            w: net
            for w, net in net_by_owner.items()
            if bought_by_owner.get(w, 0.0) >= min_wallet_net and net >= min_wallet_net
        }

        page_saturated = len(swaps) >= 35
        eff_req_wallets = max(5, req_wallets - 1) if page_saturated else req_wallets
        if len(accum_owners) < eff_req_wallets:
            return CoiledTapeResult(
                False,
                "insufficient_accum_wallets",
                accum_wallets=len(accum_owners),
            )

        gross_owned_buy_usd = sum(bought_by_owner.values())
        retained_net_usd = sum(accum_owners.values())
        retention_ratio = retained_net_usd / max(1.0, gross_owned_buy_usd)
        if retention_ratio < self._cfg.stealth_min_retention_ratio:
            return CoiledTapeResult(
                False,
                "wash_bot_absorption_churn",
                accum_wallets=len(accum_owners),
                retention_ratio=retention_ratio,
            )

        top_wallet_share = max(accum_owners.values()) / max(1.0, retained_net_usd)
        if top_wallet_share > self._cfg.stealth_max_single_wallet_share:
            return CoiledTapeResult(
                False,
                "single_whale_concentration",
                accum_wallets=len(accum_owners),
                retention_ratio=retention_ratio,
                top_wallet_share=top_wallet_share,
            )

        wallet_buy_totals = [bought_by_owner[w] for w in accum_owners]
        if len(wallet_buy_totals) >= 6:
            mean_clip = sum(wallet_buy_totals) / len(wallet_buy_totals)
            if mean_clip > 0.0:
                var_clip = (
                    sum((x - mean_clip) ** 2 for x in wallet_buy_totals)
                    / len(wallet_buy_totals)
                )
                cv = math.sqrt(var_clip) / mean_clip
                if cv < 0.10:
                    return CoiledTapeResult(
                        False,
                        "sybil_splitter_clips",
                        accum_wallets=len(accum_owners),
                        retention_ratio=retention_ratio,
                        top_wallet_share=top_wallet_share,
                    )

        active_buckets = len({int(ts // 300) for ts in buy_times})
        span_sec = (max(buy_times) - min(buy_times)) if len(buy_times) >= 2 else 0.0
        eff_1h = max(snap.num_organic_buyers_1h, snap.num_net_buyers_1h)
        eff_5m = max(snap.num_organic_buyers_5m, snap.num_net_buyers_5m)
        prior_55m_buyers = max(0, eff_1h - eff_5m)
        jup_proves_prior_cadence = (
            page_saturated
            and prior_55m_buy >= req_prior_buy
            and prior_55m_buyers >= 10
        )
        if (
            active_buckets < self._cfg.stealth_min_active_5m_buckets
            or span_sec < self._cfg.stealth_min_tape_span_seconds
        ) and not jup_proves_prior_cadence:
            return CoiledTapeResult(
                False,
                "single_spike_not_spaced_dca",
                accum_wallets=len(accum_owners),
                retention_ratio=retention_ratio,
                top_wallet_share=top_wallet_share,
                span_seconds=span_sec,
                active_5m_buckets=active_buckets,
            )

        eff_buckets = (
            max(active_buckets, self._cfg.stealth_min_active_5m_buckets + 1)
            if jup_proves_prior_cadence
            else active_buckets
        )
        return CoiledTapeResult(
            passed=True,
            reason="verified_stealth_accumulation",
            accum_wallets=len(accum_owners),
            retention_ratio=retention_ratio,
            top_wallet_share=top_wallet_share,
            span_seconds=span_sec,
            active_5m_buckets=eff_buckets,
        )

    def _passes_zero_cu_sniper_pregate(
        self,
        catalyst_echo: bool,
        snap: TokenSnapshot,
        is_armed_window: bool = False,
    ) -> bool:
        """
        Zero-CU pre-gate before spending 10-CU Birdeye `/defi/txs/token` swap-tape calls
        in Sniper Revival mode. Candidates that already fail MCap, holder breadth, top-holder
        concentration, net inflow, or buy-volume floors defer swap-tape polling at 0 CUs.
        """
        if not self._cfg.sniper_mode:
            return True
        regime_mc_mult = (
            self._regime_governor.mcap_cap_mult
            if self._regime_governor is not None
            else 1.0
        )
        base_max_mc = (
            self._cfg.sniper_max_mcap_catalyst_usd
            if catalyst_echo
            else self._cfg.sniper_max_mcap_organic_usd
        ) * regime_mc_mult
        max_mc = (
            max(base_max_mc, self._cfg.sniper_armed_max_mcap_usd * regime_mc_mult)
            if is_armed_window
            else base_max_mc
        )
        if snap.mcap > max_mc:
            return False
        req_holders = (
            self._cfg.sniper_min_holders_catalyst
            if catalyst_echo
            else self._cfg.sniper_min_holders_organic
        )
        if req_holders > 0 and snap.holder_count < req_holders:
            return False
        if snap.top_holders_pct > self._cfg.sniper_max_top_holders_pct:
            return False
        net_buy_5m = snap.buy_vol_5m - snap.sell_vol_5m
        req_inflow = (
            self._cfg.sniper_min_net_inflow_catalyst_usd
            if catalyst_echo
            else self._cfg.sniper_min_net_inflow_organic_usd
        )
        if net_buy_5m < req_inflow:
            return False
        req_buy = (
            self._cfg.sniper_min_buy_vol_catalyst_usd
            if catalyst_echo
            else self._cfg.sniper_min_buy_vol_organic_usd
        )
        if not is_armed_window and snap.mcap > self._cfg.sniper_mid_mcap_threshold_usd:
            req_buy = max(req_buy, self._cfg.sniper_mid_mcap_min_buy_vol_usd)
        stair_ok = (
            not catalyst_echo
            and (is_armed_window or snap.mcap <= self._cfg.sniper_zero_sell_max_mcap_usd)
            and snap.buy_skew_5m >= self._cfg.sniper_zero_sell_min_skew
            and net_buy_5m >= self._cfg.sniper_zero_sell_min_net_inflow_organic_usd
        )
        if snap.buy_vol_5m < req_buy and not stair_ok:
            return False
        return True

    async def enroll_candidate(
        self,
        snap: TokenSnapshot,
        age_minutes: float,
        source_tag: str = "screener",
        is_proactive_dormant: bool = False,
        is_coiled_candidate: bool = False,
        forced_keyword: str | None = None,
        forced_burst_count: int = 0,
        og_rank: int | None = None,
        pump_verified: bool = False,
        pump_verified_at_ts: float = 0.0,
        pump_ath_mcap: float = 0.0,
        now_ts: float | None = None,
    ) -> bool:
        now = now_ts if now_ts is not None else time.time()
        if not self._cfg.pump_verified_mode:
            pump_verified = False
            pump_verified_at_ts = 0.0
        else:
            stored_ver = self._store.get_pump_verified(snap.mint)
            if stored_ver is not None:
                pump_verified = True
                pump_verified_at_ts = max(pump_verified_at_ts, stored_ver[0])
                pump_ath_mcap = max(pump_ath_mcap, stored_ver[2])
        if (
            self._cfg.avoid_meteora
            and snap.is_meteora_launchpad
            and not self._cfg.meteora_quote_gate_enabled
        ):
            if snap.mint in self._ring:
                self._ring.pop(snap.mint, None)
                await self._store.remove_watched_candidate(snap.mint)
            return False
        if self._store.should_skip_fast(snap.mint, now):
            return False

        matched, kw, count = self._catalyst.match_candidate(snap.symbol, snap.name, now)
        if forced_keyword:
            matched = True
            kw = forced_keyword
            count = max(count, forced_burst_count)
        elif matched and self._cfg.sniper_mode:
            eff_og_rank = og_rank
            if eff_og_rank is None and snap.mint in self._ring:
                eff_og_rank = self._ring[snap.mint].og_rank
            eff_age_min = (
                self._ring[snap.mint].current_age_minutes(now)
                if snap.mint in self._ring
                else age_minutes
            )
            # Protect sub-14d unranked Organic revivals (e.g. CYBERLEEK 142m) from being
            # poisoned into `unranked_catalyst_not_ancient` when copycat slops copy their ticker!
            if eff_og_rank is None and eff_age_min < 14.0 * 1440.0:
                matched = False
                kw = None
                count = 0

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
            if is_coiled_candidate and not wc.coiled_candidate:
                wc.coiled_candidate = True
                changed = True
            if pump_verified:
                if not wc.pump_verified:
                    changed = True
                wc.pump_verified = True
                wc.pump_verified_at_ts = max(wc.pump_verified_at_ts, pump_verified_at_ts)
                wc.pump_ath_mcap = max(wc.pump_ath_mcap, pump_ath_mcap)
                wc.hot_until_ts = max(wc.hot_until_ts, now + 3600.0)
            if wc.initial_holders <= 0 and snap.holder_count > 0:
                wc.initial_holders = snap.holder_count
                changed = True
            if wc.initial_top_holders_pct <= 0.0 and snap.top_holders_pct > 0.0:
                wc.initial_top_holders_pct = snap.top_holders_pct
                changed = True
            new_peak = max(wc.observed_peak_mcap, snap.mcap, pump_ath_mcap)
            if new_peak > wc.observed_peak_mcap:
                wc.observed_peak_mcap = new_peak
                changed = True
            if og_rank is not None and (wc.og_rank is None or og_rank < wc.og_rank):
                wc.og_rank = og_rank
                changed = True
            if snap.vol_5m >= 25.0:
                wc.hot_until_ts = max(wc.hot_until_ts, now + self._cfg.watch_hot_window_seconds)
                changed = True
            elif matched:
                wc.hot_until_ts = max(wc.hot_until_ts, now + self._cfg.watch_proactive_idle_hot_seconds)
                changed = True
            wc.expires_at = max(wc.expires_at, now + ttl)
            wc.last_snapshot = snap
            wc.peak_organic_buyers = max(wc.peak_organic_buyers, snap.num_organic_buyers_5m)
            if changed:
                await self._store.upsert_watched_candidate(wc)
            await self._evaluate_ignition(wc, snap, now)
            return True

        # Lazy 0-CU enrollment:
        # 1) Proactive dormant OGs defer Birdeye swap-tape verification until human buyers bid.
        # 2) Coiled absorption candidates defer swap-tape retention audit until breakout ignition.
        # 3) Sub-Stage-1 scout pokes (`buy_vol_5m < $250/$300`) where Jupiter's rolling buckets
        #    ALREADY prove $0 prior volume (`prior_55m <= $5` and `prior_23h <= $5` for >=24h)
        #    latch `silence_verified = True` at 0 Birdeye `txs` CUs immediately!
        last_tape_ts = 0.0
        coiled_flag = bool(
            (not self._cfg.revival_mode)
            or (is_coiled_candidate and (self._cfg.coiled_mode or self._cfg.stealth_mode))
        )
        req_stage1_buy = (
            self._cfg.min_buy_volume_with_catalyst_usd
            if matched
            else self._cfg.min_buy_volume_5m_usd
        )
        tape_silence_min_buy = (
            max(req_stage1_buy, self._cfg.sniper_tape_buyer_min_buy_vol_usd)
            if self._cfg.sniper_mode
            else req_stage1_buy
        )
        prior_55m_enr = max(0.0, snap.vol_1h - snap.vol_5m)
        prior_23h_enr = max(0.0, snap.vol_24h - snap.vol_1h)
        is_multi_wave_enr = (
            age_minutes >= 1440.0 and prior_23h_enr > self._cfg.older_prior_day_max_vol_usd
        )
        jup_zero_prior = prior_55m_enr <= self._cfg.min_meaningful_swap_usd and (
            age_minutes < 1440.0
            or is_multi_wave_enr
            or prior_23h_enr <= self._cfg.min_meaningful_swap_usd
        )
        inferred_sil = (
            55.0
            if (age_minutes < 1440.0 or is_multi_wave_enr)
            else min(age_minutes, 1380.0)
        )
        req_sil_enr = _required_silence_minutes(
            age_minutes, self._cfg, matched, is_multi_wave_enr
        )

        sniper_enr_ok = self._passes_zero_cu_sniper_pregate(
            matched, snap, is_armed_window=False
        )
        audit_ignition_wallets: list[str] = []
        audit_alpha_hits: int = 0
        audit_alpha_wallets: list[str] = []
        if pump_verified:
            if snap.vol_24h == 0.0:
                silence_min = min(age_minutes, 1440.0)
            elif snap.vol_6h == 0.0:
                silence_min = min(age_minutes, 360.0)
            elif snap.vol_1h == 0.0:
                silence_min = min(age_minutes, 60.0)
            else:
                silence_min = min(age_minutes, 30.0)
            tape_buyers = 0
            silence_verified = True
        elif is_proactive_dormant:
            if snap.vol_24h == 0.0:
                silence_min = min(age_minutes, 1440.0)
            elif snap.vol_6h == 0.0:
                silence_min = min(age_minutes, 360.0)
            elif snap.vol_1h == 0.0:
                silence_min = min(age_minutes, 60.0)
            else:
                silence_min = min(age_minutes, 30.0)
            tape_buyers = 0
            silence_verified = False
        elif coiled_flag:
            silence_min = 0.0
            tape_buyers = 0
            silence_verified = False
        elif (
            snap.buy_vol_5m < tape_silence_min_buy or not sniper_enr_ok
        ) and jup_zero_prior and inferred_sil >= req_sil_enr:
            silence_min = inferred_sil
            tape_buyers = 0
            silence_verified = True
        elif self._cfg.sniper_mode and (
            snap.buy_vol_5m < tape_silence_min_buy or not sniper_enr_ok
        ):
            silence_min = 0.0
            tape_buyers = 0
            silence_verified = False
            if (
                (self._cfg.coiled_mode or self._cfg.stealth_mode)
                and not matched
                and evaluate_coiled_prefilter(snap, self._cfg, age_minutes).passed
            ):
                coiled_flag = True
        else:
            audit = await self.verify_silence_for_snapshot(
                snap, age_minutes, now, catalyst_echo=matched
            )
            if not audit.passed:
                # Rescue spaced-clip DCA/TWAP accumulators (`silence_gap_too_short`) into the
                # coiled watchlist instead of banning them for 20m in `rejected_mints`!
                if (
                    (self._cfg.coiled_mode or self._cfg.stealth_mode)
                    and not matched
                    and evaluate_coiled_prefilter(snap, self._cfg, age_minutes).passed
                ):
                    coiled_flag = True
                    silence_min = audit.silence_minutes
                    tape_buyers = audit.wakeup_unique_buyers
                    silence_verified = False
                else:
                    await self._store.record_rejected(
                        snap.mint, audit.reason, ttl_seconds=1200.0, now_ts=now
                    )
                    return False
            else:
                silence_min = audit.silence_minutes
                tape_buyers = audit.wakeup_unique_buyers
                silence_verified = True
                audit_ignition_wallets = list(audit.wakeup_ignition_wallets)
                audit_alpha_hits = audit.wakeup_alpha_hits
                audit_alpha_wallets = list(audit.wakeup_alpha_wallets)
                if not audit.used_rpc_fallback and audit.reason != "inferred_jupiter_zero_prior_vol":
                    last_tape_ts = now

        # Enforce total 48h ring capacity by evicting oldest idle $0-vol Warm candidate first
        if len(self._ring) >= self._cfg.watch_max_candidates:
            victim = min(
                self._ring.values(),
                key=lambda c: (
                    1 if c.armed_at_ts > 0.0 else 0,
                    1 if c.is_hot(now) else 0,
                    1 if (c.last_snapshot is not None and c.last_snapshot.vol_5m > 0.0) else 0,
                    1 if (c.catalyst_echo and (c.og_rank or 99) <= 8) else 0,
                    c.expires_at,
                ),
            )
            if victim.armed_at_ts > 0.0:
                self._disarm_candidate(victim)
            self._ring.pop(victim.mint, None)
            await self._store.remove_watched_candidate(victim.mint)

        baseline_mcap = snap.mcap
        if not is_proactive_dormant and snap.price_change_5m > (2.0 if coiled_flag else 5.0):
            baseline_mcap = snap.mcap / (1.0 + snap.price_change_5m / 100.0)

        initial_hot_sec = (
            3600.0
            if pump_verified
            else (
                self._cfg.watch_proactive_idle_hot_seconds
                if ((is_proactive_dormant or coiled_flag) and snap.vol_5m < 25.0)
                else self._cfg.watch_hot_window_seconds
            )
        )

        wc = WatchedCandidate(
            mint=snap.mint,
            symbol=snap.symbol,
            name=snap.name,
            created_at_ts=snap.created_at_ts,
            age_minutes=age_minutes,
            enrolled_at=now,
            expires_at=now + ttl,
            hot_until_ts=now + initial_hot_sec,
            entry_mcap=max(1.0, baseline_mcap),
            silence_minutes=silence_min,
            tape_unique_buyers=tape_buyers,
            catalyst_echo=matched,
            matched_keyword=kw,
            catalyst_mint_count=count,
            source_tag=source_tag,
            og_rank=og_rank,
            peak_organic_buyers=snap.num_organic_buyers_5m,
            silence_verified=silence_verified,
            coiled_candidate=coiled_flag,
            accum_verified=False,
            initial_holders=snap.holder_count,
            initial_top_holders_pct=snap.top_holders_pct,
            observed_peak_mcap=max(snap.mcap, pump_ath_mcap),
            pump_verified=pump_verified,
            pump_verified_at_ts=pump_verified_at_ts,
            pump_ath_mcap=pump_ath_mcap,
            alpha_wallet_hits=audit_alpha_hits,
            ignition_wallets=audit_ignition_wallets,
            last_tape_check_ts=last_tape_ts,
            last_snapshot=snap,
        )
        if audit_alpha_wallets:
            self._merge_alpha_wallets(wc, audit_alpha_wallets)
        self._ring[snap.mint] = wc
        await self._store.upsert_watched_candidate(wc)

        rank_str = f" | og=#{og_rank}" if og_rank is not None else ""
        lane_str = (
            " | lane=verified"
            if pump_verified
            else (" | lane=coiled" if coiled_flag else "")
        )
        logger.info(
            "WATCHING %s (%s) | mc=$%.0f | age=%.0fm | flatline=%.0fm | catalyst=%s%s%s",
            wc.symbol,
            wc.mint,
            snap.mcap,
            age_minutes,
            silence_min,
            kw or "none",
            rank_str,
            lane_str,
        )

        # Evaluate immediately in case snapshot already satisfies full ignition
        await self._evaluate_ignition(wc, snap, now)
        return True

    async def enroll_alpha_stream_candidate(
        self,
        snap: TokenSnapshot,
        age_minutes: float,
        alpha_wallet: str,
        *,
        is_new_wallet: bool = True,
        now_ts: float | None = None,
    ) -> WatchedCandidate | None:
        """
        Zero-Birdeye-CU Hot Watchlist enrollment/promotion triggered by a live
        Alchemy WSS alpha-wallet buy (>= alpha_stream_min_buy_sol).
        Promotes directly into the 3s Hot Tier (`hot_until_ts = now + watch_hot_window_seconds`),
        increments `wc.alpha_wallet_hits`, and records `alpha_wallet` in `wc.ignition_wallets`.
        """
        now = now_ts if now_ts is not None else time.time()
        if (
            self._cfg.avoid_meteora
            and snap.is_meteora_launchpad
            and not self._cfg.meteora_quote_gate_enabled
        ):
            return None
        if self._store.should_skip_fast(snap.mint, now):
            return None

        clean_wallet = (alpha_wallet or "").strip()
        hot_until = now + self._cfg.watch_hot_window_seconds
        ttl = self._cfg.watch_ttl_seconds

        if snap.mint in self._ring:
            wc = self._ring[snap.mint]
            if is_new_wallet:
                wc.alpha_wallet_hits += 1
            if clean_wallet:
                merged = [clean_wallet] + [
                    w for w in wc.ignition_wallets if w != clean_wallet
                ]
                wc.ignition_wallets = merged[:5]
                self._merge_alpha_wallets(wc, [clean_wallet])
            wc.hot_until_ts = max(wc.hot_until_ts, hot_until)
            wc.expires_at = max(wc.expires_at, now + ttl)
            wc.observed_peak_mcap = max(wc.observed_peak_mcap, snap.mcap)
            wc.last_snapshot = snap
            await self._store.upsert_watched_candidate(wc)
            return wc

        if len(self._ring) >= self._cfg.watch_max_candidates:
            victim = min(
                self._ring.values(),
                key=lambda c: (
                    1 if c.armed_at_ts > 0.0 else 0,
                    1 if c.is_hot(now) else 0,
                    1 if (c.last_snapshot is not None and c.last_snapshot.vol_5m > 0.0) else 0,
                    1 if (c.catalyst_echo and (c.og_rank or 99) <= 8) else 0,
                    c.expires_at,
                ),
            )
            if victim.armed_at_ts > 0.0:
                self._disarm_candidate(victim)
            self._ring.pop(victim.mint, None)
            await self._store.remove_watched_candidate(victim.mint)

        if snap.vol_24h == 0.0:
            silence_min = min(age_minutes, 1440.0)
        elif snap.vol_6h == 0.0:
            silence_min = min(age_minutes, 360.0)
        elif snap.vol_1h == 0.0:
            silence_min = min(age_minutes, 60.0)
        else:
            silence_min = min(age_minutes, 30.0)

        coiled_flag = bool(
            (not self._cfg.revival_mode)
            or (
                (self._cfg.coiled_mode or self._cfg.stealth_mode)
                and evaluate_coiled_prefilter(snap, self._cfg, age_minutes).passed
            )
        )
        wc = WatchedCandidate(
            mint=snap.mint,
            symbol=snap.symbol,
            name=snap.name,
            created_at_ts=snap.created_at_ts,
            age_minutes=age_minutes,
            enrolled_at=now,
            expires_at=now + ttl,
            hot_until_ts=hot_until,
            entry_mcap=max(1.0, snap.mcap),
            silence_minutes=silence_min,
            source_tag="alpha_stream",
            peak_organic_buyers=snap.num_organic_buyers_5m,
            silence_verified=False,
            coiled_candidate=coiled_flag,
            initial_holders=snap.holder_count,
            initial_top_holders_pct=snap.top_holders_pct,
            observed_peak_mcap=snap.mcap,
            alpha_wallet_hits=1 if is_new_wallet else 0,
            ignition_wallets=[clean_wallet] if clean_wallet else [],
            last_snapshot=snap,
        )
        if clean_wallet:
            self._merge_alpha_wallets(wc, [clean_wallet])
        self._ring[snap.mint] = wc
        await self._store.upsert_watched_candidate(wc)
        logger.info(
            "ALPHA HOT WATCH %s (%s) | mc=$%.0f | age=%.0fm | alpha_hits=%d",
            wc.symbol,
            wc.mint,
            snap.mcap,
            age_minutes,
            wc.alpha_wallet_hits,
        )
        return wc

    async def poll_once(self, now_ts: float | None = None) -> int:
        """
        Polls Hot Tier candidates every 3s and Warm Tier candidates every 30s
        using batched 100-mint Jupiter lookups (0 Birdeye CUs).
        Candidates remain in the DB-backed watchlist until their full 48h TTL expires.
        """
        now = now_ts if now_ts is not None else time.time()
        expired = [
            m
            for m, wc in self._ring.items()
            if wc.expires_at <= now
            or (
                self._store.is_on_cooldown(m, now)
                and self._store.cooldown_until(m) >= wc.expires_at
            )
        ]
        for m in expired:
            wc_exp = self._ring.pop(m, None)
            if wc_exp is not None and wc_exp.armed_at_ts > 0.0:
                self._disarm_candidate(wc_exp)
            await self._store.remove_watched_candidate(m)

        if not self._ring:
            return 0

        all_hot = [
            wc
            for wc in self._ring.values()
            if wc.is_hot(now)
            and not self._store.is_on_cooldown(wc.mint, now)
            and not self._store.is_rejected(wc.mint, now)
        ]
        if len(all_hot) > self._cfg.watch_hot_max_candidates:
            # Strictly prioritize armed candidates first, then candidates with live 5m volume (>= $25)
            # so $0-volume proactive OGs can NEVER crowd an actively trading/armed token out of 3s polling!
            all_hot.sort(
                key=lambda c: (
                    1 if c.armed_at_ts > 0.0 else 0,
                    1 if (c.last_snapshot is not None and c.last_snapshot.vol_5m >= 25.0) else 0,
                    1 if c.catalyst_echo else 0,
                    c.hot_until_ts,
                ),
                reverse=True,
            )
            hot_set = {c.mint for c in all_hot[: self._cfg.watch_hot_max_candidates]}
        else:
            hot_set = {c.mint for c in all_hot}

        warm_mints = [m for m in self._ring if m not in hot_set]
        due_warm_mints: list[str] = []
        if warm_mints:
            num_shards = max(
                1,
                round(
                    self._cfg.watch_warm_poll_interval_sec
                    / max(0.5, self._cfg.watch_poll_interval_sec)
                ),
            )
            if len(self._warm_shard_last_ts) != num_shards:
                step = self._cfg.watch_warm_poll_interval_sec / num_shards
                self._warm_shard_last_ts = [
                    now - self._cfg.watch_warm_poll_interval_sec + idx * step
                    for idx in range(num_shards)
                ]
            for idx, m in enumerate(warm_mints):
                s_idx = idx % num_shards
                if (now - self._warm_shard_last_ts[s_idx]) >= self._cfg.watch_warm_poll_interval_sec:
                    due_warm_mints.append(m)
            for s_idx in range(num_shards):
                if (now - self._warm_shard_last_ts[s_idx]) >= self._cfg.watch_warm_poll_interval_sec:
                    self._warm_shard_last_ts[s_idx] = now

        mints_to_poll = list(hot_set) + due_warm_mints
        if not mints_to_poll:
            return 0

        snapshots = await self._jupiter.get_by_mints(mints_to_poll)

        # Pre-update last_snapshot across the entire batch FIRST so cross-OG volume dominance
        # always compares fresh same-tick snapshots regardless of set/dict iteration order.
        for mint in mints_to_poll:
            wc_pre = self._ring.get(mint)
            snap_pre = snapshots.get(mint)
            if wc_pre is not None and snap_pre is not None:
                wc_pre.last_snapshot = snap_pre

        alerts_fired = 0
        for mint in mints_to_poll:
            wc = self._ring.get(mint)
            if wc is None:
                continue
            snap = snapshots.get(mint)
            if snap is None:
                continue

            if (
                self._cfg.avoid_meteora
                and snap.is_meteora_launchpad
                and not self._cfg.meteora_quote_gate_enabled
            ):
                if wc.armed_at_ts > 0.0:
                    self._disarm_candidate(wc)
                self._ring.pop(mint, None)
                await self._store.remove_watched_candidate(mint)
                continue

            # Prune permanently escaped runners (> $35k curve / > $310k graduated coiled) and >=3h zero-trade dead watches
            if wc.armed_at_ts == 0.0:
                evict_mc = (
                    self._cfg.coiled_watch_evict_mcap_usd
                    if (
                        (self._cfg.coiled_mode or self._cfg.stealth_mode)
                        and (wc.coiled_candidate or snap.is_graduated_amm)
                    )
                    else self._cfg.watch_evict_mcap_usd
                )
                if wc.pump_verified and self._cfg.pump_verified_mode:
                    evict_mc = max(evict_mc, self._cfg.pump_verified_armed_max_mcap_usd * 1.6)
                if (
                    evict_mc > 0.0
                    and snap.mcap >= evict_mc
                    and (snap.liquidity >= 4000.0 or bool(snap.graduated_pool))
                ):
                    self._ring.pop(mint, None)
                    await self._store.remove_watched_candidate(mint)
                    continue
                if (
                    not (wc.pump_verified and self._cfg.pump_verified_mode)
                    and self._cfg.watch_idle_zero_vol_ttl_seconds > 0.0
                    and (now - wc.enrolled_at) >= self._cfg.watch_idle_zero_vol_ttl_seconds
                    and snap.vol_5m == 0.0
                    and snap.vol_1h == 0.0
                    and snap.vol_6h == 0.0
                ):
                    self._ring.pop(mint, None)
                    await self._store.remove_watched_candidate(mint)
                    continue

            on_cooldown = self._store.is_on_cooldown(mint, now) or self._store.is_rejected(
                mint, now
            )
            promoted = False
            if wc.initial_holders <= 0 and snap.holder_count > 0:
                wc.initial_holders = snap.holder_count
                promoted = True
            if wc.initial_top_holders_pct <= 0.0 and snap.top_holders_pct > 0.0:
                wc.initial_top_holders_pct = snap.top_holders_pct
                promoted = True
            if snap.mcap > wc.observed_peak_mcap:
                wc.observed_peak_mcap = snap.mcap
            if (
                (self._cfg.coiled_mode or self._cfg.stealth_mode)
                and not wc.coiled_candidate
                and (
                    not self._cfg.revival_mode
                    or snap.mcap > self._cfg.ingest_max_market_cap_usd
                    or snap.is_graduated_amm
                )
                and not wc.source_tag.startswith(("catalyst:", "runner_og:"))
                and evaluate_coiled_prefilter(snap, self._cfg, wc.current_age_minutes(now)).passed
            ):
                wc.coiled_candidate = True
                promoted = True

            # Refresh catalyst match in case slop bots reacted AFTER wakeup started or hours later,
            # while protecting <14d unranked Organic revivals (e.g. CYBERLEEK) from copycat poisoning!
            can_match_catalyst = (
                self._cfg.revival_mode
                and (
                    not self._cfg.sniper_mode
                    or wc.og_rank is not None
                    or wc.current_age_minutes(now) >= 14.0 * 1440.0
                )
            )
            if not wc.catalyst_echo and not wc.coiled_candidate and can_match_catalyst:
                matched, kw, count = self._catalyst.match_candidate(snap.symbol, snap.name, now)
                if matched:
                    wc.catalyst_echo = True
                    wc.matched_keyword = kw
                    wc.catalyst_mint_count = count
                    if not on_cooldown:
                        hot_dur = (
                            self._cfg.watch_hot_window_seconds
                            if snap.vol_5m >= 25.0
                            else self._cfg.watch_proactive_idle_hot_seconds
                        )
                        wc.hot_until_ts = max(wc.hot_until_ts, now + hot_dur)
                    promoted = True

            # Auto-promote Warm candidate to 3s Hot Tier on any wakeup / coiled trade,
            # AND continuously extend Hot lease while an already-Hot candidate stays active!
            hot_mc_cap = (
                self._cfg.coiled_ingest_max_mcap_usd
                if ((self._cfg.coiled_mode or self._cfg.stealth_mode) and wc.coiled_candidate)
                else self._cfg.ingest_max_market_cap_usd
            )
            if wc.pump_verified and self._cfg.pump_verified_mode:
                hot_mc_cap = max(hot_mc_cap, self._cfg.pump_verified_armed_max_mcap_usd)
            hot_vol_floor = (
                max(25.0, 0.004 * snap.mcap) if wc.coiled_candidate else 25.0
            )
            if (
                not on_cooldown
                and snap.vol_5m >= hot_vol_floor
                and snap.mcap <= hot_mc_cap
            ):
                if mint not in hot_set:
                    wc.hot_until_ts = now + self._cfg.watch_hot_window_seconds
                    promoted = True
                    logger.info(
                        "PROMOTED TO HOT %s (%s) | mc=$%.0f | vol5m=$%.0f",
                        wc.symbol,
                        wc.mint,
                        snap.mcap,
                        snap.vol_5m,
                    )
                else:
                    wc.hot_until_ts = max(wc.hot_until_ts, now + 180.0)

            # Reset stale tape buyers when idle, prevent 48h SOL/USD drift from distorting entry_mcap,
            # and ratchet entry_mcap down to quiet consolidation troughs (vol_5m < $50) so tokens like
            # Huang ($20.5k -> $5.5k dormant -> $8.8k +59% 7.57x revival) aren't falsely flagged as
            # `underwater_dead_cat` against a multi-hour-old peak while active dumps stay blocked!
            if snap.vol_5m == 0.0:
                wc.tape_unique_buyers = 0
                if (
                    snap.vol_1h == 0.0
                    and self._cfg.min_market_cap_usd <= snap.mcap <= self._cfg.ingest_max_market_cap_usd
                ):
                    if abs(snap.mcap - wc.entry_mcap) >= wc.entry_mcap * 0.05:
                        promoted = True
                    wc.entry_mcap = snap.mcap
                elif (
                    wc.armed_at_ts == 0.0
                    and self._cfg.min_market_cap_usd <= snap.mcap < wc.entry_mcap
                ):
                    if snap.mcap <= wc.entry_mcap * 0.95:
                        promoted = True
                    wc.entry_mcap = snap.mcap
            elif (
                wc.armed_at_ts == 0.0
                and snap.vol_5m < 50.0
                and self._cfg.min_market_cap_usd <= snap.mcap < wc.entry_mcap
            ):
                if snap.mcap <= wc.entry_mcap * 0.95:
                    promoted = True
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
        if self._store.is_on_cooldown(wc.mint, now_ts) or self._store.is_rejected(wc.mint, now_ts):
            return False

        if wc.armed_at_ts > 0.0 and wc.armed_lane == "pump_verified":
            if not (self._cfg.pump_verified_mode and self._cfg.pump_verified_stage2_enabled):
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
            else:
                return await self._evaluate_pump_verified(wc, snap, now_ts)

        if wc.armed_at_ts > 0.0 and wc.armed_lane == "coiled_breakout":
            return await self._evaluate_coiled_breakout(wc, snap, now_ts)

        if wc.armed_at_ts > 0.0 and wc.armed_lane == "stealth_accum":
            return await self._evaluate_stealth_accumulation(wc, snap, now_ts)

        if (
            self._cfg.pump_verified_mode
            and self._cfg.pump_verified_stage2_enabled
            and wc.armed_at_ts == 0.0
        ):
            if not wc.pump_verified:
                stored_ver = self._store.get_pump_verified(wc.mint)
                if stored_ver is not None:
                    wc.pump_verified = True
                    wc.pump_verified_at_ts = max(wc.pump_verified_at_ts, stored_ver[0])
                    wc.pump_ath_mcap = max(wc.pump_ath_mcap, stored_ver[2])
                    await self._store.upsert_watched_candidate(wc)
                elif (
                    self._pump_v3 is not None
                    and snap.vol_5m >= 250.0
                    and snap.mcap <= self._cfg.pump_verified_max_mcap_usd
                ):
                    coin = await self._pump_v3.get_coin_v3(wc.mint, now_ts=now_ts)
                    if coin is not None and coin.verified and not coin.is_banned:
                        wc.pump_verified = True
                        wc.pump_verified_at_ts = coin.verified_updated_at_ts
                        wc.pump_ath_mcap = coin.pump_ath_mcap
                        wc.hot_until_ts = max(wc.hot_until_ts, now_ts + 3600.0)
                        await self._store.upsert_watched_candidate(wc)
                        await self.maybe_dispatch_verified_info(
                            snap=snap,
                            coin=coin,
                            age_minutes=wc.current_age_minutes(now_ts),
                            now_ts=now_ts,
                        )

            if wc.pump_verified:
                if await self._evaluate_pump_verified(wc, snap, now_ts):
                    return True
                if wc.armed_at_ts > 0.0:
                    return False

        if not self._cfg.revival_mode:
            if await self._evaluate_coiled_breakout(wc, snap, now_ts):
                return True
            if wc.armed_at_ts > 0.0:
                return False
            return await self._evaluate_stealth_accumulation(wc, snap, now_ts)

        if wc.armed_at_ts == 0.0 and (self._cfg.coiled_mode or self._cfg.stealth_mode):
            if snap.mcap > self._cfg.alert_max_market_cap_usd:
                if await self._evaluate_coiled_breakout(wc, snap, now_ts):
                    return True
                if wc.armed_at_ts > 0.0:
                    return False
                return await self._evaluate_stealth_accumulation(wc, snap, now_ts)

            prior_55m_ign = max(0.0, snap.vol_1h - snap.vol_5m)
            is_revival_burst = (
                prior_55m_ign <= self._cfg.same_day_prior_hour_max_vol_usd
                or (snap.vol_5m / (snap.vol_1h + 1.0)) >= 0.70
            )
            has_23h_deep_sleep = (
                wc.current_age_minutes(now_ts) >= 1440.0
                and snap.vol_24h > 0.0
                and max(0.0, snap.vol_24h - snap.vol_1h) <= self._cfg.older_prior_day_max_vol_usd
            )
            if wc.coiled_candidate and not wc.silence_verified and not is_revival_burst:
                if await self._evaluate_coiled_breakout(wc, snap, now_ts):
                    return True
                if wc.armed_at_ts > 0.0:
                    return False
                if await self._evaluate_stealth_accumulation(wc, snap, now_ts):
                    return True
                if wc.armed_at_ts > 0.0 or not has_23h_deep_sleep:
                    return False
                # Multi-day 23h deep-sleep revivals that acquired `coiled_candidate=True` on early
                # scout buys still fall through to `_evaluate_revival_lane`!

        revival_fired = await self._evaluate_revival_lane(wc, snap, now_ts)
        if revival_fired or wc.armed_at_ts > 0.0:
            return revival_fired

        # Fallback: if a sub-$25k Organic watch did not fire on pure flatline revival because
        # prior-55m absorption volume was present (`vol_1h - vol_5m >= $350`), check Coiled & Stealth!
        if (
            (self._cfg.coiled_mode or self._cfg.stealth_mode)
            and not wc.source_tag.startswith(("catalyst:", "runner_og:"))
            and snap.buy_vol_1h >= self._cfg.coiled_prefilter_min_buy_vol_1h_usd
            and max(0.0, snap.vol_1h - snap.vol_5m) >= self._cfg.coiled_min_prior_55m_vol_usd
        ):
            if await self._evaluate_coiled_breakout(wc, snap, now_ts):
                return True
            if wc.armed_at_ts > 0.0:
                return False
            return await self._evaluate_stealth_accumulation(wc, snap, now_ts)

        return False

    def _score_revival_snapshot(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        net_buy_5m: float,
        effective_buyers: int,
        expansion: float,
    ) -> RevivalScoreBreakdown:
        lane_max_mc = (
            self._cfg.sniper_max_mcap_catalyst_usd
            if wc.catalyst_echo
            else self._cfg.sniper_max_mcap_organic_usd
        )
        return compute_revival_score(
            silence_minutes=wc.silence_minutes,
            organic_buyers_5m=effective_buyers,
            buy_skew_5m=snap.buy_skew_5m,
            catalyst_echo=wc.catalyst_echo,
            mcap_usd=snap.mcap,
            net_buy_5m_usd=net_buy_5m,
            og_rank=wc.og_rank,
            holder_count=snap.holder_count,
            price_change_5m=snap.price_change_5m,
            price_change_1h=snap.price_change_1h,
            watch_expansion=expansion,
            lane_max_mcap_usd=lane_max_mc,
            median_buyer_sol=wc.median_buyer_sol,
            terminal_diversity=wc.terminal_diversity,
            alpha_wallet_hits=wc.alpha_wallet_hits,
            paid_cto_fresh=wc.paid_cto_fresh,
        )

    def _maybe_reanchor_consolidated_base(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        now_ts: float,
        max_lane_mcap: float,
    ) -> bool:
        """
        Re-anchors `wc.entry_mcap` upward when a long-watched candidate (>=60m on watch)
        builds a genuinely compressed 55m horizontal shelf (`-8% <= pre_55m <= +18%`)
        above its original enrollment floor, preventing ancient enrollment lows from
        permanently flagging legitimate multi-hour second waves as overextended while
        keeping <60m stair-steps and vertical blowoffs blocked.
        """
        if (
            wc.armed_at_ts > 0.0
            or snap.price_change_5m <= 0.0
            or (now_ts - wc.enrolled_at) < self._cfg.watch_reanchor_min_age_sec
        ):
            return False
        pre_55m = compute_pre_pop_55m_change_pct(
            snap.price_change_1h, snap.price_change_5m
        )
        if not (
            self._cfg.watch_reanchor_min_pre55m_pct
            <= pre_55m
            <= self._cfg.watch_reanchor_max_pre55m_pct
        ):
            return False
        implied_box = max(
            self._cfg.min_market_cap_usd,
            snap.mcap / (1.0 + snap.price_change_5m / 100.0),
        )
        if implied_box <= max_lane_mcap and implied_box > wc.entry_mcap * 1.15:
            wc.entry_mcap = implied_box
            return True
        return False

    async def _evaluate_revival_lane(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:

        # Early disarm check for armed Sniper setups:
        #   - Before 45s elapsed: disarm immediately on >10% drop below armed_mcap or >15% rollover off armed_peak_mcap.
        #   - Once 45s elapsed: require >= 0.98x armed_mcap AND >= 0.92x armed_peak_mcap so fading setups
        #     and mid-hold spike-and-dumps are dropped and logged even if sells depressed buy_skew_5m.
        if self._cfg.sniper_mode and wc.armed_at_ts > 0.0:
            early_abort, _ = self._evaluate_live_armed_trades(wc, snap, now_ts)
            if early_abort:
                self._disarm_candidate(wc)
                wc.age_minutes = wc.current_age_minutes(now_ts)
                net_b = snap.buy_vol_5m - snap.sell_vol_5m
                eff_b = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
                exp_cur = snap.mcap / max(1.0, wc.entry_mcap)
                bd = self._score_revival_snapshot(wc, snap, net_b, eff_b, exp_cur)
                await self._record_shadow_suppression(
                    wc, snap, bd, eff_b, now_ts, "live_ignition_buyer_dump"
                )
                return False

            held_elapsed = now_ts - wc.armed_at_ts
            held_ready = held_elapsed >= self._cfg.sniper_confirm_hold_seconds
            min_hold_ratio = (
                self._cfg.sniper_confirm_hold_min_ratio if held_ready else 0.90
            )
            peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
            min_peak_ratio = (
                self._cfg.sniper_confirm_hold_min_peak_ratio if held_ready else 0.85
            )
            if (
                snap.mcap < wc.armed_mcap * min_hold_ratio
                or snap.mcap < peak_base * min_peak_ratio
            ):
                self._disarm_candidate(wc)
                if held_ready or snap.mcap < wc.entry_mcap:
                    wc.age_minutes = wc.current_age_minutes(now_ts)
                    net_b = snap.buy_vol_5m - snap.sell_vol_5m
                    eff_b = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
                    exp_cur = snap.mcap / max(1.0, wc.entry_mcap)
                    bd = self._score_revival_snapshot(wc, snap, net_b, eff_b, exp_cur)
                    await self._record_shadow_suppression(
                        wc, snap, bd, eff_b, now_ts, "failed_hold_confirmation"
                    )
                return False
            wc.armed_peak_mcap = max(peak_base, snap.mcap)

        is_armed_window = wc.armed_at_ts > 0.0 and (now_ts - wc.armed_at_ts) <= 180.0
        stage1_max_mc = (
            max(self._cfg.alert_max_market_cap_usd, self._cfg.sniper_armed_max_mcap_usd)
            if (self._cfg.sniper_mode and is_armed_window)
            else self._cfg.alert_max_market_cap_usd
        )
        if snap.mcap > stage1_max_mc or snap.mcap < self._cfg.min_market_cap_usd:
            return False

        req_buy_vol = (
            self._cfg.min_buy_volume_with_catalyst_usd
            if wc.catalyst_echo
            else self._cfg.min_buy_volume_5m_usd
        )
        if snap.buy_vol_5m < req_buy_vol:
            return False

        # If Jupiter's 1h bucket proves <= $5 volume in the prior 55m before this 5m wakeup,
        # re-anchor entry_mcap to the implied dormant trough even if Warm polling missed the quiet dip.
        if (
            not is_armed_window
            and snap.vol_1h > 0.0
            and (snap.vol_1h - snap.vol_5m) <= self._cfg.min_meaningful_swap_usd
            and snap.price_change_5m >= self._cfg.sniper_min_price_change_5m_pct
        ):
            implied_trough = max(
                self._cfg.min_market_cap_usd,
                snap.mcap / (1.0 + snap.price_change_5m / 100.0),
            )
            if implied_trough < wc.entry_mcap:
                wc.entry_mcap = implied_trough
        elif not is_armed_window and self._maybe_reanchor_consolidated_base(
            wc, snap, now_ts, stage1_max_mc
        ):
            await self._store.upsert_watched_candidate(wc)

        expansion = snap.mcap / max(1.0, wc.entry_mcap)
        if expansion < self._cfg.min_watch_mcap_expansion and snap.price_change_5m < 5.0:
            return False

        # Bonding-curve net-inflow breakout check: MEV/sniper scalpers flipping round-trips
        # add equal volume to both buy_vol_5m and sell_vol_5m, compressing gross skew to ~58-63%
        # even when +$400-$1,500 of net buy inflow is doubling/tripling the token!
        net_buy_5m = snap.buy_vol_5m - snap.sell_vol_5m
        req_net_inflow = (
            self._cfg.min_net_inflow_with_catalyst_usd
            if wc.catalyst_echo
            else self._cfg.min_net_inflow_5m_usd
        )
        is_net_inflow_breakout = (
            net_buy_5m >= req_net_inflow
            and (expansion >= 1.20 or snap.price_change_5m >= 18.0)
            and snap.price_change_1h > -15.0
        )
        min_skew = (
            self._cfg.min_net_inflow_buy_skew
            if is_net_inflow_breakout
            else self._cfg.min_buy_skew
        )
        if snap.buy_skew_5m < min_skew:
            return False

        req_buyers = (
            self._cfg.min_organic_buyers_with_catalyst
            if wc.catalyst_echo
            else self._cfg.min_organic_buyers
        )
        regime_buyer_delta = (
            self._regime_governor.buyer_floor_delta
            if self._regime_governor is not None
            else 0
        )
        target_buyers = (
            (
                (
                    self._cfg.sniper_min_buyers_catalyst
                    if wc.catalyst_echo
                    else self._cfg.sniper_min_buyers_organic
                )
                + regime_buyer_delta
            )
            if self._cfg.sniper_mode
            else req_buyers
        )
        desired_buyers = target_buyers
        if self._cfg.sniper_mode:
            if snap.mcap > self._cfg.sniper_mid_mcap_threshold_usd:
                is_mid_conviction = (
                    not wc.catalyst_echo
                    and snap.mcap <= self._cfg.sniper_mid_conviction_max_mcap_usd
                    and net_buy_5m >= self._cfg.sniper_mid_conviction_min_net_usd
                    and snap.buy_skew_5m >= self._cfg.sniper_mid_conviction_min_skew
                )
                if not is_mid_conviction:
                    desired_buyers = max(desired_buyers, self._cfg.sniper_mid_mcap_min_buyers)
            if snap.buy_skew_5m < self._cfg.sniper_min_buy_skew:
                if net_buy_5m >= self._cfg.sniper_stampede_min_net_inflow_usd:
                    desired_buyers = max(desired_buyers, self._cfg.sniper_stampede_min_net_buyers)
                elif (
                    snap.buy_vol_5m >= self._cfg.sniper_stampede_high_vol_usd
                    and net_buy_5m >= self._cfg.sniper_stampede_high_vol_min_net_usd
                ):
                    desired_buyers = max(
                        desired_buyers, self._cfg.sniper_stampede_high_vol_min_buyers
                    )
        wallet_tape_unavailable = not self._birdeye.enabled
        sniper_pregate_ok = self._passes_zero_cu_sniper_pregate(
            wc.catalyst_echo, snap, is_armed_window=is_armed_window
        )

        # Case A: Candidate was lazily enrolled at 0 CUs (`silence_verified == False`)
        # -> verify flatline silence on its first real wakeup (>= $600 & passing 0-CU Sniper gates), then latch `silence_verified = True`.
        if not wc.silence_verified:
            if self._cfg.sniper_mode and (
                snap.buy_vol_5m < self._cfg.sniper_tape_buyer_min_buy_vol_usd
                or not sniper_pregate_ok
            ):
                age_now_q = wc.current_age_minutes(now_ts)
                p55 = max(0.0, snap.vol_1h - snap.vol_5m)
                p23 = max(0.0, snap.vol_24h - snap.vol_1h)
                mw = age_now_q >= 1440.0 and p23 > self._cfg.older_prior_day_max_vol_usd
                jup_quiet = p55 <= self._cfg.min_meaningful_swap_usd and (
                    age_now_q < 1440.0 or mw or p23 <= self._cfg.min_meaningful_swap_usd
                )
                inf_sil = 55.0 if (age_now_q < 1440.0 or mw) else min(age_now_q, 1380.0)
                req_sil_q = _required_silence_minutes(
                    age_now_q, self._cfg, wc.catalyst_echo, mw
                )
                if jup_quiet and inf_sil >= req_sil_q:
                    wc.silence_verified = True
                    wc.silence_minutes = inf_sil
                    wallet_tape_unavailable = True
                    await self._store.upsert_watched_candidate(wc)
                else:
                    return False
            elif self._birdeye.enabled or self._rpc.enabled:
                if (now_ts - wc.last_tape_check_ts) < 15.0:
                    return False
                age_now = wc.current_age_minutes(now_ts)
                audit = await self.verify_silence_for_snapshot(
                    snap, age_now, now_ts, catalyst_echo=wc.catalyst_echo
                )
                wc.last_tape_check_ts = now_ts
                if not audit.passed:
                    return False
                if audit.used_rpc_fallback or audit.reason == "inferred_jupiter_zero_prior_vol":
                    wallet_tape_unavailable = True
                wc.silence_verified = True
                wc.silence_minutes = audit.silence_minutes
                wc.tape_unique_buyers = max(wc.tape_unique_buyers, audit.wakeup_unique_buyers)
                if audit.wakeup_ignition_wallets:
                    wc.ignition_wallets = list(audit.wakeup_ignition_wallets)
                if audit.wakeup_alpha_hits > 0:
                    wc.alpha_wallet_hits = max(wc.alpha_wallet_hits, audit.wakeup_alpha_hits)
                if audit.wakeup_alpha_wallets:
                    self._merge_alpha_wallets(wc, audit.wakeup_alpha_wallets)
                await self._store.upsert_watched_candidate(wc)
            else:
                wc.silence_verified = True

        # Case B: Silence was ALREADY verified (`silence_verified == True`), but Jupiter's
        # `numOrganicBuyers` lags below `desired_buyers` on an ungraduated curve while traders/buys >= desired_buyers
        # -> count recent unique buyers on the swap tape WITHOUT re-checking silence against watchlist trades!
        elif (
            max(snap.num_organic_buyers_5m, wc.tape_unique_buyers) < desired_buyers
            and (snap.num_traders_5m >= desired_buyers or snap.num_buys_5m >= desired_buyers)
        ):
            # CU guard: in Sniper mode, skip 10-CU swap-tape polls on sub-eligible pokes and
            # throttle Case B buyer-count re-polls to 20s (~35% daily txs CU savings).
            already_shadow = (
                self._cfg.sniper_mode
                and now_ts < self._shadow_logged_until.get(wc.mint, 0.0)
            )
            req_sniper_buy = (
                self._cfg.sniper_min_buy_vol_catalyst_usd
                if wc.catalyst_echo
                else self._cfg.sniper_min_buy_vol_organic_usd
            )
            stair_ok = (
                not wc.catalyst_echo
                and snap.mcap <= self._cfg.sniper_zero_sell_max_mcap_usd
                and snap.buy_skew_5m >= self._cfg.sniper_zero_sell_min_skew
                and net_buy_5m >= self._cfg.sniper_zero_sell_min_net_inflow_organic_usd
            )
            if not self._cfg.sniper_mode:
                should_poll_tape = True
                tape_poll_cooldown = 12.0
            else:
                should_poll_tape = sniper_pregate_ok and (
                    (
                        not already_shadow
                        and snap.buy_vol_5m >= self._cfg.sniper_tape_buyer_min_buy_vol_usd
                    )
                    or snap.buy_vol_5m >= req_sniper_buy
                    or stair_ok
                )
                tape_poll_cooldown = self._cfg.sniper_tape_buyer_poll_cooldown_sec

            if not await self._birdeye.can_fetch_txs():
                wallet_tape_unavailable = True
            elif should_poll_tape and (now_ts - wc.last_tape_check_ts) >= tape_poll_cooldown:
                recent_buyers, ok = await self.count_recent_unique_buyers(
                    snap, now_ts, window_seconds=300.0
                )
                wc.last_tape_check_ts = now_ts
                if ok:
                    wc.tape_unique_buyers = max(wc.tape_unique_buyers, recent_buyers)
                else:
                    wallet_tape_unavailable = True

        effective_buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        if effective_buyers < desired_buyers and wallet_tape_unavailable:
            if snap.num_traders_5m >= req_buyers and snap.num_net_buyers_5m >= req_buyers:
                effective_buyers = min(snap.num_traders_5m, snap.num_net_buyers_5m)
            elif (
                snap.num_traders_5m >= req_buyers
                and snap.buy_skew_5m >= 0.80
                and snap.num_buys_5m >= req_buyers
            ):
                effective_buyers = snap.num_traders_5m

        if effective_buyers < req_buyers:
            return False

        wc.age_minutes = wc.current_age_minutes(now_ts)
        if (
            self._dex_catalysts is not None
            and not wc.paid_cto_fresh
            and (is_armed_window or snap.buy_vol_5m >= self._cfg.sniper_min_buy_vol_organic_usd)
        ):
            wc.paid_cto_fresh = await self._dex_catalysts.check_fresh_paid_cto(
                wc.mint, now_ts=now_ts
            )

        breakdown = self._score_revival_snapshot(
            wc, snap, net_buy_5m, effective_buyers, expansion
        )
        if max(breakdown.total_score, breakdown.quality_score) < self._cfg.min_alert_score:
            return False

        suppressed_reason: str | None = None
        if self._cfg.sniper_mode:
            suppressed_reason = self._evaluate_sniper_gates(
                wc=wc,
                snap=snap,
                breakdown=breakdown,
                net_buy_5m=net_buy_5m,
                effective_buyers=effective_buyers,
                expansion=expansion,
                is_armed_window=is_armed_window,
            )

        # Per-keyword catalyst burst cap: max 1 OG call per keyword per 30m window
        # unless an ultra-rare Score >= 88 OG wakes at <= $5k MCap.
        kw_key = (wc.matched_keyword or "").strip().lower() if wc.catalyst_echo else ""
        if suppressed_reason is None and kw_key:
            win_cutoff = now_ts - self._cfg.catalyst_alert_window_sec
            recent_kw_ts = [
                t for t in self._keyword_alert_history.get(kw_key, []) if t > win_cutoff
            ]
            self._keyword_alert_history[kw_key] = recent_kw_ts
            is_exceptional_og = breakdown.total_score >= 88.0 and snap.mcap <= 5000.0
            if not is_exceptional_og:
                if len(recent_kw_ts) >= self._cfg.catalyst_max_alerts_per_window:
                    suppressed_reason = "catalyst_keyword_cap"
                elif (
                    recent_kw_ts
                    and (now_ts - recent_kw_ts[-1]) < self._cfg.catalyst_alert_short_cooldown_sec
                ):
                    suppressed_reason = "catalyst_keyword_cooldown"

        if suppressed_reason is not None:
            # NEVER disarm an already-armed sub-$10k setup for accelerating upward (parabolic_blowoff_5m);
            # only disarm on genuine flow collapse, heavy sell distribution, or exceeding post-arm cap ($14.5k).
            if wc.armed_at_ts > 0.0 and suppressed_reason in (
                "insufficient_net_inflow",
                "heavy_sell_distribution",
                "bundled_top_holders",
                "low_holder_breadth",
                "underwater_dead_cat",
                "mcap_above_sniper_cap",
                "og_volume_split",
                "meteora_pool",
            ):
                self._disarm_candidate(wc)
            await self._record_shadow_suppression(
                wc, snap, breakdown, effective_buyers, now_ts, suppressed_reason
            )
            if (
                suppressed_reason in ("score_above_sniper_max", "extension_risk_too_high")
                and self._cfg.sniper_max_score_cooldown_sec > 0.0
            ):
                wc.hot_until_ts = 0.0
                if wc.mint in self._ring:
                    await self._store.upsert_watched_candidate(wc)
                await self._store.record_rejected(
                    wc.mint,
                    suppressed_reason,
                    ttl_seconds=self._cfg.sniper_max_score_cooldown_sec,
                    now_ts=now_ts,
                )
            return False

        meteora_reject = await self.check_meteora_gate(wc.mint, snap, now_ts)
        if meteora_reject is not None:
            self._disarm_candidate(wc)
            self._ring.pop(wc.mint, None)
            await self._store.remove_watched_candidate(wc.mint)
            await self._record_shadow_suppression(
                wc, snap, breakdown, effective_buyers, now_ts, meteora_reject
            )
            return False

        # Multi-Poll Follow-Through Confirmation: filters 10s-40s sniper pump-and-dumps and fading
        # pokes by requiring candidate to hold >=98% of armed MCap and >=92% of armed peak across >=45s,
        # OR adaptive early-fire (>=18s / >=12s with 2+ alpha wallets) when live PumpPortal WS confirms clean inflow.
        if self._cfg.sniper_mode and self._cfg.sniper_confirm_hold_seconds > 0.0:
            if not is_armed_window:
                self._arm_candidate(wc, snap, "revival", now_ts)
                wc.hot_until_ts = max(wc.hot_until_ts, now_ts + 300.0)
                await self._store.upsert_watched_candidate(wc)
                logger.info(
                    "ARMED SNIPER %s (%s) | mc=$%.0f | score=%.1f | holding %.0fs to confirm follow-through",
                    wc.symbol,
                    wc.mint,
                    snap.mcap,
                    breakdown.total_score,
                    self._cfg.sniper_confirm_hold_seconds,
                )
                return False

            held_sec = now_ts - wc.armed_at_ts
            _, early_fire = self._evaluate_live_armed_trades(wc, snap, now_ts)
            if held_sec < self._cfg.sniper_confirm_hold_seconds and not early_fire:
                if snap.mcap < wc.armed_mcap * 0.90:
                    self._disarm_candidate(wc)
                return False

            peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
            if (
                snap.mcap < wc.armed_mcap * self._cfg.sniper_confirm_hold_min_ratio
                or snap.mcap < peak_base * self._cfg.sniper_confirm_hold_min_peak_ratio
            ):
                self._disarm_candidate(wc)
                await self._record_shadow_suppression(
                    wc, snap, breakdown, effective_buyers, now_ts, "failed_hold_confirmation"
                )
                return False

        if self._cfg.sniper_mode:
            post_hold_reject_reason: str | None = None
            if self._cfg.sniper_2d_scoring_enabled:
                post_hold_ext_cap = (
                    self._cfg.sniper_max_extension_risk + 15.0
                    if self._cfg.sniper_max_extension_risk > 0.0
                    else 0.0
                )
                regime_mc_mult = (
                    self._regime_governor.mcap_cap_mult
                    if self._regime_governor is not None
                    else 1.0
                )
                base_max_mc = (
                    self._cfg.sniper_max_mcap_catalyst_usd
                    if wc.catalyst_echo
                    else self._cfg.sniper_max_mcap_organic_usd
                ) * regime_mc_mult
                armed_max_mc = max(
                    base_max_mc, self._cfg.sniper_armed_max_mcap_usd * regime_mc_mult
                )
                hold_expansion = (
                    (snap.mcap / wc.armed_mcap) if wc.armed_mcap > 0.0 else 1.0
                )
                # Reject extreme post-hold blowoffs (`extension_risk > sniper_max_extension_risk + 15`)
                # whenever price sits in the upper 20% of the armed MCap ceiling (`> 0.80 * armed_max_mc`,
                # catching mid-cap ceiling blowoffs/creeps like $9.5k->$14.4k or $10.5k->$14.2k where
                # hold_expansion cannot exceed 1.60x) OR surges >+60% inside the 45s hold, while
                # preserving healthy sub-$10k acceleration and mid-range follow-through (LONGURO, GTA$).
                if (
                    post_hold_ext_cap > 0.0
                    and breakdown.extension_risk > post_hold_ext_cap
                    and (snap.mcap > armed_max_mc * 0.80 or hold_expansion > 1.60)
                ):
                    post_hold_reject_reason = "extension_risk_too_high"
            else:
                max_req_score = (
                    self._cfg.sniper_max_catalyst_alert_score
                    if wc.catalyst_echo
                    else self._cfg.sniper_max_alert_score
                )
                if max_req_score > 0.0 and breakdown.total_score > max_req_score:
                    post_hold_reject_reason = "score_above_sniper_max"

            if post_hold_reject_reason is not None:
                self._disarm_candidate(wc)
                await self._record_shadow_suppression(
                    wc, snap, breakdown, effective_buyers, now_ts, post_hold_reject_reason
                )
                if self._cfg.sniper_max_score_cooldown_sec > 0.0:
                    wc.hot_until_ts = 0.0
                    if wc.mint in self._ring:
                        await self._store.upsert_watched_candidate(wc)
                    await self._store.record_rejected(
                        wc.mint,
                        post_hold_reject_reason,
                        ttl_seconds=self._cfg.sniper_max_score_cooldown_sec,
                        now_ts=now_ts,
                    )
                return False

            tape_reject = await self.verify_pre_fire_tape(
                snap, now_ts, armed_mcap=wc.armed_mcap, wc=wc
            )
            if tape_reject is not None:
                self._disarm_candidate(wc)
                breakdown = self._score_revival_snapshot(
                    wc, snap, net_buy_5m, effective_buyers, expansion
                )
                await self._record_shadow_suppression(
                    wc, snap, breakdown, effective_buyers, now_ts, tape_reject
                )
                return False
            # Recompute 2D breakdown AFTER verify_pre_fire_tape populates `median_buyer_sol`,
            # `terminal_diversity`, `alpha_wallet_hits`, and `ignition_wallets`!
            breakdown = self._score_revival_snapshot(
                wc, snap, net_buy_5m, effective_buyers, expansion
            )

        # CRITICAL: Synchronous atomic lock BEFORE awaiting network I/O
        if not self._store.claim_alert_slot_sync(
            wc.mint, self._cfg.alert_cooldown_seconds, now_ts
        ):
            return False

        if kw_key:
            self._keyword_alert_history.setdefault(kw_key, []).append(now_ts)

        dispatched = await self._on_alert(wc, snap, breakdown)
        if not dispatched:
            self._store.release_alert_slot_sync(wc.mint)
            if kw_key and self._keyword_alert_history.get(kw_key):
                try:
                    self._keyword_alert_history[kw_key].remove(now_ts)
                except ValueError:
                    pass
            return False

        self._disarm_candidate(wc)
        self._alerts_dispatched_count += 1
        await self._store.persist_alert(
            mint=wc.mint,
            symbol=wc.symbol,
            mcap_usd=snap.mcap,
            score=breakdown.total_score,
            cooldown_seconds=self._cfg.alert_cooldown_seconds,
            now_ts=now_ts,
        )
        await self._store.record_alert_call(
            wc=wc,
            snap=snap,
            breakdown=breakdown,
            effective_buyers_5m=effective_buyers,
            now_ts=now_ts,
            score_version=self.SCORE_VERSION if self._cfg.sniper_mode else "v2",
            dispatched=True,
            suppressed_reason="",
            setup_type="revival",
        )
        await self._notify_alert_dispatched(wc, snap, "revival", now_ts)
        if self._store.cooldown_until(wc.mint) >= wc.expires_at:
            self._ring.pop(wc.mint, None)
            await self._store.remove_watched_candidate(wc.mint)
        else:
            wc.hot_until_ts = 0.0
            wc.entry_mcap = snap.mcap
            wc.tape_unique_buyers = 0
            wc.silence_verified = False
            wc.last_tape_check_ts = 0.0
            wc.armed_at_ts = 0.0
            wc.armed_mcap = 0.0
            wc.armed_peak_mcap = 0.0
            wc.armed_lane = ""
            await self._store.upsert_watched_candidate(wc)
        return True

    async def _evaluate_coiled_breakout(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        """
        Evaluates Mode A — Coiled Breakout (`🏺 [COILED BREAKOUT]`):
        Requires a verified 1-hour on-chain accumulation base (MCap-proportional inflow,
        multi-wallet retention, compressed pre-breakout 55m box) paired with a fresh 5m
        expansion candle breaking out of the box, up to $250k MCap on graduated AMM pools.
        """
        if not self._cfg.coiled_mode or wc.source_tag.startswith(("catalyst:", "runner_og:")):
            return False

        is_graduated = snap.is_graduated_amm
        is_ungraduated_curve = bool(snap.launchpad and not snap.graduated_pool)

        # Early disarm check for already-armed Coiled setups
        if wc.armed_at_ts > 0.0:
            early_abort, _ = self._evaluate_live_armed_trades(wc, snap, now_ts)
            if early_abort:
                self._disarm_candidate(wc)
                bd = self._score_coiled_snapshot(wc, snap)
                eff_5m = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers, snap.num_net_buyers_5m)
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    bd,
                    eff_5m,
                    now_ts,
                    "live_ignition_buyer_dump",
                    setup_type="coiled_breakout",
                )
                return False

            held_elapsed = now_ts - wc.armed_at_ts
            held_ready = held_elapsed >= self._cfg.sniper_confirm_hold_seconds
            min_hold_ratio = self._cfg.sniper_confirm_hold_min_ratio if held_ready else 0.90
            peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
            min_peak_ratio = self._cfg.sniper_confirm_hold_min_peak_ratio if held_ready else 0.85
            if (
                snap.mcap < wc.armed_mcap * min_hold_ratio
                or snap.mcap < peak_base * min_peak_ratio
            ):
                self._disarm_candidate(wc)
                if held_ready or snap.mcap < wc.entry_mcap:
                    bd = self._score_coiled_snapshot(wc, snap)
                    eff_5m = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers, snap.num_net_buyers_5m)
                    await self._record_shadow_suppression(
                        wc,
                        snap,
                        bd,
                        eff_5m,
                        now_ts,
                        "failed_hold_confirmation",
                        setup_type="coiled_breakout",
                    )
                return False
            wc.armed_peak_mcap = max(peak_base, snap.mcap)

        is_armed_window = wc.armed_at_ts > 0.0 and (now_ts - wc.armed_at_ts) <= 180.0

        if is_ungraduated_curve:
            stage1_coiled_max_mc = max(
                self._cfg.coiled_max_mcap_curve_usd,
                self._cfg.coiled_armed_max_mcap_curve_usd,
                35000.0,
            )
        elif is_graduated:
            stage1_coiled_max_mc = max(
                self._cfg.coiled_ingest_max_mcap_usd,
                self._cfg.coiled_armed_max_mcap_graduated_usd
                if is_armed_window
                else self._cfg.coiled_max_mcap_graduated_usd,
            )
        else:
            return False

        if snap.mcap < self._cfg.min_market_cap_usd or snap.mcap > stage1_coiled_max_mc:
            if is_armed_window and snap.mcap > stage1_coiled_max_mc:
                self._disarm_candidate(wc)
            return False

        if is_graduated:
            req_liq = required_coiled_graduated_liquidity(snap.mcap, self._cfg)
            if snap.liquidity < req_liq:
                return False

        # Stage-1 0-CU Coiled Absorption Base Gates (proportional to MCap)
        prior_55m_buy = max(0.0, snap.buy_vol_1h - snap.buy_vol_5m)
        req_prior_buy = max(
            self._cfg.coiled_min_prior_55m_buy_usd,
            self._cfg.coiled_prior_55m_buy_mcap_ratio * snap.mcap,
        )
        if prior_55m_buy < req_prior_buy:
            return False

        req_net_1h = max(
            self._cfg.coiled_min_net_inflow_1h_usd,
            self._cfg.coiled_net_1h_mcap_ratio * snap.mcap,
        )
        if snap.net_buy_1h < req_net_1h or snap.buy_skew_1h < self._cfg.coiled_min_buy_skew_1h:
            if is_armed_window and snap.net_buy_1h < req_net_1h * 0.75:
                self._disarm_candidate(wc)
            return False

        eff_buyers_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        req_buyers_1h = (
            self._cfg.coiled_min_buyers_1h
            if snap.mcap <= 25000.0
            else (
                self._cfg.coiled_mid_buyers_1h
                if snap.mcap <= 75000.0
                else self._cfg.coiled_high_buyers_1h
            )
        )
        if eff_buyers_1h < req_buyers_1h:
            return False

        # Stage-1 5m Breakout Candle Trigger ("Breaking Out of the Box")
        min_5m_chg = (
            self._cfg.coiled_deep_amm_min_price_change_5m_pct
            if (is_graduated and snap.mcap > 50000.0 and snap.liquidity >= 10000.0)
            else self._cfg.coiled_min_price_change_5m_pct
        )
        if not is_armed_window:
            if snap.price_change_5m < min_5m_chg:
                return False
        else:
            expansion_vs_box = snap.mcap / max(1.0, wc.entry_mcap)
            if snap.price_change_5m < (min_5m_chg * 0.65) and expansion_vs_box < 1.08:
                return False

        # Re-anchor entry_mcap to pre-5m box if candidate jumped directly onto breakout tick,
        # OR upward if watched >=60m and breaking out from a compressed 55m multi-hour shelf.
        if not is_armed_window and snap.price_change_5m >= min_5m_chg:
            implied_box = max(
                self._cfg.min_market_cap_usd,
                snap.mcap / (1.0 + snap.price_change_5m / 100.0),
            )
            if implied_box < wc.entry_mcap:
                wc.entry_mcap = implied_box
            elif self._maybe_reanchor_consolidated_base(
                wc, snap, now_ts, stage1_coiled_max_mc
            ):
                await self._store.upsert_watched_candidate(wc)

        wc.age_minutes = wc.current_age_minutes(now_ts)
        if (
            self._dex_catalysts is not None
            and not wc.paid_cto_fresh
            and (is_armed_window or snap.buy_vol_5m >= self._cfg.coiled_min_buy_vol_5m_usd)
        ):
            wc.paid_cto_fresh = await self._dex_catalysts.check_fresh_paid_cto(
                wc.mint, now_ts=now_ts
            )
        vol_accel = (snap.buy_vol_5m * 12.0) / max(1.0, snap.buy_vol_1h)
        eff_buyers_5m = max(
            snap.num_organic_buyers_5m, wc.tape_unique_buyers, snap.num_net_buyers_5m
        )

        # Coiled 5m Swap-Tape Buyer Fallback: if Jupiter's `num_organic_buyers_5m` lags during
        # breakout while all 0-CU Coiled flow/holder/MCap gates pass and traders/buys >= req_buyers_5m,
        # verify unique 5m swap-tape buyers (isolated cooldown so `verify_coiled_absorption_tape` never skips).
        eff_gate_mc_pre = (
            min(snap.mcap, wc.armed_mcap)
            if (is_armed_window and wc.armed_mcap > 0.0)
            else snap.mcap
        )
        req_buy_5m_pre = (
            max(
                self._cfg.coiled_mid_min_buy_vol_5m_usd,
                self._cfg.coiled_mid_buy_5m_mcap_ratio * eff_gate_mc_pre,
            )
            if eff_gate_mc_pre > 20000.0
            else max(
                self._cfg.coiled_min_buy_vol_5m_usd,
                self._cfg.coiled_buy_5m_mcap_ratio * eff_gate_mc_pre,
            )
        )
        req_net_5m_pre = max(
            self._cfg.coiled_min_net_inflow_5m_usd,
            self._cfg.coiled_net_5m_mcap_ratio * eff_gate_mc_pre,
        )
        reg_mc_mult_pre = (
            self._regime_governor.mcap_cap_mult
            if self._regime_governor is not None
            else 1.0
        )
        reg_b_delta_pre = (
            self._regime_governor.buyer_floor_delta
            if self._regime_governor is not None
            else 0
        )
        req_b5_pre = (
            self._cfg.coiled_min_buyers_5m
            if eff_gate_mc_pre <= 20000.0
            else (
                self._cfg.coiled_mid_buyers_5m
                if eff_gate_mc_pre <= 35000.0
                else self._cfg.coiled_high_buyers_5m
            )
        ) + reg_b_delta_pre
        max_coiled_mc_pre = (
            (
                self._cfg.coiled_armed_max_mcap_curve_usd
                if is_armed_window
                else self._cfg.coiled_max_mcap_curve_usd
            )
            if not snap.is_graduated_amm
            else (
                self._cfg.coiled_armed_max_mcap_graduated_usd
                if is_armed_window
                else self._cfg.coiled_max_mcap_graduated_usd
            )
        ) * reg_mc_mult_pre
        if (
            eff_buyers_5m < req_b5_pre
            and (snap.num_traders_5m >= req_b5_pre or snap.num_buys_5m >= req_b5_pre)
            and snap.mcap <= max_coiled_mc_pre
            and (self._cfg.coiled_min_holders <= 0 or snap.holder_count >= self._cfg.coiled_min_holders)
            and snap.top_holders_pct <= self._cfg.sniper_max_top_holders_pct
            and snap.buy_vol_5m >= req_buy_5m_pre
            and (snap.buy_vol_5m - snap.sell_vol_5m) >= req_net_5m_pre
            and self._birdeye.enabled
            and await self._birdeye.can_fetch_txs()
            and (now_ts - self._coiled_buyer_tape_ts.get(wc.mint, 0.0))
            >= self._cfg.sniper_tape_buyer_poll_cooldown_sec
        ):
            if len(self._coiled_buyer_tape_ts) > 4000:
                self._coiled_buyer_tape_ts = {
                    m: t for m, t in self._coiled_buyer_tape_ts.items() if (now_ts - t) < 3600.0
                }
            self._coiled_buyer_tape_ts[wc.mint] = now_ts
            recent_b5, ok_b5 = await self.count_recent_unique_buyers(
                snap, now_ts, window_seconds=300.0
            )
            if ok_b5:
                wc.tape_unique_buyers = max(wc.tape_unique_buyers, recent_b5)
                eff_buyers_5m = max(eff_buyers_5m, wc.tape_unique_buyers)

        breakdown = self._score_coiled_snapshot(wc, snap)

        # Stage-2 Sniper Quality & Anti-Trap Gates for Coiled Breakouts
        suppressed_reason = self._evaluate_coiled_sniper_gates(
            wc=wc,
            snap=snap,
            breakdown=breakdown,
            vol_accel=vol_accel,
            eff_buyers_5m=eff_buyers_5m,
            is_armed_window=is_armed_window,
        )
        if suppressed_reason is not None:
            if wc.armed_at_ts > 0.0 and suppressed_reason in (
                "insufficient_net_inflow",
                "heavy_sell_distribution",
                "bundled_top_holders",
                "low_holder_breadth",
                "underwater_dead_cat",
                "mcap_above_sniper_cap",
                "meteora_pool",
            ):
                self._disarm_candidate(wc)
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                suppressed_reason,
                setup_type="coiled_breakout",
            )
            return False

        meteora_reject = await self.check_meteora_gate(wc.mint, snap, now_ts)
        if meteora_reject is not None:
            self._disarm_candidate(wc)
            self._ring.pop(wc.mint, None)
            await self._store.remove_watched_candidate(wc.mint)
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                meteora_reject,
                setup_type="coiled_breakout",
            )
            return False

        # 10-CU Swap-Tape Absorption Audit (executed once before arming; latched in `accum_verified`)
        if not wc.accum_verified:
            if (now_ts - wc.last_tape_check_ts) < self._cfg.coiled_tape_poll_cooldown_sec:
                return False
            tape_res = await self.verify_coiled_absorption_tape(snap, now_ts)
            wc.last_tape_check_ts = now_ts
            if not tape_res.passed:
                if tape_res.reason != "tape_unavailable":
                    await self._record_shadow_suppression(
                        wc,
                        snap,
                        breakdown,
                        eff_buyers_5m,
                        now_ts,
                        tape_res.reason,
                        setup_type="coiled_breakout",
                    )
                return False
            wc.accum_verified = True
            wc.coiled_candidate = True
            wc.accum_tape_wallets = tape_res.accum_wallets
            wc.accum_retention_ratio = tape_res.retention_ratio
            breakdown = self._score_coiled_snapshot(wc, snap)
            if max(breakdown.total_score, breakdown.quality_score) < self._cfg.coiled_min_alert_score:
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    breakdown,
                    eff_buyers_5m,
                    now_ts,
                    "score_below_sniper_min",
                    setup_type="coiled_breakout",
                )
                return False
            if not is_armed_window:
                coiled_over_reason: str | None = None
                if self._cfg.sniper_2d_scoring_enabled:
                    if (
                        self._cfg.sniper_max_extension_risk > 0.0
                        and breakdown.extension_risk > self._cfg.sniper_max_extension_risk
                    ):
                        coiled_over_reason = "extension_risk_too_high"
                elif (
                    self._cfg.coiled_max_alert_score > 0.0
                    and breakdown.total_score > self._cfg.coiled_max_alert_score
                ):
                    coiled_over_reason = "score_above_sniper_max"
                if coiled_over_reason is not None:
                    await self._record_shadow_suppression(
                        wc,
                        snap,
                        breakdown,
                        eff_buyers_5m,
                        now_ts,
                        coiled_over_reason,
                        setup_type="coiled_breakout",
                    )
                    return False

        # 45s Multi-Poll Hold Confirmation
        if self._cfg.sniper_mode and self._cfg.sniper_confirm_hold_seconds > 0.0:
            if not is_armed_window:
                self._arm_candidate(wc, snap, "coiled_breakout", now_ts)
                wc.hot_until_ts = max(wc.hot_until_ts, now_ts + 300.0)
                await self._store.upsert_watched_candidate(wc)
                logger.info(
                    "ARMED SNIPER %s (%s) | mc=$%.0f | score=%.1f | lane=coiled | holding %.0fs to confirm follow-through",
                    wc.symbol,
                    wc.mint,
                    snap.mcap,
                    breakdown.total_score,
                    self._cfg.sniper_confirm_hold_seconds,
                )
                return False

            held_sec = now_ts - wc.armed_at_ts
            if held_sec < self._cfg.sniper_confirm_hold_seconds:
                if snap.mcap < wc.armed_mcap * 0.90:
                    self._disarm_candidate(wc)
                return False

            peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
            if (
                snap.mcap < wc.armed_mcap * self._cfg.sniper_confirm_hold_min_ratio
                or snap.mcap < peak_base * self._cfg.sniper_confirm_hold_min_peak_ratio
            ):
                self._disarm_candidate(wc)
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    breakdown,
                    eff_buyers_5m,
                    now_ts,
                    "failed_hold_confirmation",
                    setup_type="coiled_breakout",
                )
                return False

        if self._cfg.sniper_mode:
            post_hold_coiled_reason: str | None = None
            if self._cfg.sniper_2d_scoring_enabled:
                post_hold_ext_cap = (
                    self._cfg.sniper_max_extension_risk + 10.0
                    if self._cfg.sniper_max_extension_risk > 0.0
                    else 0.0
                )
                if post_hold_ext_cap > 0.0 and breakdown.extension_risk > post_hold_ext_cap:
                    post_hold_coiled_reason = "extension_risk_too_high"
            elif (
                self._cfg.coiled_max_alert_score > 0.0
                and breakdown.total_score > self._cfg.coiled_max_alert_score
            ):
                post_hold_coiled_reason = "score_above_sniper_max"

            if post_hold_coiled_reason is not None:
                self._disarm_candidate(wc)
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    breakdown,
                    eff_buyers_5m,
                    now_ts,
                    post_hold_coiled_reason,
                    setup_type="coiled_breakout",
                )
                if self._cfg.sniper_max_score_cooldown_sec > 0.0:
                    wc.hot_until_ts = 0.0
                    if wc.mint in self._ring:
                        await self._store.upsert_watched_candidate(wc)
                    await self._store.record_rejected(
                        wc.mint,
                        post_hold_coiled_reason,
                        ttl_seconds=self._cfg.sniper_max_score_cooldown_sec,
                        now_ts=now_ts,
                    )
                return False

            tape_reject = await self.verify_pre_fire_tape(
                snap, now_ts, armed_mcap=wc.armed_mcap, lane="coiled", wc=wc
            )
            if tape_reject is not None:
                self._disarm_candidate(wc)
                breakdown = self._score_coiled_snapshot(wc, snap)
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    breakdown,
                    eff_buyers_5m,
                    now_ts,
                    tape_reject,
                    setup_type="coiled_breakout",
                )
                return False
            # Recompute 2D coiled breakdown AFTER verify_pre_fire_tape populates buyer SOL,
            # terminal diversity, alpha wallet hits, and ignition wallets!
            breakdown = self._score_coiled_snapshot(wc, snap)

        if not self._store.claim_alert_slot_sync(
            wc.mint, self._cfg.alert_cooldown_seconds, now_ts
        ):
            return False

        dispatched = await self._on_alert(wc, snap, breakdown)
        if not dispatched:
            self._store.release_alert_slot_sync(wc.mint)
            return False

        self._disarm_candidate(wc)
        self._alerts_dispatched_count += 1
        await self._store.persist_alert(
            mint=wc.mint,
            symbol=wc.symbol,
            mcap_usd=snap.mcap,
            score=breakdown.total_score,
            cooldown_seconds=self._cfg.alert_cooldown_seconds,
            now_ts=now_ts,
        )
        eff_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        await self._store.record_alert_call(
            wc=wc,
            snap=snap,
            breakdown=breakdown,
            effective_buyers_5m=eff_buyers_5m,
            now_ts=now_ts,
            score_version=self.SCORE_VERSION,
            dispatched=True,
            suppressed_reason="",
            setup_type="coiled_breakout",
            effective_buyers_1h=eff_1h,
        )
        await self._notify_alert_dispatched(wc, snap, "coiled_breakout", now_ts)
        if self._store.cooldown_until(wc.mint) >= wc.expires_at:
            self._ring.pop(wc.mint, None)
            await self._store.remove_watched_candidate(wc.mint)
        else:
            wc.hot_until_ts = 0.0
            wc.entry_mcap = snap.mcap
            wc.accum_verified = False
            wc.stealth_verified = False
            wc.last_tape_check_ts = 0.0
            wc.armed_at_ts = 0.0
            wc.armed_mcap = 0.0
            wc.armed_peak_mcap = 0.0
            wc.armed_lane = ""
            await self._store.upsert_watched_candidate(wc)
        return True

    async def _evaluate_stealth_accumulation(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        """
        Evaluates Mode B — Pre-Breakout Stealth Accumulation (`🧲 [STEALTH ACCUMULATION]`):
        Detects quiet floor absorption BEFORE the breakout candle (`price_change_5m < +8..+10%`,
        `price_change_1h` compressed in `[-8%, +25%]`), verifies multi-bucket DCA retention on
        the swap tape (`>=72%` retention across `>=3` 5m buckets over `>=18m`), holds `180s`
        to confirm floor defense (`>=0.96x`), and keeps the candidate on watch so Mode A
        (`🏺 [COILED BREAKOUT]`) can still fire once expansion ignites.
        """
        if (
            not self._cfg.stealth_mode
            or self._store.is_stealth_on_cooldown(wc.mint, now_ts)
            or wc.source_tag.startswith(("catalyst:", "runner_og:"))
        ):
            return False

        is_graduated = snap.is_graduated_amm
        is_ungraduated_curve = bool(snap.launchpad and not snap.graduated_pool)
        min_coiled_5m = (
            self._cfg.coiled_deep_amm_min_price_change_5m_pct
            if (is_graduated and snap.mcap > 50000.0 and snap.liquidity >= 10000.0)
            else self._cfg.coiled_min_price_change_5m_pct
        )
        vol_accel = (snap.buy_vol_5m * 12.0) / max(1.0, snap.buy_vol_1h)

        # Mid-Hold Breakout Upgrade: if the token erupts into a breakout candle while holding
        # its 180s Stealth floor, hand off immediately to Mode A (`_evaluate_coiled_breakout`)!
        if wc.armed_at_ts > 0.0 and wc.armed_lane == "stealth_accum":
            if (
                self._cfg.coiled_mode
                and snap.price_change_5m >= min_coiled_5m
                and vol_accel >= self._cfg.coiled_min_vol_accel_ratio
            ):
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
                return await self._evaluate_coiled_breakout(wc, snap, now_ts)

            held_elapsed = now_ts - wc.armed_at_ts
            held_ready = held_elapsed >= self._cfg.stealth_confirm_hold_seconds
            min_floor_ratio = (
                self._cfg.stealth_confirm_hold_min_ratio if held_ready else 0.93
            )
            peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
            min_peak_ratio = 0.90 if held_ready else 0.86
            if (
                snap.mcap < wc.armed_mcap * min_floor_ratio
                or snap.mcap < peak_base * min_peak_ratio
            ):
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
                if held_ready or snap.mcap < wc.entry_mcap * 0.94:
                    bd = self._score_stealth_snapshot(wc, snap)
                    eff_5m = max(
                        snap.num_organic_buyers_5m,
                        wc.tape_unique_buyers,
                        snap.num_net_buyers_5m,
                    )
                    await self._record_shadow_suppression(
                        wc,
                        snap,
                        bd,
                        eff_5m,
                        now_ts,
                        "failed_stealth_floor_hold",
                        setup_type="stealth_accum",
                    )
                return False
            wc.armed_peak_mcap = max(peak_base, snap.mcap)

        max_arm_window = max(360.0, self._cfg.stealth_confirm_hold_seconds * 2.0)
        is_armed_window = (
            wc.armed_at_ts > 0.0
            and wc.armed_lane == "stealth_accum"
            and (now_ts - wc.armed_at_ts) <= max_arm_window
        )

        if is_ungraduated_curve:
            if snap.holder_count < self._cfg.stealth_min_curve_holders:
                return False
            max_mc = self._cfg.stealth_max_mcap_curve_usd * (
                1.15 if is_armed_window else 1.0
            )
        elif is_graduated:
            max_mc = self._cfg.stealth_max_mcap_graduated_usd * (
                1.10 if is_armed_window else 1.0
            )
            req_liq = required_coiled_graduated_liquidity(snap.mcap, self._cfg)
            if snap.liquidity < req_liq:
                return False
        else:
            return False

        if snap.mcap < self._cfg.min_market_cap_usd or snap.mcap > max_mc:
            if is_armed_window and snap.mcap > max_mc:
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
            return False

        # Compression Window Gates: strictly pre-breakout (`5m < min_coiled_5m` before arming)
        if not is_armed_window:
            if (
                snap.price_change_5m < self._cfg.stealth_min_price_change_5m_pct
                or snap.price_change_5m >= min_coiled_5m
            ):
                return False
            if (
                snap.price_change_1h < self._cfg.stealth_min_price_change_1h_pct
                or snap.price_change_1h > self._cfg.stealth_max_price_change_1h_pct
            ):
                return False
            if (
                snap.price_change_24h > self._cfg.stealth_max_price_change_24h_pct
                or snap.price_change_6h < self._cfg.stealth_min_price_change_6h_pct
            ):
                return False
        else:
            if (
                snap.price_change_5m < (self._cfg.stealth_min_price_change_5m_pct - 2.0)
                or snap.price_change_1h > (self._cfg.stealth_max_price_change_1h_pct + 8.0)
                or snap.price_change_1h < (self._cfg.stealth_min_price_change_1h_pct - 3.0)
            ):
                return False

        eff_gate_mcap = (
            min(snap.mcap, wc.armed_mcap)
            if (is_armed_window and wc.armed_mcap > 0.0)
            else snap.mcap
        )
        req_buy_1h = max(
            self._cfg.stealth_min_buy_vol_1h_usd,
            self._cfg.stealth_buy_1h_mcap_ratio * eff_gate_mcap,
        )
        req_net_1h = max(
            self._cfg.stealth_min_net_inflow_1h_usd,
            self._cfg.stealth_net_1h_mcap_ratio * eff_gate_mcap,
        )
        prior_55m_buy = max(0.0, snap.buy_vol_1h - snap.buy_vol_5m)
        req_prior_buy = max(
            self._cfg.stealth_min_prior_55m_buy_usd,
            self._cfg.stealth_prior_55m_buy_mcap_ratio * eff_gate_mcap,
        )
        if (
            snap.buy_vol_1h < req_buy_1h
            or snap.net_buy_1h < req_net_1h
            or prior_55m_buy < req_prior_buy
        ):
            if is_armed_window and snap.net_buy_1h < req_net_1h * 0.80:
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
            return False

        min_skew_1h = (
            max(0.63, self._cfg.stealth_min_buy_skew_1h - 0.02)
            if is_armed_window
            else self._cfg.stealth_min_buy_skew_1h
        )
        if snap.buy_skew_1h < min_skew_1h:
            if is_armed_window and snap.buy_skew_1h < 0.60:
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
            return False

        eff_buyers_5m = max(
            snap.num_organic_buyers_5m, wc.tape_unique_buyers, snap.num_net_buyers_5m
        )
        if not is_armed_window:
            req_live_5m = max(
                self._cfg.stealth_min_live_buy_vol_5m_usd,
                self._cfg.stealth_live_buy_5m_mcap_ratio * eff_gate_mcap,
            )
            if (
                snap.buy_vol_5m < req_live_5m
                or snap.buy_skew_5m < self._cfg.stealth_min_buy_skew_5m
            ):
                return False
        elif snap.sell_vol_5m > snap.buy_vol_5m * 1.25 and snap.sell_vol_5m >= 250.0:
            wc.armed_at_ts = 0.0
            wc.armed_mcap = 0.0
            wc.armed_peak_mcap = 0.0
            wc.armed_lane = ""
            bd = self._score_stealth_snapshot(wc, snap)
            await self._record_shadow_suppression(
                wc,
                snap,
                bd,
                eff_buyers_5m,
                now_ts,
                "heavy_sell_distribution",
                setup_type="stealth_accum",
            )
            return False

        eff_buyers_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        req_buyers_1h = (
            self._cfg.stealth_min_buyers_1h
            if eff_gate_mcap <= 25000.0
            else (
                self._cfg.stealth_mid_buyers_1h
                if eff_gate_mcap <= 75000.0
                else self._cfg.stealth_high_buyers_1h
            )
        )
        if eff_buyers_1h < req_buyers_1h:
            return False

        if (
            snap.buy_organic_vol_1h > 0.0
            and (snap.buy_organic_vol_1h / max(1.0, snap.buy_vol_1h))
            < self._cfg.stealth_min_organic_vol_ratio_1h
        ):
            return False

        wc.age_minutes = wc.current_age_minutes(now_ts)
        breakdown = self._score_stealth_snapshot(wc, snap)

        if snap.top_holders_pct > self._cfg.sniper_max_top_holders_pct:
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                "bundled_top_holders",
                setup_type="stealth_accum",
            )
            return False

        total_txs_1h = snap.num_buys_1h + snap.num_sells_1h
        if (
            total_txs_1h >= 24
            and snap.num_traders_1h > 0
            and (total_txs_1h / snap.num_traders_1h) > 7.5
        ):
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                "wash_bot_volume",
                setup_type="stealth_accum",
            )
            return False

        meteora_reject_st = await self.check_meteora_gate(wc.mint, snap, now_ts)
        if meteora_reject_st is not None:
            self._disarm_candidate(wc)
            self._ring.pop(wc.mint, None)
            await self._store.remove_watched_candidate(wc.mint)
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                meteora_reject_st,
                setup_type="stealth_accum",
            )
            return False

        # 10-CU Swap-Tape Spaced DCA & Retention Audit (60s throttle; latches both stealth & coiled)
        if not wc.stealth_verified:
            if (now_ts - wc.last_tape_check_ts) < self._cfg.stealth_tape_poll_cooldown_sec:
                return False
            tape_res = await self.verify_stealth_accumulation_tape(snap, now_ts)
            wc.last_tape_check_ts = now_ts
            if not tape_res.passed:
                if tape_res.reason != "tape_unavailable":
                    await self._record_shadow_suppression(
                        wc,
                        snap,
                        breakdown,
                        eff_buyers_5m,
                        now_ts,
                        tape_res.reason,
                        setup_type="stealth_accum",
                    )
                return False
            wc.stealth_verified = True
            wc.accum_verified = True
            wc.coiled_candidate = True
            wc.accum_tape_wallets = max(wc.accum_tape_wallets, tape_res.accum_wallets)
            wc.accum_retention_ratio = tape_res.retention_ratio
            wc.stealth_active_buckets = tape_res.active_5m_buckets

        breakdown = self._score_stealth_snapshot(wc, snap)
        if breakdown.total_score < self._cfg.stealth_min_alert_score:
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                "score_below_stealth_min",
                setup_type="stealth_accum",
            )
            return False
        if (
            not is_armed_window
            and self._cfg.stealth_max_alert_score > 0.0
            and breakdown.total_score > self._cfg.stealth_max_alert_score
        ):
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                "score_above_stealth_max",
                setup_type="stealth_accum",
            )
            return False

        # 180s Floor-Defense Hold Confirmation
        if self._cfg.stealth_confirm_hold_seconds > 0.0:
            if not is_armed_window:
                wc.armed_at_ts = now_ts
                wc.armed_mcap = snap.mcap
                wc.armed_peak_mcap = snap.mcap
                wc.armed_lane = "stealth_accum"
                wc.hot_until_ts = max(
                    wc.hot_until_ts, now_ts + self._cfg.stealth_confirm_hold_seconds + 120.0
                )
                await self._store.upsert_watched_candidate(wc)
                logger.info(
                    "ARMED STEALTH %s (%s) | mc=$%.0f | score=%.1f | holding %.0fs to confirm floor defense",
                    wc.symbol,
                    wc.mint,
                    snap.mcap,
                    breakdown.total_score,
                    self._cfg.stealth_confirm_hold_seconds,
                )
                return False

            held_sec = now_ts - wc.armed_at_ts
            if held_sec < self._cfg.stealth_confirm_hold_seconds:
                return False

            peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
            if (
                snap.mcap < wc.armed_mcap * self._cfg.stealth_confirm_hold_min_ratio
                or snap.mcap < peak_base * 0.90
            ):
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    breakdown,
                    eff_buyers_5m,
                    now_ts,
                    "failed_stealth_floor_hold",
                    setup_type="stealth_accum",
                )
                return False

        tape_reject = await self.verify_pre_fire_tape(
            snap, now_ts, armed_mcap=wc.armed_mcap, lane="stealth", wc=wc
        )
        if tape_reject is not None:
            wc.armed_at_ts = 0.0
            wc.armed_mcap = 0.0
            wc.armed_peak_mcap = 0.0
            wc.armed_lane = ""
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                eff_buyers_5m,
                now_ts,
                tape_reject,
                setup_type="stealth_accum",
            )
            return False

        if not self._store.claim_stealth_alert_slot_sync(
            wc.mint, self._cfg.alert_cooldown_seconds, now_ts
        ):
            return False

        dispatched = await self._on_alert(wc, snap, breakdown)
        if not dispatched:
            self._store.release_stealth_alert_slot_sync(wc.mint)
            return False

        self._alerts_dispatched_count += 1
        await self._store.persist_stealth_alert(
            mint=wc.mint,
            symbol=wc.symbol,
            mcap_usd=snap.mcap,
            score=breakdown.total_score,
            cooldown_seconds=self._cfg.alert_cooldown_seconds,
            now_ts=now_ts,
        )
        eff_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        await self._store.record_alert_call(
            wc=wc,
            snap=snap,
            breakdown=breakdown,
            effective_buyers_5m=eff_buyers_5m,
            now_ts=now_ts,
            score_version=self.SCORE_VERSION,
            dispatched=True,
            suppressed_reason="",
            setup_type="stealth_accum",
            effective_buyers_1h=eff_1h,
        )
        await self._notify_alert_dispatched(wc, snap, "stealth_accum", now_ts)
        # Keep candidate active on watch so Mode A (`🏺 [COILED BREAKOUT]`) can still fire
        # once expansion ignites out of the stealth accumulation floor!
        wc.stealth_alerted_mcap = snap.mcap
        wc.entry_mcap = min(wc.entry_mcap, snap.mcap)
        wc.armed_at_ts = 0.0
        wc.armed_mcap = 0.0
        wc.armed_peak_mcap = 0.0
        wc.armed_lane = ""
        wc.hot_until_ts = max(wc.hot_until_ts, now_ts + self._cfg.watch_hot_window_seconds)
        await self._store.upsert_watched_candidate(wc)
        return True

    def _score_stealth_snapshot(
        self, wc: WatchedCandidate, snap: TokenSnapshot
    ) -> RevivalScoreBreakdown:
        eff_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        holder_delta = (
            max(0, snap.holder_count - wc.initial_holders)
            if wc.initial_holders > 0
            else 0
        )
        ret = wc.accum_retention_ratio if wc.accum_retention_ratio > 0.0 else 0.78
        buckets = (
            wc.stealth_active_buckets
            if wc.stealth_active_buckets > 0
            else self._cfg.stealth_min_active_5m_buckets
        )
        return compute_stealth_accumulation_score(
            mcap_usd=snap.mcap,
            liquidity_usd=snap.liquidity,
            is_graduated_amm=snap.is_graduated_amm,
            net_buy_1h_usd=snap.net_buy_1h,
            buy_vol_5m_usd=snap.buy_vol_5m,
            buy_vol_6h_usd=snap.buy_vol_6h,
            sell_vol_6h_usd=snap.sell_vol_6h,
            buy_skew_1h=snap.buy_skew_1h,
            effective_buyers_1h=eff_1h,
            num_net_buyers_6h=snap.num_net_buyers_6h,
            price_change_1h=snap.price_change_1h,
            active_5m_buckets=buckets,
            retention_ratio=ret,
            holder_count=snap.holder_count,
            holder_delta=holder_delta,
        )

    def _score_coiled_snapshot(
        self, wc: WatchedCandidate, snap: TokenSnapshot
    ) -> RevivalScoreBreakdown:
        vol_accel = (snap.buy_vol_5m * 12.0) / max(1.0, snap.buy_vol_1h)
        eff_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        eff_5m = max(
            snap.num_organic_buyers_5m, wc.tape_unique_buyers, snap.num_net_buyers_5m
        )
        holder_delta = (
            max(0, snap.holder_count - wc.initial_holders)
            if wc.initial_holders > 0
            else 0
        )
        ret = wc.accum_retention_ratio if wc.accum_retention_ratio > 0.0 else 0.75
        watch_exp = (snap.mcap / wc.entry_mcap) if wc.entry_mcap > 0.0 else 1.0
        coiled_cap = (
            self._cfg.coiled_max_mcap_graduated_usd
            if snap.is_graduated_amm
            else self._cfg.coiled_max_mcap_curve_usd
        )
        return compute_coiled_breakout_score(
            mcap_usd=snap.mcap,
            liquidity_usd=snap.liquidity,
            is_graduated_amm=snap.is_graduated_amm,
            net_buy_1h_usd=snap.net_buy_1h,
            net_buy_5m_usd=snap.buy_vol_5m - snap.sell_vol_5m,
            buy_skew_1h=snap.buy_skew_1h,
            buy_skew_5m=snap.buy_skew_5m,
            effective_buyers_1h=eff_1h,
            effective_buyers_5m=eff_5m,
            price_change_1h=snap.price_change_1h,
            price_change_5m=snap.price_change_5m,
            vol_accel_ratio=vol_accel,
            holder_count=snap.holder_count,
            holder_delta=holder_delta,
            retention_ratio=ret,
            watch_expansion=watch_exp,
            lane_max_mcap_usd=coiled_cap,
            median_buyer_sol=wc.median_buyer_sol,
            terminal_diversity=wc.terminal_diversity,
            alpha_wallet_hits=wc.alpha_wallet_hits,
            paid_cto_fresh=wc.paid_cto_fresh,
        )

    def _evaluate_coiled_sniper_gates(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        breakdown: RevivalScoreBreakdown,
        vol_accel: float,
        eff_buyers_5m: int,
        is_armed_window: bool = False,
    ) -> str | None:
        if snap.mcap < wc.entry_mcap * 0.92:
            return "underwater_dead_cat"

        watch_expansion = (snap.mcap / wc.entry_mcap) if wc.entry_mcap > 0.0 else 1.0
        if (
            not is_armed_window
            and self._cfg.coiled_max_watch_mcap_expansion > 0.0
            and watch_expansion > self._cfg.coiled_max_watch_mcap_expansion
        ):
            return "coiled_overextended_from_base"

        if (
            wc.initial_top_holders_pct > 0.0
            and snap.top_holders_pct > 0.0
            and self._cfg.coiled_max_top_holders_delta_pct > 0.0
            and (snap.top_holders_pct - wc.initial_top_holders_pct)
            > self._cfg.coiled_max_top_holders_delta_pct
        ):
            return "coiled_concentration_rising"

        pre_55m = compute_pre_pop_55m_change_pct(
            snap.price_change_1h, snap.price_change_5m
        )
        if not is_armed_window:
            if not snap.is_graduated_amm and (
                snap.price_change_5m > self._cfg.coiled_curve_max_price_change_5m_pct
                or snap.price_change_1h > self._cfg.coiled_curve_max_price_change_1h_pct
            ):
                return "uncoiled_curve_extension"
            if pre_55m > self._cfg.coiled_max_pre_pop_55m_change_pct:
                return "uncoiled_prior_pump"
            if pre_55m < self._cfg.coiled_min_pre_pop_55m_change_pct:
                return "overhead_1h_supply"
            if snap.price_change_5m > self._cfg.coiled_max_price_change_5m_pct:
                return "parabolic_blowoff_5m"
            if vol_accel < self._cfg.coiled_min_vol_accel_ratio:
                return "weak_breakout_acceleration"

        eff_gate_mcap = (
            min(snap.mcap, wc.armed_mcap)
            if (is_armed_window and wc.armed_mcap > 0.0)
            else snap.mcap
        )

        if eff_gate_mcap > 20000.0:
            req_buy_5m = max(
                self._cfg.coiled_mid_min_buy_vol_5m_usd,
                self._cfg.coiled_mid_buy_5m_mcap_ratio * eff_gate_mcap,
            )
        else:
            req_buy_5m = max(
                self._cfg.coiled_min_buy_vol_5m_usd,
                self._cfg.coiled_buy_5m_mcap_ratio * eff_gate_mcap,
            )
        if snap.buy_vol_5m < req_buy_5m:
            return "insufficient_buy_vol"

        net_buy_5m = snap.buy_vol_5m - snap.sell_vol_5m
        req_net_5m = max(
            self._cfg.coiled_min_net_inflow_5m_usd,
            self._cfg.coiled_net_5m_mcap_ratio * eff_gate_mcap,
        )
        if net_buy_5m < req_net_5m:
            return "insufficient_net_inflow"

        regime_mc_mult = (
            self._regime_governor.mcap_cap_mult
            if self._regime_governor is not None
            else 1.0
        )
        regime_buyer_delta = (
            self._regime_governor.buyer_floor_delta
            if self._regime_governor is not None
            else 0
        )
        req_buyers_5m = (
            self._cfg.coiled_min_buyers_5m
            if eff_gate_mcap <= 20000.0
            else (
                self._cfg.coiled_mid_buyers_5m
                if eff_gate_mcap <= 35000.0
                else self._cfg.coiled_high_buyers_5m
            )
        ) + regime_buyer_delta
        if eff_buyers_5m < req_buyers_5m:
            return "insufficient_buyers"

        max_coiled_sniper_mc = (
            (
                self._cfg.coiled_armed_max_mcap_curve_usd
                if is_armed_window
                else self._cfg.coiled_max_mcap_curve_usd
            )
            if not snap.is_graduated_amm
            else (
                self._cfg.coiled_armed_max_mcap_graduated_usd
                if is_armed_window
                else self._cfg.coiled_max_mcap_graduated_usd
            )
        ) * regime_mc_mult
        if snap.mcap > max_coiled_sniper_mc:
            return "mcap_above_sniper_cap"

        if self._cfg.coiled_min_holders > 0 and snap.holder_count < self._cfg.coiled_min_holders:
            return "low_holder_breadth"

        if snap.top_holders_pct > self._cfg.sniper_max_top_holders_pct:
            return "bundled_top_holders"

        if (
            not is_armed_window
            and self._cfg.coiled_max_buy_skew_5m < 1.0
            and snap.buy_skew_5m > self._cfg.coiled_max_buy_skew_5m
        ):
            return "one_sided_thin_skew"

        verified_coiled_buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        min_skew_5m = (
            0.65
            if verified_coiled_buyers >= self._cfg.sniper_stampede_min_net_buyers
            else (
                max(0.68, self._cfg.coiled_min_buy_skew_5m - 0.02)
                if is_armed_window
                else self._cfg.coiled_min_buy_skew_5m
            )
        )
        if snap.buy_skew_5m < min_skew_5m:
            return "heavy_sell_distribution"

        is_coiled_bump_exempt = (
            verified_coiled_buyers >= self._cfg.sniper_bump_bot_exempt_min_buyers
            and (
                snap.buy_skew_5m >= self._cfg.sniper_bump_bot_exempt_min_skew
                or (
                    verified_coiled_buyers >= self._cfg.sniper_stampede_ultra_min_buyers
                    and net_buy_5m >= self._cfg.sniper_stampede_high_vol_min_net_usd
                    and snap.buy_skew_5m >= self._cfg.sniper_stampede_ultra_min_buy_skew
                )
            )
        )
        total_txs_5m = snap.num_buys_5m + snap.num_sells_5m
        if (
            not is_coiled_bump_exempt
            and total_txs_5m >= 12
            and snap.num_traders_5m > 0
            and (total_txs_5m / snap.num_traders_5m) > self._cfg.sniper_max_txs_per_trader_5m
        ):
            return "wash_bot_volume"

        if max(breakdown.total_score, breakdown.quality_score) < self._cfg.coiled_min_alert_score:
            return "score_below_sniper_min"

        if self._cfg.sniper_2d_scoring_enabled:
            if (
                not is_armed_window
                and self._cfg.sniper_max_extension_risk > 0.0
                and breakdown.extension_risk > self._cfg.sniper_max_extension_risk
            ):
                return "extension_risk_too_high"
        elif (
            not is_armed_window
            and self._cfg.coiled_max_alert_score > 0.0
            and breakdown.total_score > self._cfg.coiled_max_alert_score
        ):
            return "score_above_sniper_max"

        return None

    def _evaluate_sniper_gates(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        breakdown: RevivalScoreBreakdown,
        net_buy_5m: float,
        effective_buyers: int,
        expansion: float,
        is_armed_window: bool = False,
    ) -> str | None:
        regime_mc_mult = (
            self._regime_governor.mcap_cap_mult
            if self._regime_governor is not None
            else 1.0
        )
        regime_buyer_delta = (
            self._regime_governor.buyer_floor_delta
            if self._regime_governor is not None
            else 0
        )
        base_max_mc = (
            self._cfg.sniper_max_mcap_catalyst_usd
            if wc.catalyst_echo
            else self._cfg.sniper_max_mcap_organic_usd
        ) * regime_mc_mult
        armed_max_mc = self._cfg.sniper_armed_max_mcap_usd * regime_mc_mult
        max_mc = max(base_max_mc, armed_max_mc) if is_armed_window else base_max_mc
        if snap.mcap > max_mc:
            return "mcap_above_sniper_cap"

        if snap.mcap < wc.entry_mcap * 0.92:
            return "underwater_dead_cat"

        is_ancient_community = (
            not wc.catalyst_echo
            and wc.age_minutes >= self._cfg.sniper_ancient_community_min_age_min
            and snap.holder_count >= self._cfg.sniper_ancient_community_min_holders
        )
        if (
            self._cfg.demote_jup_toptrending_5m
            and not is_armed_window
            and not is_ancient_community
            and wc.source_tag == "jup_toptrending_5m"
            and (snap.mcap > 9000.0 or expansion > 1.35)
        ):
            return "crowded_trending_source"

        # Only enforce parabolic_blowoff_5m on initial entry before arming; if an already-armed
        # sub-$10k setup accelerates strongly during its 45s hold (e.g. LONGURO), that is confirmation!
        if (
            not is_armed_window
            and snap.price_change_5m > self._cfg.sniper_max_price_change_5m_pct
        ):
            return "parabolic_blowoff_5m"

        if not is_armed_window:
            if snap.price_change_5m < self._cfg.sniper_min_price_change_5m_pct:
                return "weak_5m_impulse"
        else:
            if (
                snap.price_change_5m < 8.0
                and expansion < self._cfg.sniper_min_mcap_expansion
            ):
                return "weak_5m_impulse"

        is_mid_mcap_entry = (
            not is_armed_window and snap.mcap > self._cfg.sniper_mid_mcap_threshold_usd
        )
        if is_mid_mcap_entry:
            if (
                snap.price_change_1h > self._cfg.sniper_mid_mcap_max_1h_change_pct
                and snap.price_change_5m < (0.45 * snap.price_change_1h)
            ):
                return "late_1h_extension"

        req_buy = (
            self._cfg.sniper_min_buy_vol_catalyst_usd
            if wc.catalyst_echo
            else self._cfg.sniper_min_buy_vol_organic_usd
        )
        if is_mid_mcap_entry:
            req_buy = max(req_buy, self._cfg.sniper_mid_mcap_min_buy_vol_usd)

        is_zero_sell_stairstep = (
            not wc.catalyst_echo
            and (is_armed_window or snap.mcap <= self._cfg.sniper_zero_sell_max_mcap_usd)
            and snap.buy_skew_5m >= self._cfg.sniper_zero_sell_min_skew
            and net_buy_5m >= self._cfg.sniper_zero_sell_min_net_inflow_organic_usd
        )
        if snap.buy_vol_5m < req_buy and not is_zero_sell_stairstep:
            return "insufficient_buy_vol"

        req_inflow = (
            self._cfg.sniper_min_net_inflow_catalyst_usd
            if wc.catalyst_echo
            else self._cfg.sniper_min_net_inflow_organic_usd
        )
        if net_buy_5m < req_inflow:
            return "insufficient_net_inflow"

        req_buyers = (
            self._cfg.sniper_min_buyers_catalyst
            if wc.catalyst_echo
            else self._cfg.sniper_min_buyers_organic
        ) + regime_buyer_delta
        if is_mid_mcap_entry:
            is_mid_conviction = (
                not wc.catalyst_echo
                and snap.mcap <= self._cfg.sniper_mid_conviction_max_mcap_usd
                and net_buy_5m >= self._cfg.sniper_mid_conviction_min_net_usd
                and snap.buy_skew_5m >= self._cfg.sniper_mid_conviction_min_skew
            )
            if not is_mid_conviction:
                req_buyers = max(req_buyers, self._cfg.sniper_mid_mcap_min_buyers)
        if effective_buyers < req_buyers:
            return "insufficient_buyers"

        req_holders = (
            self._cfg.sniper_min_holders_catalyst
            if wc.catalyst_echo
            else self._cfg.sniper_min_holders_organic
        )
        if req_holders > 0 and snap.holder_count < req_holders:
            return "low_holder_breadth"

        # Bundled Insider Supply Guard (e.g. Bluehaven 39.6% / ODDME 41.2% 20-wallet rug rings):
        if snap.top_holders_pct > self._cfg.sniper_max_top_holders_pct:
            return "bundled_top_holders"

        # Clean Accumulation Skew Guard (blocks 63%-71% mid-distribution churn on small/medium flow
        # and Catalyst bounces like Brian 63.8%, while allowing >=68% on 12-17 buyer stampedes and
        # >=62% strictly on >=18-buyer Organic MEV-sandwiched stampedes like SHIT/SI).
        # Requires verified buyers (`max(num_organic_buyers_5m, tape_unique_buyers) > 0`) so
        # un-deduplicated `num_traders_5m` fallback during txs unavailability can never unlock <74% skew!
        verified_buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        is_stampede_skew_exempt = verified_buyers > 0 and (
            (
                net_buy_5m >= self._cfg.sniper_stampede_min_net_inflow_usd
                and verified_buyers >= self._cfg.sniper_stampede_min_net_buyers
            )
            or (
                snap.buy_vol_5m >= self._cfg.sniper_stampede_high_vol_usd
                and net_buy_5m >= self._cfg.sniper_stampede_high_vol_min_net_usd
                and verified_buyers >= self._cfg.sniper_stampede_high_vol_min_buyers
            )
        )
        if (
            not wc.catalyst_echo
            and is_stampede_skew_exempt
            and verified_buyers >= self._cfg.sniper_stampede_ultra_min_buyers
        ):
            min_sniper_skew = self._cfg.sniper_stampede_ultra_min_buy_skew
        elif is_stampede_skew_exempt:
            min_sniper_skew = self._cfg.sniper_stampede_min_buy_skew
        elif is_armed_window and verified_buyers > 0:
            if verified_buyers >= 15:
                min_sniper_skew = max(0.70, self._cfg.sniper_min_buy_skew - 0.04)
            else:
                min_sniper_skew = max(0.72, self._cfg.sniper_min_buy_skew - 0.02)
        else:
            min_sniper_skew = self._cfg.sniper_min_buy_skew
        if snap.buy_skew_5m < min_sniper_skew:
            return "heavy_sell_distribution"

        # 1h Overhead Supply Guard (blocks dead-cat bounces inside a 1-hour dump like HOMEBADGE -20%):
        if not is_armed_window and snap.price_change_1h < self._cfg.sniper_min_price_change_1h_pct:
            return "overhead_1h_supply"

        # Optional Serial Bot-Deployer Factory Guard (disabled by default: sniper_max_solo_dev_mints=0,
        # since old OGs and gasless launchpad relayers routinely carry high historical devMints):
        if (
            self._cfg.sniper_max_solo_dev_mints > 0
            and snap.dev_mints > self._cfg.sniper_max_solo_dev_mints
        ):
            is_abandoned_community = (
                snap.dev_balance_pct <= self._cfg.sniper_bot_farm_max_dev_pct
                and wc.age_minutes >= self._cfg.sniper_bot_farm_min_abandoned_age_min
                and snap.holder_count >= self._cfg.sniper_bot_farm_min_community_holders
            )
            grad_rate = snap.dev_migrations / max(1, snap.dev_mints)
            is_legit_relayer = (
                snap.dev_mints <= self._cfg.sniper_max_relayer_dev_mints
                and grad_rate >= self._cfg.sniper_min_relayer_grad_rate
            )
            if not (is_abandoned_community or is_legit_relayer):
                return "bot_deployer_farm"

        # Wash-Bot Churn & Sybil Volume Guard (Jupiter stats5m):
        # Exempt verified multi-wallet accumulations (>=11 buyers w/ >=80% skew or >=18-buyer stampedes)
        # where $0.01 Pump.fun bump bots inflate raw Jupiter tx counts; 45s hold + `verify_pre_fire_tape`
        # still audit >=$5 wallet-level flip churn, Sybil funding roots, and burner SOL balances.
        is_bump_bot_exempt = (
            verified_buyers >= self._cfg.sniper_bump_bot_exempt_min_buyers
            and (
                snap.buy_skew_5m >= self._cfg.sniper_bump_bot_exempt_min_skew
                or (
                    verified_buyers >= self._cfg.sniper_stampede_ultra_min_buyers
                    and net_buy_5m >= self._cfg.sniper_stampede_high_vol_min_net_usd
                    and snap.buy_skew_5m >= self._cfg.sniper_stampede_ultra_min_buy_skew
                )
            )
        )
        total_txs_5m = snap.num_buys_5m + snap.num_sells_5m
        if (
            not is_bump_bot_exempt
            and total_txs_5m >= 12
            and snap.num_traders_5m > 0
            and (total_txs_5m / snap.num_traders_5m) > self._cfg.sniper_max_txs_per_trader_5m
        ):
            return "wash_bot_volume"
        if snap.num_traders_5m >= 6 and 0 < snap.num_net_buyers_5m < 2:
            return "wash_bot_volume"
        if (
            snap.buy_organic_vol_5m > 0.0
            and snap.num_organic_buyers_5m == 0
            and snap.num_buys_5m >= 10
            and (snap.buy_organic_vol_5m / max(1.0, snap.buy_vol_5m)) < 0.20
        ):
            return "wash_bot_volume"

        rival_buy_vol = 0.0
        if wc.catalyst_echo and wc.matched_keyword:
            kw_low = wc.matched_keyword.strip().lower()
            for other in self._ring.values():
                if (
                    other.mint != wc.mint
                    and other.catalyst_echo
                    and (other.matched_keyword or "").strip().lower() == kw_low
                    and other.last_snapshot is not None
                    and other.last_snapshot.mcap <= self._cfg.ingest_max_market_cap_usd
                ):
                    rival_buy_vol += max(0.0, other.last_snapshot.buy_vol_5m)
        total_kw_buy_vol = snap.buy_vol_5m + rival_buy_vol
        og_vol_share = (
            (snap.buy_vol_5m / total_kw_buy_vol) if total_kw_buy_vol > 0.0 else 1.0
        )

        max_og = self._cfg.sniper_max_catalyst_og_rank
        dom_max_og = max(max_og, self._cfg.sniper_dominant_catalyst_max_og_rank)
        if wc.catalyst_echo and max_og > 0:
            if wc.og_rank is not None:
                if wc.og_rank > dom_max_og:
                    return "og_rank_too_deep"
                if wc.og_rank > max_og and (
                    og_vol_share < self._cfg.sniper_dominant_catalyst_min_vol_share
                    or snap.buy_vol_5m < self._cfg.sniper_min_buy_vol_catalyst_usd
                ):
                    return "og_rank_too_deep"
            elif wc.age_minutes < 14.0 * 1440.0:
                return "unranked_catalyst_not_ancient"

        # Cross-OG Volume Dominance (>=65% share across all watched sub-$25k OGs for this keyword):
        # If volume splits 40%/35%/25% across rival OGs, trenches haven't crowned a single winner.
        if (
            wc.catalyst_echo
            and wc.matched_keyword
            and self._cfg.sniper_min_og_volume_dominance > 0.0
            and rival_buy_vol > 0.0
            and og_vol_share < self._cfg.sniper_min_og_volume_dominance
        ):
            return "og_volume_split"

        min_req_score = (
            self._cfg.sniper_min_catalyst_alert_score
            if wc.catalyst_echo
            else self._cfg.sniper_min_alert_score
        )
        if max(breakdown.total_score, breakdown.quality_score) < min_req_score:
            return "score_below_sniper_min"

        if self._cfg.sniper_2d_scoring_enabled:
            if (
                not is_armed_window
                and self._cfg.sniper_max_extension_risk > 0.0
                and breakdown.extension_risk > self._cfg.sniper_max_extension_risk
            ):
                return "extension_risk_too_high"
        else:
            max_req_score = (
                self._cfg.sniper_max_catalyst_alert_score
                if wc.catalyst_echo
                else self._cfg.sniper_max_alert_score
            )
            if not is_armed_window and max_req_score > 0.0 and breakdown.total_score > max_req_score:
                return "score_above_sniper_max"

        return None

    async def _record_shadow_suppression(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        breakdown: RevivalScoreBreakdown,
        effective_buyers: int,
        now_ts: float,
        reason: str,
        setup_type: str = "revival",
    ) -> None:
        shadow_key = wc.mint if setup_type == "revival" else f"{setup_type}:{wc.mint}"
        exp = self._shadow_logged_until.get(shadow_key, 0.0)
        if now_ts < exp:
            return
        if len(self._shadow_logged_until) > 4000:
            self._shadow_logged_until = {
                m: t for m, t in self._shadow_logged_until.items() if t > now_ts
            }
        self._shadow_logged_until[shadow_key] = now_ts + 21600.0
        eff_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        await self._store.record_alert_call(
            wc=wc,
            snap=snap,
            breakdown=breakdown,
            effective_buyers_5m=effective_buyers,
            now_ts=now_ts,
            score_version=self.SCORE_VERSION,
            dispatched=False,
            suppressed_reason=reason,
            setup_type=setup_type,
            effective_buyers_1h=eff_1h,
        )

    async def _evaluate_pump_verified(
        self, wc: WatchedCandidate, snap: TokenSnapshot, now_ts: float
    ) -> bool:
        """
        Stage 2 Buyer-Confirmed Pump.fun Green-Checkmark (`verified: true`) Lane:
        Evaluates both fresh checkmark flips (`NPC`, `Nothing`) and quiet verified sleepers
        waking from flatline (`Moustache`) up to $45k MCap ($60k post-arm), requiring real
        organic buyer breadth (>=5), >=$450 net inflow, >=$600 5m buy vol, >=72% skew, and
        a 25s follow-through hold confirmation.
        """
        if (
            not self._cfg.pump_verified_mode
            or not self._cfg.pump_verified_stage2_enabled
            or not wc.pump_verified
        ):
            return False
        if self._store.is_on_cooldown(wc.mint, now_ts) or self._store.is_rejected(wc.mint, now_ts):
            return False

        hold_sec = self._cfg.pump_verified_confirm_hold_seconds
        if wc.armed_at_ts > 0.0 and wc.armed_lane == "pump_verified":
            held_elapsed = now_ts - wc.armed_at_ts
            held_ready = held_elapsed >= hold_sec
            min_hold_ratio = (
                self._cfg.pump_verified_confirm_hold_min_ratio if held_ready else 0.90
            )
            peak_base = max(wc.armed_peak_mcap, wc.armed_mcap)
            min_peak_ratio = (
                self._cfg.sniper_confirm_hold_min_peak_ratio if held_ready else 0.85
            )
            if (
                snap.mcap < wc.armed_mcap * min_hold_ratio
                or snap.mcap < peak_base * min_peak_ratio
            ):
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
                if held_ready or snap.mcap < wc.entry_mcap:
                    wc.age_minutes = wc.current_age_minutes(now_ts)
                    ver_age = (
                        max(0.0, (now_ts - wc.pump_verified_at_ts) / 60.0)
                        if wc.pump_verified_at_ts > 0.0
                        else None
                    )
                    eff_b = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
                    bd = compute_pump_verified_score(
                        mcap_usd=snap.mcap,
                        net_buy_5m_usd=snap.buy_vol_5m - snap.sell_vol_5m,
                        organic_buyers_5m=eff_b,
                        buy_skew_5m=snap.buy_skew_5m,
                        price_change_5m=snap.price_change_5m,
                        silence_minutes=wc.silence_minutes,
                        holder_count=snap.holder_count,
                        pump_ath_mcap=wc.pump_ath_mcap,
                        verified_age_minutes=ver_age,
                    )
                    await self._record_shadow_suppression(
                        wc,
                        snap,
                        bd,
                        eff_b,
                        now_ts,
                        "failed_hold_confirmation",
                        setup_type="pump_verified",
                    )
                return False
            wc.armed_peak_mcap = max(peak_base, snap.mcap)

        is_armed_window = (
            wc.armed_at_ts > 0.0
            and wc.armed_lane == "pump_verified"
            and (now_ts - wc.armed_at_ts) <= 180.0
        )
        max_mc = (
            max(self._cfg.pump_verified_max_mcap_usd, self._cfg.pump_verified_armed_max_mcap_usd)
            if is_armed_window
            else self._cfg.pump_verified_max_mcap_usd
        )
        if snap.mcap < self._cfg.min_market_cap_usd:
            return False
        if snap.mcap > max_mc:
            if is_armed_window:
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
            if snap.buy_vol_5m >= self._cfg.pump_verified_min_buy_vol_5m_usd:
                ver_age = (
                    max(0.0, (now_ts - wc.pump_verified_at_ts) / 60.0)
                    if wc.pump_verified_at_ts > 0.0
                    else None
                )
                eff_b = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
                bd = compute_pump_verified_score(
                    mcap_usd=snap.mcap,
                    net_buy_5m_usd=snap.buy_vol_5m - snap.sell_vol_5m,
                    organic_buyers_5m=eff_b,
                    buy_skew_5m=snap.buy_skew_5m,
                    price_change_5m=snap.price_change_5m,
                    silence_minutes=wc.silence_minutes,
                    holder_count=snap.holder_count,
                    pump_ath_mcap=wc.pump_ath_mcap,
                    verified_age_minutes=ver_age,
                )
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    bd,
                    eff_b,
                    now_ts,
                    "mcap_above_verified_cap",
                    setup_type="pump_verified",
                )
            return False

        is_ungraduated_curve = bool(snap.launchpad and not snap.graduated_pool)
        if not is_ungraduated_curve and 0.0 < snap.liquidity < self._cfg.min_liquidity_usd:
            return False

        if not snap.mint_authority_disabled or not snap.freeze_authority_disabled:
            return False
        if snap.dev_balance_pct > self._cfg.max_dev_balance_pct:
            return False
        if snap.mcap < wc.entry_mcap * 0.90:
            return False

        is_high_mc = not is_armed_window and snap.mcap > 25_000.0
        req_buy = (
            self._cfg.pump_verified_high_mcap_min_buy_vol_5m_usd
            if is_high_mc
            else self._cfg.pump_verified_min_buy_vol_5m_usd
        )
        req_net = (
            self._cfg.pump_verified_high_mcap_min_net_inflow_5m_usd
            if is_high_mc
            else self._cfg.pump_verified_min_net_inflow_5m_usd
        )
        req_buyers = 6 if is_high_mc else self._cfg.pump_verified_min_buyers_5m
        net_buy_5m = snap.buy_vol_5m - snap.sell_vol_5m

        if snap.buy_vol_5m < 250.0:
            return False

        wallet_tape_unavailable = False
        if max(snap.num_organic_buyers_5m, wc.tape_unique_buyers) < req_buyers:
            if not await self._birdeye.can_fetch_txs():
                wallet_tape_unavailable = True
            elif snap.buy_vol_5m >= (req_buy * 0.80) and (
                now_ts - wc.last_tape_check_ts
            ) >= self._cfg.sniper_tape_buyer_poll_cooldown_sec:
                recent_buyers, ok = await self.count_recent_unique_buyers(
                    snap, now_ts, window_seconds=300.0
                )
                wc.last_tape_check_ts = now_ts
                if ok:
                    wc.tape_unique_buyers = max(wc.tape_unique_buyers, recent_buyers)
                else:
                    wallet_tape_unavailable = True

        effective_buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
        if effective_buyers < req_buyers and wallet_tape_unavailable:
            if snap.num_traders_5m >= req_buyers and snap.num_net_buyers_5m >= req_buyers:
                effective_buyers = min(snap.num_traders_5m, snap.num_net_buyers_5m)
            elif (
                snap.num_traders_5m >= req_buyers
                and snap.buy_skew_5m >= 0.78
                and snap.num_buys_5m >= req_buyers
            ):
                effective_buyers = snap.num_traders_5m

        wc.age_minutes = wc.current_age_minutes(now_ts)
        ver_age_min = (
            max(0.0, (now_ts - wc.pump_verified_at_ts) / 60.0)
            if wc.pump_verified_at_ts > 0.0
            else None
        )
        breakdown = compute_pump_verified_score(
            mcap_usd=snap.mcap,
            net_buy_5m_usd=net_buy_5m,
            organic_buyers_5m=effective_buyers,
            buy_skew_5m=snap.buy_skew_5m,
            price_change_5m=snap.price_change_5m,
            silence_minutes=wc.silence_minutes,
            holder_count=snap.holder_count,
            pump_ath_mcap=wc.pump_ath_mcap,
            verified_age_minutes=ver_age_min,
        )

        suppressed_reason: str | None = None
        if not is_armed_window:
            if snap.price_change_5m < self._cfg.pump_verified_min_price_change_5m_pct:
                suppressed_reason = "weak_5m_impulse"
            elif snap.price_change_5m > self._cfg.pump_verified_max_price_change_5m_pct:
                suppressed_reason = "parabolic_blowoff_5m"
        else:
            expansion = snap.mcap / max(1.0, wc.entry_mcap)
            if snap.price_change_5m < 5.0 and expansion < 1.06:
                suppressed_reason = "weak_5m_impulse"

        if suppressed_reason is None and snap.buy_vol_5m < req_buy:
            suppressed_reason = "insufficient_buy_vol"
        if suppressed_reason is None and net_buy_5m < req_net:
            suppressed_reason = "insufficient_net_inflow"
        if suppressed_reason is None and effective_buyers < req_buyers:
            suppressed_reason = "insufficient_buyers"
        if (
            suppressed_reason is None
            and not is_ungraduated_curve
            and snap.top_holders_pct > max(36.0, self._cfg.sniper_max_top_holders_pct)
        ):
            suppressed_reason = "bundled_top_holders"

        req_skew = (
            0.66
            if (effective_buyers >= 12 and net_buy_5m >= 700.0)
            else (
                max(0.68, self._cfg.pump_verified_min_buy_skew_5m - 0.04)
                if is_armed_window
                else self._cfg.pump_verified_min_buy_skew_5m
            )
        )
        if suppressed_reason is None and snap.buy_skew_5m < req_skew:
            suppressed_reason = "heavy_sell_distribution"

        total_txs_5m = snap.num_buys_5m + snap.num_sells_5m
        if suppressed_reason is None and (
            (
                total_txs_5m >= 12
                and snap.num_traders_5m > 0
                and (total_txs_5m / snap.num_traders_5m) > self._cfg.sniper_max_txs_per_trader_5m
            )
            or (snap.num_traders_5m >= 6 and 0 < snap.num_net_buyers_5m < 2)
        ):
            suppressed_reason = "wash_bot_volume"

        if (
            suppressed_reason is None
            and breakdown.total_score < self._cfg.pump_verified_min_alert_score
        ):
            suppressed_reason = "score_below_sniper_min"
        if (
            suppressed_reason is None
            and not is_armed_window
            and self._cfg.pump_verified_max_alert_score > 0.0
            and breakdown.total_score > self._cfg.pump_verified_max_alert_score
        ):
            suppressed_reason = "score_above_sniper_max"

        if suppressed_reason is not None:
            if wc.armed_at_ts > 0.0 and wc.armed_lane == "pump_verified" and suppressed_reason in (
                "insufficient_net_inflow",
                "heavy_sell_distribution",
                "bundled_top_holders",
            ):
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
            if snap.buy_vol_5m >= 400.0 or suppressed_reason in (
                "score_above_sniper_max",
                "bundled_top_holders",
            ):
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    breakdown,
                    effective_buyers,
                    now_ts,
                    suppressed_reason,
                    setup_type="pump_verified",
                )
            return False

        meteora_reject_pv = await self.check_meteora_gate(wc.mint, snap, now_ts)
        if meteora_reject_pv is not None:
            self._disarm_candidate(wc)
            self._ring.pop(wc.mint, None)
            await self._store.remove_watched_candidate(wc.mint)
            await self._record_shadow_suppression(
                wc, snap, breakdown, effective_buyers, now_ts, meteora_reject_pv, setup_type="pump_verified"
            )
            return False

        if hold_sec > 0.0:
            if not is_armed_window:
                wc.armed_at_ts = now_ts
                wc.armed_mcap = snap.mcap
                wc.armed_peak_mcap = snap.mcap
                wc.armed_lane = "pump_verified"
                wc.hot_until_ts = max(wc.hot_until_ts, now_ts + 300.0)
                await self._store.upsert_watched_candidate(wc)
                logger.info(
                    "ARMED VERIFIED %s (%s) | mc=$%.0f | score=%.1f | lane=verified | holding %.0fs to confirm follow-through",
                    wc.symbol,
                    wc.mint,
                    snap.mcap,
                    breakdown.total_score,
                    hold_sec,
                )
                return False

            held_sec = now_ts - wc.armed_at_ts
            if held_sec < hold_sec:
                return False

        if (
            self._cfg.pump_verified_max_alert_score > 0.0
            and breakdown.total_score > self._cfg.pump_verified_max_alert_score
        ):
            wc.armed_at_ts = 0.0
            wc.armed_mcap = 0.0
            wc.armed_peak_mcap = 0.0
            wc.armed_lane = ""
            await self._record_shadow_suppression(
                wc,
                snap,
                breakdown,
                effective_buyers,
                now_ts,
                "score_above_sniper_max",
                setup_type="pump_verified",
            )
            return False

        if self._cfg.sniper_mode:
            tape_reject = await self.verify_pre_fire_tape(
                snap, now_ts, armed_mcap=wc.armed_mcap, lane="pump_verified", wc=wc
            )
            if tape_reject is not None:
                wc.armed_at_ts = 0.0
                wc.armed_mcap = 0.0
                wc.armed_peak_mcap = 0.0
                wc.armed_lane = ""
                await self._record_shadow_suppression(
                    wc,
                    snap,
                    breakdown,
                    effective_buyers,
                    now_ts,
                    tape_reject,
                    setup_type="pump_verified",
                )
                return False

        if not self._store.claim_alert_slot_sync(
            wc.mint, self._cfg.alert_cooldown_seconds, now_ts
        ):
            return False

        dispatched = await self._on_alert(wc, snap, breakdown)
        if not dispatched:
            self._store.release_alert_slot_sync(wc.mint)
            return False

        self._alerts_dispatched_count += 1
        wc.armed_at_ts = 0.0
        wc.armed_mcap = 0.0
        wc.armed_peak_mcap = 0.0
        wc.armed_lane = ""
        await self._store.persist_alert(
            mint=wc.mint,
            symbol=wc.symbol,
            mcap_usd=snap.mcap,
            score=breakdown.total_score,
            cooldown_seconds=self._cfg.alert_cooldown_seconds,
            now_ts=now_ts,
        )
        eff_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        await self._store.record_alert_call(
            wc=wc,
            snap=snap,
            breakdown=breakdown,
            effective_buyers_5m=effective_buyers,
            now_ts=now_ts,
            score_version=self.SCORE_VERSION,
            dispatched=True,
            suppressed_reason="",
            setup_type="pump_verified",
            effective_buyers_1h=eff_1h,
        )
        await self._notify_alert_dispatched(wc, snap, "pump_verified", now_ts)
        if self._store.cooldown_until(wc.mint) >= wc.expires_at:
            self._ring.pop(wc.mint, None)
            await self._store.remove_watched_candidate(wc.mint)
        return True
