from __future__ import annotations

import asyncio
from collections import OrderedDict
import json
import logging
import time
from typing import TYPE_CHECKING, Any, Awaitable, Callable
from pydantic import SecretStr
import websockets

from src.clients.wallet_intelligence import KNOWN_CEX_FUNDERS
from src.clients.wallet_tracker import TrackedWalletChecker, b58decode_checked32
from src.models import TokenSnapshot, WatchedCandidate
from src.scoring.revival_score import RevivalScoreBreakdown

if TYPE_CHECKING:
    from src.clients.ignition_exit_watcher import IgnitionExitWatcher
    from src.clients.jupiter import JupiterClient
    from src.clients.rpc_fallback import SolanaRpcFallback
    from src.clients.wallet_intelligence import WalletIntelligenceEngine
    from src.config import ScannerConfig
    from src.state import StateStore
    from src.watcher import RevivalWatcher

logger = logging.getLogger(__name__)

SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"


def _describe_ws_error(exc: BaseException) -> str:
    """Returns a credential-safe short error label (never includes URLs or API keys)."""
    resp = getattr(exc, "response", None)
    status = getattr(resp, "status_code", None)
    if status is not None:
        return f"{type(exc).__name__} HTTP {status}"
    return type(exc).__name__


def derive_alchemy_wss_url(rpc_url: SecretStr) -> str:
    """Derives `wss://` endpoint in memory from `ALCHEMY_RPC_URL` without ever logging it."""
    raw = rpc_url.get_secret_value().strip()
    if not raw or "your-key" in raw or "[REDACTED]" in raw:
        return ""
    if raw.startswith("wss://") or raw.startswith("ws://"):
        return raw
    if raw.startswith("https://"):
        return "wss://" + raw[len("https://") :]
    if raw.startswith("http://"):
        return "ws://" + raw[len("http://") :]
    return ""


def parse_extra_alpha_wallets(raw: str) -> list[str]:
    """Parses comma-separated Base58 wallet pubkeys (optionally `Label:Address`)."""
    out: list[str] = []
    seen: set[str] = set()
    if not raw or not raw.strip():
        return out
    for chunk in raw.split(","):
        item = chunk.strip()
        if not item:
            continue
        addr = item.split(":", 1)[1].strip() if ":" in item else item
        if addr and addr not in seen and b58decode_checked32(addr) is not None:
            seen.add(addr)
            out.append(addr)
    return out


class AlphaWalletStream:
    """
    Zero-Birdeye-CU real-time alpha-wallet trade stream over Alchemy Solana WSS
    (`logsSubscribe` with `mentions: [wallet]`):
      - Monitors up to `alpha_stream_max_wallets` (default 25) promoted SQLite `alpha`
        wallets union optional `ALPHA_WALLETS_EXTRA`, refreshing every 10 minutes.
      - 0-RPC pre-filter drops failed txs (`err != None`) and non-SPL/Token-2022 txs.
      - Verifies buys (`sol_spent >= 0.15 SOL`) via `rpc.parse_wallet_token_buys()`.
      - On 1st qualifying alpha buy on a >=90m, $1.8k-$30k clean non-Meteora token:
        instantly enrolls/promotes into `RevivalWatcher`'s 3s Hot Watchlist
        (`source_tag = "alpha_stream"`, incrementing `wc.alpha_wallet_hits`).
      - On >=2 distinct alpha wallets buying within 10m (deduplicated by private non-CEX
        `funding_root` to block sybil self-triggers): dispatches `🧠 [ALPHA CONVERGENCE]`,
        records `setup_type = "alpha_convergence"`, and registers with `IgnitionExitWatcher`.
    """

    MAX_SEEN_SIGS = 4096
    MAX_TRACKED_MINTS = 2000

    def __init__(
        self,
        config: ScannerConfig,
        rpc: SolanaRpcFallback,
        jupiter: JupiterClient,
        store: StateStore,
        wallet_intel: WalletIntelligenceEngine,
        watcher: RevivalWatcher,
        on_alpha_alert: Callable[
            [WatchedCandidate, TokenSnapshot, RevivalScoreBreakdown], Awaitable[bool]
        ],
        wallet_tracker: TrackedWalletChecker | None = None,
        exit_watcher: IgnitionExitWatcher | None = None,
    ) -> None:
        self._cfg = config
        self._rpc = rpc
        self._jupiter = jupiter
        self._store = store
        self._wallet_intel = wallet_intel
        self._watcher = watcher
        self._on_alpha_alert = on_alpha_alert
        self._wallet_tracker = wallet_tracker
        self._exit_watcher = exit_watcher

        self._stop_event = asyncio.Event()
        self._ws_connected: bool = False
        self._sub_id_to_wallet: dict[int, str] = {}
        self._wallet_to_sub_id: dict[str, int] = {}
        # req_id -> (wallet, sent_monotonic_ts)
        self._pending_sub_reqs: dict[int, tuple[str, float]] = {}
        self._desired_wallets: set[str] = set()
        self._next_req_id: int = 1
        self._seen_sigs: OrderedDict[tuple[str, str], None] = OrderedDict()
        # mint -> {wallet: (cumulative_sol_spent, last_buy_ts)}
        self._recent_buys: dict[str, dict[str, tuple[float, float]]] = {}
        # wallet -> (funding_root, expires_ts)
        self._funder_cache: dict[str, tuple[str, float]] = {}
        self._tx_sem = asyncio.Semaphore(4)
        self._in_flight: set[asyncio.Task[None]] = set()
        self._convergence_alerts_count: int = 0

    @property
    def ws_healthy(self) -> bool:
        return self._ws_connected

    @property
    def subscribed_wallet_count(self) -> int:
        if self._wallet_to_sub_id:
            return len(self._wallet_to_sub_id)
        if self._desired_wallets:
            return sum(
                1 for w, _ts in self._pending_sub_reqs.values() if w in self._desired_wallets
            )
        return len(self._pending_sub_reqs)

    @property
    def convergence_alerts_count(self) -> int:
        return self._convergence_alerts_count

    def stop(self) -> None:
        self._stop_event.set()

    def register_subscription(self, sub_id: int, wallet: str) -> None:
        clean = (wallet or "").strip()
        if not clean:
            return
        old_id = self._wallet_to_sub_id.get(clean)
        if old_id is not None and old_id != sub_id:
            self._sub_id_to_wallet.pop(old_id, None)
        self._sub_id_to_wallet[sub_id] = clean
        self._wallet_to_sub_id[clean] = sub_id

    def resolve_target_wallets(self) -> list[str]:
        max_w = max(1, int(self._cfg.alpha_stream_max_wallets))
        merged: list[str] = []
        seen: set[str] = set()
        for w in parse_extra_alpha_wallets(self._cfg.alpha_wallets_extra):
            if w not in seen:
                seen.add(w)
                merged.append(w)
                if len(merged) >= max_w:
                    return merged
        for w in self._wallet_intel.get_top_alpha_wallets(limit=max_w):
            if w not in seen and b58decode_checked32(w) is not None:
                seen.add(w)
                merged.append(w)
                if len(merged) >= max_w:
                    break
        return merged

    def _mark_sig_seen(self, signature: str, wallet: str) -> bool:
        key = (signature, wallet)
        if key in self._seen_sigs:
            return False
        self._seen_sigs[key] = None
        if len(self._seen_sigs) > self.MAX_SEEN_SIGS:
            self._seen_sigs.popitem(last=False)
        return True

    async def _resolve_funding_root(self, wallet: str, now_ts: float) -> str:
        cached_intel = self._wallet_intel.get_funding_root(wallet)
        if cached_intel:
            return cached_intel
        cached_local = self._funder_cache.get(wallet)
        if cached_local is not None and now_ts < cached_local[1]:
            return cached_local[0]
        if len(self._funder_cache) > 2000:
            self._funder_cache = {
                k: v for k, v in self._funder_cache.items() if now_ts < v[1]
            }
        funder = ""
        if self._rpc.enabled:
            try:
                funder = await self._rpc.get_wallet_funding_root(wallet)
            except Exception:
                funder = ""
        if funder:
            try:
                await self._wallet_intel.cache_funding_root(wallet, funder, now_ts=now_ts)
            except Exception:
                pass
        ttl = 3600.0 if funder else 900.0
        self._funder_cache[wallet] = (funder, now_ts + ttl)
        return funder

    def _compute_convergence_breakdown(
        self,
        snap: TokenSnapshot,
        alpha_wallet_count: int,
        total_sol_spent: float,
    ) -> RevivalScoreBreakdown:
        buyers_pts = round(min(22.0, alpha_wallet_count * 8.0), 1)
        inflow_pts = round(min(28.0, total_sol_spent * 8.0), 1)
        skew_pts = round(8.0 * max(0.0, min(1.0, (snap.buy_skew_5m - 0.50) / 0.45)), 1)
        community_pts = round(min(8.0, max(0, snap.holder_count) / 25.0), 1)
        raw_total = (
            70.0
            + min(12.0, max(0, alpha_wallet_count - 2) * 6.0)
            + min(8.0, total_sol_spent * 2.5)
            + min(5.0, max(0, snap.holder_count - 25) / 50.0)
        )
        total_score = round(max(65.0, min(95.0, raw_total)), 1)
        mc_span = max(1000.0, self._cfg.alpha_convergence_max_mcap_usd - 5500.0)
        ext_mcap = 40.0 * max(0.0, min(1.0, (snap.mcap - 5500.0) / mc_span))
        ext_5m = 20.0 * max(0.0, min(1.0, (snap.price_change_5m - 35.0) / 65.0))
        ext_risk = round(max(0.0, min(100.0, ext_mcap + ext_5m)), 1)
        return RevivalScoreBreakdown(
            dormancy_pts=0.0,
            buyers_pts=buyers_pts,
            skew_pts=skew_pts,
            catalyst_pts=0.0,
            total_score=total_score,
            label="ALPHA CONVERGENCE",
            inflow_pts=inflow_pts,
            velocity_pts=0.0,
            mcap_pts=0.0,
            community_pts=community_pts,
            quality_score=total_score,
            extension_risk=ext_risk,
        )

    def _prune_recent_buys(self, now_ts: float) -> None:
        win = max(60.0, float(self._cfg.alpha_convergence_window_sec))
        for m in list(self._recent_buys.keys()):
            sub = self._recent_buys[m]
            for w in list(sub.keys()):
                if (now_ts - sub[w][1]) > win:
                    sub.pop(w, None)
            if not sub:
                self._recent_buys.pop(m, None)
        while len(self._recent_buys) > self.MAX_TRACKED_MINTS:
            oldest = next(iter(self._recent_buys))
            self._recent_buys.pop(oldest, None)

    async def handle_ws_message(
        self,
        msg: dict[str, Any],
        now_ts: float | None = None,
        ws: Any = None,
    ) -> bool:
        if not isinstance(msg, dict):
            return False
        if "id" in msg and ("result" in msg or "error" in msg) and msg.get("method") is None:
            req_id = msg.get("id")
            if isinstance(req_id, int) and req_id in self._pending_sub_reqs:
                wallet, _sent_ts = self._pending_sub_reqs.pop(req_id)
                result = msg.get("result")
                if isinstance(result, int):
                    if self._desired_wallets and wallet not in self._desired_wallets:
                        if ws is not None:
                            try:
                                unsub_req_id = self._next_req_id
                                self._next_req_id += 1
                                await ws.send(
                                    json.dumps(
                                        {
                                            "jsonrpc": "2.0",
                                            "id": unsub_req_id,
                                            "method": "logsUnsubscribe",
                                            "params": [result],
                                        }
                                    )
                                )
                            except Exception:
                                pass
                    else:
                        self.register_subscription(result, wallet)
                elif "error" in msg:
                    err_obj = msg.get("error")
                    err_code = err_obj.get("code") if isinstance(err_obj, dict) else None
                    logger.warning(
                        "AlphaWalletStream logsSubscribe rejected for %s..%s (code=%s)",
                        wallet[:4],
                        wallet[-4:],
                        err_code,
                    )
            return False
        if msg.get("method") == "logsNotification":
            return await self.handle_logs_notification(msg, now_ts=now_ts)
        return False

    async def handle_logs_notification(
        self, msg: dict[str, Any], now_ts: float | None = None
    ) -> bool:
        """
        Processes one Alchemy `logsNotification` frame:
          1) 0-RPC pre-filter drops failed txs (`err != None`) and non-SPL/Token-2022 txs.
          2) Parses exact non-quote token buys via `rpc.parse_wallet_token_buys()`.
          3) Enrolls/promotes on 1st alpha buy and checks multi-wallet convergence.
        """
        params = msg.get("params")
        if not isinstance(params, dict):
            return False
        sub_id = params.get("subscription")
        if not isinstance(sub_id, int):
            return False
        wallet = self._sub_id_to_wallet.get(sub_id)
        if not wallet:
            return False

        result = params.get("result")
        val = result.get("value") if isinstance(result, dict) else None
        if not isinstance(val, dict):
            return False

        # 0-RPC Log Pre-Filter: drop errored transactions and non-token logs immediately
        if val.get("err") is not None:
            return False
        sig = str(val.get("signature") or "").strip()
        if not sig:
            return False
        logs = val.get("logs") or []
        if not isinstance(logs, list) or not any(
            isinstance(line, str)
            and (SPL_TOKEN_PROGRAM_ID in line or TOKEN_2022_PROGRAM_ID in line)
            for line in logs
        ):
            return False

        if not self._mark_sig_seen(sig, wallet):
            return False

        now = now_ts if now_ts is not None else time.time()
        buys = await self._rpc.parse_wallet_token_buys(sig, wallet)
        if not buys:
            return False

        min_sol = max(0.0, float(self._cfg.alpha_stream_min_buy_sol))
        processed_any = False
        for mint, tok_delta, sol_spent in buys:
            if tok_delta <= 0.0 or sol_spent < min_sol:
                continue
            ok = await self._process_alpha_buy(mint, wallet, sol_spent, now_ts=now)
            if ok:
                processed_any = True
        return processed_any

    async def _process_alpha_buy(
        self,
        mint: str,
        wallet: str,
        sol_spent: float,
        now_ts: float,
    ) -> bool:
        if self._store.should_skip_fast(mint, now_ts):
            return False

        snaps = await self._jupiter.get_by_mints([mint])
        snap = snaps.get(mint)
        if snap is None:
            return False

        sym_clean = (snap.symbol or "").strip()
        name_clean = (snap.name or "").strip()
        if not sym_clean or (sym_clean.upper() == "UNKNOWN" and not name_clean):
            return False

        age_min = snap.age_minutes(now_ts)
        if age_min is None or age_min < self._cfg.min_token_age_minutes:
            if (
                snap.created_at_ts is not None
                and age_min is not None
                and age_min < self._cfg.min_token_age_minutes
            ):
                self._store.mark_young_fast(
                    mint, snap.created_at_ts, self._cfg.min_token_age_minutes
                )
            return False

        if (
            snap.mcap < self._cfg.min_market_cap_usd
            or snap.mcap > self._cfg.alpha_convergence_max_mcap_usd
        ):
            return False
        is_ungraduated_curve = bool(snap.launchpad and not snap.graduated_pool)
        if not is_ungraduated_curve and snap.liquidity < self._cfg.min_liquidity_usd:
            return False
        if not snap.mint_authority_disabled or not snap.freeze_authority_disabled:
            return False
        if (
            self._cfg.avoid_meteora
            and snap.is_meteora_launchpad
            and not self._cfg.meteora_quote_gate_enabled
        ):
            return False
        if snap.dev_balance_pct > self._cfg.max_dev_balance_pct:
            return False

        # Update rolling convergence window
        self._prune_recent_buys(now_ts)
        mint_buf = self._recent_buys.setdefault(mint, {})
        is_new_wallet = wallet not in mint_buf
        prev_sol = mint_buf[wallet][0] if not is_new_wallet else 0.0
        mint_buf[wallet] = (prev_sol + sol_spent, now_ts)

        # 1st (and every new distinct) alpha buy -> instant 3s Hot Watchlist promotion
        wc = await self._watcher.enroll_alpha_stream_candidate(
            snap=snap,
            age_minutes=age_min,
            alpha_wallet=wallet,
            is_new_wallet=is_new_wallet,
            now_ts=now_ts,
        )

        # Evaluate multi-wallet convergence (>= alpha_convergence_min_wallets)
        min_wallets = max(2, int(self._cfg.alpha_convergence_min_wallets))
        active_snapshot = dict(mint_buf)
        if len(active_snapshot) < min_wallets:
            return True

        # Deduplicate split-wallet sybils sharing the exact same private non-CEX funding root
        # (CEX hot wallets remain independent per wallet)
        entity_best_wallet: dict[str, tuple[str, float]] = {}
        entity_sol_sum: dict[str, float] = {}
        for w, (w_sol, _w_ts) in active_snapshot.items():
            funder = await self._resolve_funding_root(w, now_ts)
            if funder and funder not in KNOWN_CEX_FUNDERS:
                ekey = f"funder:{funder}"
            else:
                ekey = f"wallet:{w}"
            entity_sol_sum[ekey] = entity_sol_sum.get(ekey, 0.0) + w_sol
            prev_rep = entity_best_wallet.get(ekey)
            if prev_rep is None or w_sol > prev_rep[1]:
                entity_best_wallet[ekey] = (w, w_sol)

        independent_count = len(entity_best_wallet)
        if independent_count < min_wallets:
            logger.debug(
                "Alpha convergence blocked on %s (%s): %d wallet(s) collapsed to %d funding root(s)",
                snap.symbol,
                mint,
                len(active_snapshot),
                independent_count,
            )
            return True

        # Convergence safety & quality gates
        if self._store.is_on_cooldown(mint, now_ts) or self._store.is_rejected(mint, now_ts):
            return True
        if snap.holder_count < self._cfg.alpha_convergence_min_holders:
            return True
        if snap.top_holders_pct > self._cfg.alpha_convergence_max_top_holders_pct:
            return True
        if self._cfg.avoid_meteora:
            meteora_reject = await self._watcher.check_meteora_gate(mint, snap, now_ts)
            if meteora_reject is not None:
                return True
        if self._wallet_tracker is not None and self._wallet_tracker.enabled:
            presence = await self._wallet_tracker.check_mint(mint, snap)
            if presence.is_bundled_overhang:
                return True

        ranked_entities = sorted(
            entity_best_wallet.items(),
            key=lambda kv: entity_sol_sum.get(kv[0], 0.0),
            reverse=True,
        )
        rep_wallets = [rep_w for _ekey, (rep_w, _w_sol) in ranked_entities]
        total_sol = sum(entity_sol_sum.values())

        if wc is None:
            wc = WatchedCandidate(
                mint=mint,
                symbol=snap.symbol,
                name=snap.name,
                created_at_ts=snap.created_at_ts,
                age_minutes=age_min,
                enrolled_at=now_ts,
                expires_at=now_ts + self._cfg.watch_ttl_seconds,
                hot_until_ts=now_ts + self._cfg.watch_hot_window_seconds,
                entry_mcap=max(1.0, snap.mcap),
                silence_minutes=0.0,
                source_tag="alpha_stream",
                initial_holders=snap.holder_count,
                initial_top_holders_pct=snap.top_holders_pct,
                observed_peak_mcap=snap.mcap,
            )

        wc.alpha_wallet_hits = max(wc.alpha_wallet_hits, independent_count)
        wc.alpha_sol_spent = round(total_sol, 3)
        wc.alpha_wallets = rep_wallets[:5]
        rep_sol_map = {
            rep_w: entity_sol_sum.get(ekey, 0.0)
            for ekey, (rep_w, _w_sol) in ranked_entities
        }
        pinned_extra = set(parse_extra_alpha_wallets(self._cfg.alpha_wallets_extra))
        wc.alpha_wallet_summaries = self._wallet_intel.format_alpha_wallet_summaries(
            rep_wallets,
            sol_by_wallet=rep_sol_map,
            pinned_wallets=pinned_extra,
            limit=4,
        )
        wc.ignition_wallets = rep_wallets[:5]

        breakdown = self._compute_convergence_breakdown(snap, independent_count, total_sol)

        # Synchronous atomic alert lock BEFORE awaiting Telegram I/O
        if not self._store.claim_alert_slot_sync(
            mint, self._cfg.alert_cooldown_seconds, now_ts
        ):
            return True

        dispatched = await self._on_alpha_alert(wc, snap, breakdown)
        if not dispatched:
            self._store.release_alert_slot_sync(mint)
            return True

        self._convergence_alerts_count += 1
        self._recent_buys.pop(mint, None)
        await self._store.persist_alert(
            mint=mint,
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
            effective_buyers_5m=max(snap.num_organic_buyers_5m, independent_count),
            now_ts=now_ts,
            score_version=self._watcher.SCORE_VERSION,
            dispatched=True,
            suppressed_reason="",
            setup_type="alpha_convergence",
        )
        if self._exit_watcher is not None:
            try:
                await self._exit_watcher.register_alert(
                    mint=mint,
                    symbol=wc.symbol,
                    call_mcap_usd=snap.mcap,
                    ignition_wallets=list(wc.ignition_wallets),
                    setup_type="alpha_convergence",
                    now_ts=now_ts,
                )
            except Exception as exc:
                logger.warning(
                    "IgnitionExitWatcher registration failed for %s: %s",
                    mint,
                    type(exc).__name__,
                )
        logger.info(
            "ALPHA CONVERGENCE FIRED %s (%s) | wallets=%d | sol=%.2f | mc=$%.0f | score=%.1f",
            snap.symbol,
            mint,
            independent_count,
            total_sol,
            snap.mcap,
            breakdown.total_score,
        )
        return True

    async def _sleep_until_stop(self, seconds: float) -> bool:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.1, seconds))
            return True
        except asyncio.TimeoutError:
            return False

    def _spawn_notification_task(self, msg: dict[str, Any]) -> None:
        async def _runner() -> None:
            async with self._tx_sem:
                try:
                    await self.handle_logs_notification(msg)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug(
                        "AlphaWalletStream notification handler error: %s",
                        type(exc).__name__,
                    )

        task = asyncio.create_task(_runner())
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)

    async def _sync_subscriptions(
        self, ws: Any, desired_wallets: list[str], *, initial: bool = False
    ) -> None:
        now_m = time.monotonic()
        desired_set = set(desired_wallets)
        self._desired_wallets = set(desired_set)

        # Prune only time-stale pending requests (>60s without reply); retain recently
        # removed wallets in `_pending_sub_reqs` so late `logsSubscribe` replies are
        # immediately matched and unsubscribed in `handle_ws_message()` instead of leaking.
        for req_id, (_pw, sent_m) in list(self._pending_sub_reqs.items()):
            if (now_m - sent_m) > 60.0:
                self._pending_sub_reqs.pop(req_id, None)

        current_set = set(self._wallet_to_sub_id.keys()) | {
            pw for pw, _ts in self._pending_sub_reqs.values()
        }

        # Unsubscribe wallets that dropped out of top N
        removed = 0
        for w in list(self._wallet_to_sub_id.keys()):
            if w not in desired_set:
                sub_id = self._wallet_to_sub_id.pop(w, None)
                if sub_id is not None:
                    self._sub_id_to_wallet.pop(sub_id, None)
                    req_id = self._next_req_id
                    self._next_req_id += 1
                    await ws.send(
                        json.dumps(
                            {
                                "jsonrpc": "2.0",
                                "id": req_id,
                                "method": "logsUnsubscribe",
                                "params": [sub_id],
                            }
                        )
                    )
                    removed += 1

        # Subscribe new alpha wallets
        added = 0
        for w in desired_wallets:
            if w in current_set:
                continue
            req_id = self._next_req_id
            self._next_req_id += 1
            self._pending_sub_reqs[req_id] = (w, now_m)
            await ws.send(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "method": "logsSubscribe",
                        "params": [
                            {"mentions": [w]},
                            {"commitment": "confirmed"},
                        ],
                    }
                )
            )
            added += 1

        if initial:
            logger.info(
                "AlphaWalletStream subscribed to %d alpha wallet(s) on Alchemy WSS",
                len(desired_wallets),
            )
        elif added > 0 or removed > 0:
            logger.info(
                "AlphaWalletStream refreshed subscriptions: %d alpha wallet(s) active (+%d added, -%d removed)",
                len(desired_wallets),
                added,
                removed,
            )

    async def run_forever(self) -> None:
        if not self._cfg.alpha_stream_enabled:
            logger.info("AlphaWalletStream disabled via config.")
            return
        wss_url = derive_alchemy_wss_url(self._cfg.alchemy_rpc_url)
        if not wss_url:
            logger.info(
                "AlphaWalletStream skipped: ALCHEMY_RPC_URL not configured."
            )
            return

        backoff = 2.0
        refresh_interval = max(
            30.0, float(self._cfg.alpha_stream_refresh_interval_sec)
        )
        while not self._stop_event.is_set():
            desired = self.resolve_target_wallets()
            if not desired:
                if await self._sleep_until_stop(min(60.0, refresh_interval)):
                    break
                continue

            try:
                async with websockets.connect(
                    wss_url,
                    open_timeout=10,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_queue=1024,
                ) as ws:
                    self._sub_id_to_wallet.clear()
                    self._wallet_to_sub_id.clear()
                    self._pending_sub_reqs.clear()
                    self._ws_connected = True
                    backoff = 2.0

                    await self._sync_subscriptions(ws, desired, initial=True)
                    last_refresh = time.monotonic()

                    while not self._stop_event.is_set():
                        now_m = time.monotonic()
                        if (now_m - last_refresh) >= refresh_interval:
                            last_refresh = now_m
                            refreshed = self.resolve_target_wallets()
                            await self._sync_subscriptions(
                                ws, refreshed, initial=False
                            )

                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
                        except asyncio.TimeoutError:
                            continue

                        try:
                            msg = json.loads(raw)
                        except (TypeError, ValueError):
                            continue
                        if not isinstance(msg, dict):
                            continue

                        if msg.get("method") == "logsNotification":
                            self._spawn_notification_task(msg)
                        else:
                            await self.handle_ws_message(msg, ws=ws)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws_connected = False
                if self._stop_event.is_set():
                    break
                logger.warning(
                    "AlphaWalletStream WSS disconnected (%s); reconnecting in %.1fs",
                    _describe_ws_error(exc),
                    backoff,
                )
                if await self._sleep_until_stop(backoff):
                    break
                backoff = min(60.0, backoff * 2.0)
            finally:
                self._ws_connected = False
                self._sub_id_to_wallet.clear()
                self._wallet_to_sub_id.clear()
                self._pending_sub_reqs.clear()
                self._desired_wallets.clear()

        if self._in_flight:
            for t in list(self._in_flight):
                t.cancel()
            await asyncio.gather(*list(self._in_flight), return_exceptions=True)
            self._in_flight.clear()
