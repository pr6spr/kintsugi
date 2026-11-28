from __future__ import annotations

from dataclasses import dataclass, field
import logging
import time
from typing import TYPE_CHECKING, Awaitable, Callable

from src.clients.wallet_tracker import (
    _SPL_TOKEN_PROGRAM,
    _TOKEN_2022_PROGRAM,
    b58decode_checked32,
    derive_ata_address,
)

if TYPE_CHECKING:
    from src.clients.jupiter import JupiterClient
    from src.clients.rpc_fallback import SolanaRpcFallback
    from src.config import ScannerConfig
    from src.state import StateStore

logger = logging.getLogger(__name__)


DumpWarningCallback = Callable[
    [str, str, int, int, float, float, float, float, str],
    Awaitable[bool],
]


@dataclass(slots=True)
class TrackedIgnitionAlert:
    mint: str
    symbol: str
    call_mcap_usd: float
    setup_type: str
    alerted_at: float
    # wallet -> list of active non-zero ATA pubkeys observed at t=0 (1 per wallet on mainnet)
    wallet_atas: dict[str, list[str]] = field(default_factory=dict)
    # wallet -> initial total UI token balance at t=0
    initial_balances: dict[str, float] = field(default_factory=dict)
    warned: bool = False


class IgnitionExitWatcher:
    """
    Zero-Birdeye-CU post-call early-exit monitor tracking top ignition buyers'
    SPL & Token-2022 ATA balances via 1 batched Alchemy `getMultipleAccounts` RPC
    call every `ignition_exit_poll_interval_sec` (default 12s) for 45 minutes.

    Detects BOTH direct DEX sells AND stealth wallet-to-wallet transfers (any
    token outflow lowers ATA balance immediately) and dispatches a one-shot
    `🚨 KINTSUGI · [DUMP WARNING]` alert when ignition wallets unload.
    """

    MAX_WALLETS_PER_ALERT = 5
    MIN_VERIFIED_HOLDING_WALLETS = 2

    def __init__(
        self,
        config: ScannerConfig,
        rpc: SolanaRpcFallback,
        jupiter: JupiterClient | None,
        on_dump_warning: DumpWarningCallback,
        store: StateStore | None = None,
    ) -> None:
        self._cfg = config
        self._rpc = rpc
        self._jupiter = jupiter
        self._on_dump_warning = on_dump_warning
        self._store = store
        self._watches: dict[str, TrackedIgnitionAlert] = {}
        self._warnings_dispatched: int = 0

    @property
    def enabled(self) -> bool:
        return bool(self._cfg.ignition_exit_watch_enabled and self._rpc.enabled)

    @property
    def active_count(self) -> int:
        return len(self._watches)

    @property
    def warnings_dispatched(self) -> int:
        return self._warnings_dispatched

    async def _sqlite_fallback_wallets(
        self,
        clean_mint: str,
        seen: set[str],
        now: float,
        limit: int,
    ) -> list[str]:
        if self._store is None or limit <= 0:
            return []
        try:
            entries = await self._store.get_mint_entry_wallets(clean_mint)
        except Exception:
            return []
        recent_cutoff = now - 3600.0
        ranked: list[tuple[int, float, float, str]] = []
        for row in entries:
            w = str(row.get("wallet") or "").strip()
            if not w or w in seen or b58decode_checked32(w) is None:
                continue
            net_usd = float(row.get("total_buy_usd") or 0.0) - float(
                row.get("total_sell_usd") or 0.0
            )
            if net_usd <= 0.0:
                continue
            fb_ts = float(row.get("first_buy_ts") or 0.0)
            is_recent = 1 if fb_ts >= recent_cutoff else 0
            ranked.append((is_recent, net_usd, fb_ts, w))
        ranked.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
        out: list[str] = []
        for _rec, _net, _fb, w in ranked:
            if w not in seen:
                seen.add(w)
                out.append(w)
                if len(out) >= limit:
                    break
        return out

    async def _snapshot_wallet_atas(
        self, wallets: list[str], clean_mint: str
    ) -> tuple[dict[str, list[str]], dict[str, float], bool]:
        wallet_ata_pairs: dict[str, list[str]] = {}
        all_atas: list[str] = []
        for w in wallets:
            atas: list[str] = []
            spl_ata = derive_ata_address(w, clean_mint, _SPL_TOKEN_PROGRAM)
            if spl_ata:
                atas.append(spl_ata)
                all_atas.append(spl_ata)
            t22_ata = derive_ata_address(w, clean_mint, _TOKEN_2022_PROGRAM)
            if t22_ata:
                atas.append(t22_ata)
                all_atas.append(t22_ata)
            if atas:
                wallet_ata_pairs[w] = atas

        if not all_atas:
            return {}, {}, False

        balances = await self._rpc.get_token_balances_batch(all_atas)
        if not balances:
            return {}, {}, False

        rpc_complete = all(ata in balances for ata in all_atas)
        active_atas: dict[str, list[str]] = {}
        init_balances: dict[str, float] = {}
        for w, atas in wallet_ata_pairs.items():
            held_atas: list[str] = []
            total_bal = 0.0
            for ata in atas:
                amt = balances.get(ata, 0.0)
                if amt > 0.0:
                    held_atas.append(ata)
                    total_bal += amt
            if total_bal > 0.0 and held_atas:
                active_atas[w] = held_atas
                init_balances[w] = total_bal
        return active_atas, init_balances, rpc_complete

    async def register_alert(
        self,
        mint: str,
        symbol: str,
        call_mcap_usd: float,
        ignition_wallets: list[str] | None = None,
        setup_type: str = "revival",
        now_ts: float | None = None,
    ) -> bool:
        """
        Snapshots initial SPL / Token-2022 ATA balances for up to 5 unique ignition
        buyers on `mint`. Falls back to `wallet_token_entries` in SQLite (preferring
        recent <=1h buyers over stale multi-day rows) when fewer than 5 wallets were
        provided or fewer than 2 initial wallets still hold tokens on-chain.
        """
        if not self.enabled:
            return False
        clean_mint = (mint or "").strip()
        if not clean_mint or b58decode_checked32(clean_mint) is None:
            return False
        clean_symbol = (symbol or clean_mint[:6]).strip()
        clean_setup = (setup_type or "revival").strip()
        now = now_ts if now_ts is not None else time.time()

        seen: set[str] = set()
        candidates: list[str] = []
        for raw in ignition_wallets or []:
            w = (raw or "").strip()
            if w and w not in seen and b58decode_checked32(w) is not None:
                seen.add(w)
                candidates.append(w)
                if len(candidates) >= self.MAX_WALLETS_PER_ALERT:
                    break

        if len(candidates) < self.MAX_WALLETS_PER_ALERT and self._store is not None:
            extra = await self._sqlite_fallback_wallets(
                clean_mint,
                seen,
                now,
                self.MAX_WALLETS_PER_ALERT - len(candidates),
            )
            candidates.extend(extra)

        if len(candidates) < self.MIN_VERIFIED_HOLDING_WALLETS:
            logger.info(
                "IGNITION EXIT WATCH skipped %s (%s) | candidates=%d | holding=0 | rpc_ok=n/a | lane=%s",
                clean_symbol,
                clean_mint,
                len(candidates),
                clean_setup,
            )
            return False

        active_atas, init_balances, rpc_ok = await self._snapshot_wallet_atas(
            candidates, clean_mint
        )
        total_checked = len(candidates)

        if (
            len(init_balances) < self.MIN_VERIFIED_HOLDING_WALLETS
            and self._store is not None
        ):
            retry_wallets = await self._sqlite_fallback_wallets(
                clean_mint, seen, now, self.MAX_WALLETS_PER_ALERT
            )
            if retry_wallets:
                more_atas, more_bals, retry_rpc_ok = await self._snapshot_wallet_atas(
                    retry_wallets, clean_mint
                )
                total_checked += len(retry_wallets)
                rpc_ok = rpc_ok and retry_rpc_ok
                for w, atas in more_atas.items():
                    if len(init_balances) >= self.MAX_WALLETS_PER_ALERT:
                        break
                    if w not in init_balances:
                        active_atas[w] = atas
                        init_balances[w] = more_bals[w]

        if len(init_balances) < self.MIN_VERIFIED_HOLDING_WALLETS:
            logger.info(
                "IGNITION EXIT WATCH skipped %s (%s) | candidates=%d | holding=%d | rpc_ok=%s | lane=%s",
                clean_symbol,
                clean_mint,
                total_checked,
                len(init_balances),
                rpc_ok,
                clean_setup,
            )
            return False

        max_active = max(1, int(self._cfg.ignition_exit_max_active_alerts))
        if clean_mint not in self._watches and len(self._watches) >= max_active:
            oldest_mint = min(
                self._watches, key=lambda m: self._watches[m].alerted_at
            )
            self._watches.pop(oldest_mint, None)

        self._watches[clean_mint] = TrackedIgnitionAlert(
            mint=clean_mint,
            symbol=clean_symbol,
            call_mcap_usd=max(0.0, float(call_mcap_usd or 0.0)),
            setup_type=clean_setup,
            alerted_at=now,
            wallet_atas=active_atas,
            initial_balances=init_balances,
            warned=False,
        )
        logger.info(
            "IGNITION EXIT WATCH registered %s (%s) | wallets=%d | call_mc=$%.0f | lane=%s",
            clean_symbol,
            clean_mint,
            len(init_balances),
            call_mcap_usd,
            clean_setup,
        )
        return True

    async def poll_once(self, now_ts: float | None = None) -> int:
        """
        Prunes expired/warned watches, packs ALL active alerts' tracked ATAs into
        1 batched `getMultipleAccounts` RPC call (<= 100 ATAs), and dispatches a
        one-shot `🚨 [DUMP WARNING]` whenever ignition wallets unload.
        """
        if not self.enabled or not self._watches:
            return 0
        now = now_ts if now_ts is not None else time.time()

        max_dur = max(60.0, float(self._cfg.ignition_exit_watch_duration_sec))
        for m in list(self._watches.keys()):
            w = self._watches[m]
            if w.warned or (now - w.alerted_at) > max_dur:
                self._watches.pop(m, None)

        if not self._watches:
            return 0

        all_atas: list[str] = []
        for watch in self._watches.values():
            for atas in watch.wallet_atas.values():
                all_atas.extend(atas)

        if not all_atas:
            return 0

        balances = await self._rpc.get_token_balances_batch(all_atas)
        if not balances:
            return 0

        min_elapsed = max(0.0, float(self._cfg.ignition_exit_min_elapsed_sec))
        min_dumped = max(1, int(self._cfg.ignition_exit_min_wallets_dumped))
        wallet_dump_frac = max(0.05, min(1.0, float(self._cfg.ignition_exit_wallet_dump_frac)))
        combined_dump_frac = max(
            0.05, min(1.0, float(self._cfg.ignition_exit_combined_dump_frac))
        )

        to_warn: list[tuple[TrackedIgnitionAlert, int, int, float, float]] = []
        for mint in list(self._watches.keys()):
            watch = self._watches.get(mint)
            if watch is None or watch.warned:
                continue

            # Abort evaluation for this watch if any tracked ATA was omitted due to RPC error
            missing_data = False
            cur_by_wallet: dict[str, float] = {}
            for wallet, atas in watch.wallet_atas.items():
                w_cur = 0.0
                for ata in atas:
                    if ata not in balances:
                        missing_data = True
                        break
                    w_cur += balances[ata]
                if missing_data:
                    break
                cur_by_wallet[wallet] = w_cur
            if missing_data:
                continue

            total_wallets = len(watch.initial_balances)
            if total_wallets < self.MIN_VERIFIED_HOLDING_WALLETS:
                continue

            dumped_wallets = 0
            combined_init = 0.0
            combined_cur = 0.0
            for wallet, init_bal in watch.initial_balances.items():
                if init_bal <= 0.0:
                    continue
                cur_bal = cur_by_wallet.get(wallet, 0.0)
                combined_init += init_bal
                combined_cur += cur_bal
                wallet_drop = max(0.0, min(1.0, 1.0 - (cur_bal / init_bal)))
                if wallet_drop >= wallet_dump_frac:
                    dumped_wallets += 1

            if combined_init <= 0.0:
                continue

            combined_drop = max(0.0, min(1.0, 1.0 - (combined_cur / combined_init)))
            elapsed = max(0.0, now - watch.alerted_at)
            if elapsed < min_elapsed:
                continue

            triggered = (dumped_wallets >= min_dumped) or (
                dumped_wallets >= 1 and combined_drop >= combined_dump_frac
            )
            if triggered:
                # Claim one-shot flag synchronously BEFORE awaiting network I/O
                watch.warned = True
                self._watches.pop(mint, None)
                to_warn.append(
                    (watch, dumped_wallets, total_wallets, combined_drop * 100.0, elapsed)
                )

        if not to_warn:
            return 0

        live_snaps = {}
        if self._jupiter is not None:
            try:
                live_snaps = await self._jupiter.get_by_mints([item[0].mint for item in to_warn])
            except Exception as exc:
                logger.debug(
                    "Jupiter lookup skipped during dump warning: %s", type(exc).__name__
                )

        sent_count = 0
        for watch, dumped_cnt, total_cnt, drop_pct, elapsed in to_warn:
            snap = live_snaps.get(watch.mint)
            now_mcap = float(snap.mcap) if (snap is not None and snap.mcap > 0.0) else 0.0
            try:
                ok = await self._on_dump_warning(
                    watch.mint,
                    watch.symbol,
                    dumped_cnt,
                    total_cnt,
                    drop_pct,
                    watch.call_mcap_usd,
                    now_mcap,
                    elapsed,
                    watch.setup_type,
                )
                if ok:
                    sent_count += 1
                    self._warnings_dispatched += 1
            except Exception as exc:
                logger.warning(
                    "Failed to dispatch dump warning for %s: %s",
                    watch.mint,
                    type(exc).__name__,
                )
        return sent_count
