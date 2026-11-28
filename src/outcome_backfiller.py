from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from src.clients.jupiter import JupiterClient
    from src.clients.wallet_intelligence import WalletIntelligenceEngine
    from src.state import StateStore

logger = logging.getLogger(__name__)


class OutcomeBackfiller:
    """
    Zero-Birdeye-CU background outcome tracker running every 5m:
      - Queries unfinalized `alert_call_log` rows from the past 6h..12h (both
        `dispatched = 1` AND `dispatched = 0` suppressed counterfactuals).
      - Batch-fetches live prices/MCaps via Jupiter `get_by_mints` in chunks of 100.
      - Persists running `peak_15m_x`, `peak_1h_x`, `peak_6h_x`, `close_3h_x`, and
        `outcome_finalized` back into `alert_call_log`.
      - When a row crosses +1h or +6h with `peak_6h_x >= 2.0`, triggers
        `WalletIntelligenceEngine.recompute_reputation_from_outcomes` so alpha-wallet
        rankings continuously self-update with zero manual intervention.
    """

    def __init__(
        self,
        store: StateStore,
        jupiter: JupiterClient,
        wallet_intel: WalletIntelligenceEngine | None = None,
    ) -> None:
        self._store = store
        self._jupiter = jupiter
        self._wallet_intel = wallet_intel

    async def run_once(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        pending = await self._store.get_pending_outcome_calls(now_ts=now)
        if not pending:
            return 0

        mints = list(dict.fromkeys(str(r["mint"]) for r in pending if r.get("mint")))
        snapshots = await self._jupiter.get_by_mints(mints)

        updates: list[tuple[float | None, float | None, float | None, float | None, int, int]] = []
        intel_triggers: dict[str, float] = {}

        for row in pending:
            row_id = int(row["id"])
            mint = str(row["mint"])
            alerted_at = float(row["alerted_at"])
            elapsed = max(0.0, now - alerted_at)
            entry_mc = float(row["mcap_usd"] or 0.0)
            entry_px = float(row["usd_price"] or 0.0)

            p15 = row["peak_15m_x"]
            p1h = row["peak_1h_x"]
            p6h = row["peak_6h_x"]
            c3h = row["close_3h_x"]
            finalized = 1 if elapsed >= 6.0 * 3600.0 else 0

            snap = snapshots.get(mint)
            mult: float | None = None
            if snap is not None:
                if entry_mc > 0.0 and snap.mcap > 0.0:
                    mult = round(snap.mcap / entry_mc, 4)
                elif entry_px > 0.0 and snap.usd_price > 0.0:
                    mult = round(snap.usd_price / entry_px, 4)

            if mult is not None and mult > 0.0:
                if elapsed <= 900.0 + 300.0:
                    p15 = mult if p15 is None else max(float(p15), mult)
                if elapsed <= 3600.0 + 300.0:
                    p1h = mult if p1h is None else max(float(p1h), mult)
                p6h = mult if p6h is None else max(float(p6h), mult)
                if 3.0 * 3600.0 <= elapsed <= 3.5 * 3600.0 and c3h is None:
                    c3h = mult

            # Only write row if we observed a snapshot or reached finalization
            if mult is not None or finalized == 1:
                updates.append(
                    (
                        float(p15) if p15 is not None else None,
                        float(p1h) if p1h is not None else None,
                        float(p6h) if p6h is not None else None,
                        float(c3h) if c3h is not None else None,
                        finalized,
                        row_id,
                    )
                )

            peak_best = float(p6h) if p6h is not None else (float(p1h) if p1h is not None else 0.0)
            if elapsed >= 3600.0 and peak_best >= 2.0:
                prev_best = intel_triggers.get(mint, 0.0)
                if peak_best > prev_best:
                    intel_triggers[mint] = peak_best

        if updates:
            await self._store.update_call_outcomes(updates)

        if self._wallet_intel is not None and intel_triggers:
            for mint, peak_x in intel_triggers.items():
                try:
                    await self._wallet_intel.recompute_reputation_from_outcomes(
                        mint, peak_x, now_ts=now
                    )
                except Exception as exc:
                    logger.debug(
                        "Wallet intel outcome update failed safely for %s: %s",
                        mint,
                        type(exc).__name__,
                    )

        return len(updates)
