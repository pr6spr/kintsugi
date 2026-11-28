from __future__ import annotations

from collections import deque
import logging
import time
from typing import TYPE_CHECKING

from src.models import MigrationEvent

if TYPE_CHECKING:
    from src.clients.jupiter import JupiterClient
    from src.state import StateStore

logger = logging.getLogger(__name__)

SOL_MINT = "So11111111111111111111111111111111111111112"


class MarketRegimeGovernor:
    """
    SOL-Beta & PumpSwap Graduation-Velocity Market Regime Governor (0 Birdeye CU):
      - Refreshes SOL 1h price change every 60s via Jupiter (`SOL_MINT`).
      - Tracks rolling 1h PumpSwap graduation velocity from PumpPortal `subscribeMigration`.
      - Tracks trailing 6h backfilled 2x+ win rate from `alert_call_log`.
      - Classifies regime into:
          * RISK_OFF: SOL 1h <= -2.5% OR (migration telemetry active & migrations/hr < 8)
                      -> mcap_cap_mult = 0.80, buyer_floor_delta = +2
          * RISK_ON:  SOL 1h >= +1.5% AND migrations/hr >= 25
                      -> mcap_cap_mult = 1.10, buyer_floor_delta = 0
          * NEUTRAL:  mcap_cap_mult = 1.00, buyer_floor_delta = 0
    """

    def __init__(
        self,
        jupiter: JupiterClient | None = None,
        store: StateStore | None = None,
        started_at: float | None = None,
    ) -> None:
        self._jupiter = jupiter
        self._store = store
        self._started_at = started_at if started_at is not None else time.time()
        self._migration_ts: deque[float] = deque()
        self._sol_1h_change_pct: float = 0.0
        self._trailing_6h_win_rate: float | None = None
        self._trailing_6h_samples: int = 0
        self._regime: str = "NEUTRAL"
        self._mcap_cap_mult: float = 1.0
        self._buyer_floor_delta: int = 0
        self._last_refresh_ts: float = 0.0
        self._migration_telemetry_ready: bool = False

    @property
    def regime(self) -> str:
        return self._regime

    @property
    def mcap_cap_mult(self) -> float:
        return self._mcap_cap_mult

    @property
    def buyer_floor_delta(self) -> int:
        return self._buyer_floor_delta

    @property
    def sol_1h_change_pct(self) -> float:
        return self._sol_1h_change_pct

    def migrations_per_hour(self, now_ts: float | None = None) -> int:
        now = now_ts if now_ts is not None else time.time()
        cutoff = now - 3600.0
        while self._migration_ts and self._migration_ts[0] < cutoff:
            self._migration_ts.popleft()
        return len(self._migration_ts)

    async def record_migration(self, evt: MigrationEvent) -> None:
        ts = evt.timestamp if evt.timestamp > 0.0 else time.time()
        self._migration_ts.append(ts)
        self._migration_telemetry_ready = True
        self.migrations_per_hour(ts)

    def classify(
        self,
        sol_1h_change_pct: float,
        migrations_per_hr: int,
        migration_telemetry_active: bool = True,
    ) -> str:
        self._sol_1h_change_pct = float(sol_1h_change_pct)
        if self._sol_1h_change_pct <= -2.5 or (
            migration_telemetry_active and migrations_per_hr < 8
        ):
            self._regime = "RISK_OFF"
            self._mcap_cap_mult = 0.80
            self._buyer_floor_delta = 2
        elif self._sol_1h_change_pct >= 1.5 and migrations_per_hr >= 25:
            self._regime = "RISK_ON"
            self._mcap_cap_mult = 1.10
            self._buyer_floor_delta = 0
        else:
            self._regime = "NEUTRAL"
            self._mcap_cap_mult = 1.0
            self._buyer_floor_delta = 0
        return self._regime

    def migrations_rate_per_hour(self, now_ts: float | None = None) -> int:
        """
        Returns the effective migrations/hour rate. Once >= 15m of live telemetry
        has elapsed (and before a full 60m rolling window exists), scales the
        partial-window count up to an hourly rate so restarts never falsely
        trigger `RISK_OFF` (`< 8/hr`) during minutes 15..59!
        """
        now = now_ts if now_ts is not None else time.time()
        raw = self.migrations_per_hour(now)
        uptime_sec = max(0.0, now - self._started_at)
        if 900.0 <= uptime_sec < 3600.0:
            return int(round(raw * (3600.0 / uptime_sec)))
        return raw

    async def refresh(self, now_ts: float | None = None) -> dict[str, object]:
        now = now_ts if now_ts is not None else time.time()
        sol_1h = self._sol_1h_change_pct
        if self._jupiter is not None:
            try:
                snaps = await self._jupiter.get_by_mints([SOL_MINT])
                sol_snap = snaps.get(SOL_MINT)
                if sol_snap is not None:
                    sol_1h = sol_snap.price_change_1h
            except Exception as exc:
                logger.debug("Regime SOL refresh failed safely: %s", type(exc).__name__)

        if self._store is not None:
            try:
                wr, n = await self._store.get_recent_outcome_win_rate(now - 6.0 * 3600.0)
                self._trailing_6h_win_rate = wr
                self._trailing_6h_samples = n
            except Exception:
                pass

        migs_hr = self.migrations_rate_per_hour(now)
        # Only enforce low-migration RISK_OFF after >= 15m of live migration telemetry
        mig_ready = self._migration_telemetry_ready and (now - self._started_at) >= 900.0
        self.classify(sol_1h, migs_hr, migration_telemetry_active=mig_ready)
        self._last_refresh_ts = now
        return self.status(now_ts=now)

    def status(self, now_ts: float | None = None) -> dict[str, object]:
        return {
            "regime": self._regime,
            "mcap_cap_mult": self._mcap_cap_mult,
            "buyer_floor_delta": self._buyer_floor_delta,
            "sol_1h_change_pct": round(self._sol_1h_change_pct, 2),
            "migrations_per_hour": self.migrations_per_hour(now_ts),
            "migrations_rate_per_hour": self.migrations_rate_per_hour(now_ts),
            "trailing_6h_win_rate": (
                round(self._trailing_6h_win_rate, 3)
                if self._trailing_6h_win_rate is not None
                else None
            ),
            "trailing_6h_samples": self._trailing_6h_samples,
        }
