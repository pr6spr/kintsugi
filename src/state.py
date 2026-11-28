from __future__ import annotations

import time
from pathlib import Path
from typing import Iterable
import aiosqlite

from src.models import TokenSnapshot, WatchedCandidate
from src.scoring.revival_score import RevivalScoreBreakdown

V2_SCORE_CUTOVER_TS = 1794577120.0  # 2026-11-13 16:38:40 +03:00 release cutover


class StateStore:
    """
    Persistent SQLite WAL store + O(1) synchronous in-memory caches.
    Guarantees zero race conditions on alert deduplication by claiming memory locks
    synchronously BEFORE any async network dispatch, and persists the 48h watchlist
    across restarts and deployments.
    """

    def __init__(self, db_path: Path | str) -> None:
        self._db_path = Path(db_path)
        self._db: aiosqlite.Connection | None = None

        # Hot O(1) in-memory caches
        self._young_mints: dict[str, float] = {}      # mint -> eligible_at_ts
        self._dirty_young: dict[str, tuple[float, float]] = {}  # mint -> (created_at, eligible_at)
        self._rejected_mints: dict[str, float] = {}   # mint -> expires_at_ts
        self._alert_locks: dict[str, float] = {}      # mint -> cooldown_until_ts
        self._stealth_alert_locks: dict[str, float] = {}  # mint -> cooldown_until_ts
        self._pump_verified: dict[str, tuple[float, float, float, float]] = {}
        # mint -> (verified_updated_at, first_seen_at, pump_ath_mcap, info_pinged_at)
        self._pump_tracker: dict[str, tuple[int, float, float]] = {}
        # mint -> (verified_state [-1=queued, 0=unverified, 1=verified], last_checked_at, mcap_usd)
        self._cu_cache: dict[str, dict[str, int]] = {}  # utc_date -> {bucket: cu}
        self._cu_hourly_cache: dict[str, dict[str, int]] = {}  # utc_hour -> {bucket: cu}

    async def open(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(str(self._db_path))
        await self._db.execute("PRAGMA journal_mode=WAL;")
        await self._db.execute("PRAGMA synchronous=NORMAL;")
        await self._db.execute("PRAGMA busy_timeout=5000;")

        await self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS young_mints (
                mint TEXT PRIMARY KEY,
                created_at REAL NOT NULL,
                eligible_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS rejected_mints (
                mint TEXT PRIMARY KEY,
                reason TEXT NOT NULL,
                expires_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS alert_locks (
                mint TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                alerted_at REAL NOT NULL,
                cooldown_until REAL NOT NULL,
                mcap_usd REAL NOT NULL,
                score REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS stealth_alert_locks (
                mint TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                alerted_at REAL NOT NULL,
                cooldown_until REAL NOT NULL,
                mcap_usd REAL NOT NULL,
                score REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pump_verified_mints (
                mint TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL DEFAULT '',
                verified_updated_at REAL NOT NULL DEFAULT 0.0,
                first_seen_at REAL NOT NULL,
                pump_ath_mcap REAL NOT NULL DEFAULT 0.0,
                info_pinged_at REAL NOT NULL DEFAULT 0.0
            );
            CREATE TABLE IF NOT EXISTS pump_verify_tracker (
                mint TEXT PRIMARY KEY,
                symbol TEXT NOT NULL DEFAULT '',
                verified_state INTEGER NOT NULL DEFAULT -1,
                last_checked_at REAL NOT NULL DEFAULT 0.0,
                mcap_usd REAL NOT NULL DEFAULT 0.0
            );
            CREATE TABLE IF NOT EXISTS cu_ledger (
                utc_date TEXT NOT NULL,
                bucket TEXT NOT NULL,
                used_cu INTEGER NOT NULL,
                PRIMARY KEY (utc_date, bucket)
            );
            CREATE TABLE IF NOT EXISTS cu_hourly_ledger (
                utc_hour TEXT NOT NULL,
                bucket TEXT NOT NULL,
                used_cu INTEGER NOT NULL,
                PRIMARY KEY (utc_hour, bucket)
            );
            CREATE TABLE IF NOT EXISTS watched_candidates (
                mint TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                created_at_ts REAL,
                age_minutes REAL NOT NULL,
                enrolled_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                hot_until_ts REAL NOT NULL,
                entry_mcap REAL NOT NULL,
                silence_minutes REAL NOT NULL,
                tape_unique_buyers INTEGER NOT NULL DEFAULT 0,
                catalyst_echo INTEGER NOT NULL DEFAULT 0,
                matched_keyword TEXT,
                catalyst_mint_count INTEGER NOT NULL DEFAULT 0,
                source_tag TEXT NOT NULL DEFAULT 'screener',
                og_rank INTEGER,
                peak_organic_buyers INTEGER NOT NULL DEFAULT 0,
                silence_verified INTEGER NOT NULL DEFAULT 0,
                coiled_candidate INTEGER NOT NULL DEFAULT 0,
                accum_verified INTEGER NOT NULL DEFAULT 0,
                initial_holders INTEGER NOT NULL DEFAULT 0,
                initial_top_holders_pct REAL NOT NULL DEFAULT 0.0,
                observed_peak_mcap REAL NOT NULL DEFAULT 0.0,
                stealth_alerted_mcap REAL NOT NULL DEFAULT 0.0,
                pump_verified INTEGER NOT NULL DEFAULT 0,
                pump_verified_at_ts REAL NOT NULL DEFAULT 0.0,
                pump_ath_mcap REAL NOT NULL DEFAULT 0.0
            );
            CREATE TABLE IF NOT EXISTS active_catalysts (
                keyword TEXT PRIMARY KEY,
                triggered_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                last_search_at REAL NOT NULL,
                mint_count_90s INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS alert_call_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mint TEXT NOT NULL,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL DEFAULT '',
                alerted_at REAL NOT NULL,
                score_version TEXT NOT NULL DEFAULT 'v2',
                total_score REAL NOT NULL,
                conviction_label TEXT NOT NULL DEFAULT '',
                dormancy_pts REAL,
                buyers_pts REAL,
                skew_pts REAL,
                inflow_pts REAL,
                velocity_pts REAL,
                mcap_pts REAL,
                catalyst_pts REAL,
                community_pts REAL,
                mcap_usd REAL NOT NULL,
                watch_entry_mcap REAL,
                usd_price REAL,
                liquidity_usd REAL,
                age_minutes REAL,
                silence_minutes REAL,
                effective_buyers_5m INTEGER,
                buy_vol_5m REAL,
                sell_vol_5m REAL,
                net_buy_5m REAL,
                buy_skew_5m REAL,
                price_change_5m REAL,
                price_change_1h REAL,
                holder_count INTEGER,
                dev_balance_pct REAL,
                top_holders_pct REAL,
                dev_mints INTEGER,
                catalyst_echo INTEGER NOT NULL DEFAULT 0,
                matched_keyword TEXT,
                catalyst_mint_count INTEGER NOT NULL DEFAULT 0,
                og_rank INTEGER,
                source_tag TEXT NOT NULL DEFAULT '',
                dispatched INTEGER NOT NULL DEFAULT 1,
                suppressed_reason TEXT NOT NULL DEFAULT '',
                setup_type TEXT NOT NULL DEFAULT 'revival',
                net_buy_1h REAL,
                buy_skew_1h REAL,
                effective_buyers_1h INTEGER,
                chain TEXT NOT NULL DEFAULT 'solana',
                quality_score REAL,
                extension_risk REAL,
                peak_15m_x REAL,
                peak_1h_x REAL,
                peak_6h_x REAL,
                close_3h_x REAL,
                outcome_finalized INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_alert_call_log_alerted_at ON alert_call_log(alerted_at);
            CREATE INDEX IF NOT EXISTS idx_alert_call_log_mint ON alert_call_log(mint);
            CREATE TABLE IF NOT EXISTS robinhood_watched_candidates (
                mint TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                pool_address TEXT NOT NULL DEFAULT '',
                dex_id TEXT NOT NULL DEFAULT '',
                quote_symbol TEXT NOT NULL DEFAULT '',
                age_minutes REAL NOT NULL,
                created_at_ts REAL,
                enrolled_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                entry_mcap REAL NOT NULL,
                silence_minutes REAL NOT NULL,
                hot_until_ts REAL NOT NULL,
                tape_unique_buyers INTEGER NOT NULL DEFAULT 0,
                source_tag TEXT NOT NULL DEFAULT 'rh_screener',
                peak_organic_buyers INTEGER NOT NULL DEFAULT 0,
                silence_verified INTEGER NOT NULL DEFAULT 0,
                coiled_candidate INTEGER NOT NULL DEFAULT 0,
                accum_verified INTEGER NOT NULL DEFAULT 0,
                accum_tape_wallets INTEGER NOT NULL DEFAULT 0,
                accum_retention_ratio REAL NOT NULL DEFAULT 0.0
            );
            CREATE INDEX IF NOT EXISTS idx_rh_watched_expires ON robinhood_watched_candidates(expires_at);
            CREATE TABLE IF NOT EXISTS robinhood_pools (
                pool_key TEXT PRIMARY KEY,
                base_token TEXT NOT NULL,
                quote_token TEXT NOT NULL,
                base_symbol TEXT NOT NULL DEFAULT '',
                base_name TEXT NOT NULL DEFAULT '',
                quote_symbol TEXT NOT NULL DEFAULT '',
                dex_id TEXT NOT NULL DEFAULT '',
                created_at_ts REAL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tracked_wallets (
                address TEXT PRIMARY KEY,
                cluster_id TEXT NOT NULL DEFAULT 'default',
                label TEXT NOT NULL,
                is_main INTEGER NOT NULL DEFAULT 0,
                source_mint TEXT NOT NULL DEFAULT '',
                reason TEXT NOT NULL DEFAULT '',
                added_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tracked_wallets_cluster ON tracked_wallets(cluster_id);
            CREATE TABLE IF NOT EXISTS wallet_token_entries (
                wallet TEXT NOT NULL,
                mint TEXT NOT NULL,
                first_buy_ts REAL NOT NULL,
                entry_mcap_usd REAL NOT NULL DEFAULT 0.0,
                total_buy_usd REAL NOT NULL DEFAULT 0.0,
                total_sell_usd REAL NOT NULL DEFAULT 0.0,
                first_sell_ts REAL NOT NULL DEFAULT 0.0,
                buy_tx_count INTEGER NOT NULL DEFAULT 0,
                sell_tx_count INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (wallet, mint)
            );
            CREATE INDEX IF NOT EXISTS idx_wte_mint ON wallet_token_entries(mint);
            CREATE INDEX IF NOT EXISTS idx_wte_first_buy ON wallet_token_entries(first_buy_ts);
            CREATE TABLE IF NOT EXISTS wallet_reputation (
                wallet TEXT PRIMARY KEY,
                role TEXT NOT NULL DEFAULT 'neutral',
                tokens_bought INTEGER NOT NULL DEFAULT 0,
                fast_flips INTEGER NOT NULL DEFAULT 0,
                wins_2x INTEGER NOT NULL DEFAULT 0,
                wins_5x INTEGER NOT NULL DEFAULT 0,
                alpha_score REAL NOT NULL DEFAULT 0.0,
                funding_root TEXT NOT NULL DEFAULT '',
                updated_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_wallet_rep_role ON wallet_reputation(role);
            CREATE TABLE IF NOT EXISTS wallet_outcome_credits (
                mint TEXT PRIMARY KEY,
                credited_tier INTEGER NOT NULL DEFAULT 0,
                peak_mult REAL NOT NULL DEFAULT 0.0,
                updated_at REAL NOT NULL
            );
            """
        )
        # Idempotent schema migration for pre-existing watched_candidates tables
        cols: set[str] = set()
        async with self._db.execute("PRAGMA table_info(watched_candidates);") as cur:
            async for row in cur:
                cols.add(str(row[1]))
        if "silence_verified" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN silence_verified INTEGER NOT NULL DEFAULT 0;"
            )
            await self._db.execute(
                """
                UPDATE watched_candidates
                SET silence_verified = 1
                WHERE tape_unique_buyers > 0
                   OR (source_tag NOT LIKE 'catalyst:%' AND source_tag NOT LIKE 'runner_og:%');
                """
            )
        if "coiled_candidate" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN coiled_candidate INTEGER NOT NULL DEFAULT 0;"
            )
        if "accum_verified" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN accum_verified INTEGER NOT NULL DEFAULT 0;"
            )
        if "initial_holders" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN initial_holders INTEGER NOT NULL DEFAULT 0;"
            )
        if "initial_top_holders_pct" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN initial_top_holders_pct REAL NOT NULL DEFAULT 0.0;"
            )
        if "observed_peak_mcap" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN observed_peak_mcap REAL NOT NULL DEFAULT 0.0;"
            )
        if "stealth_alerted_mcap" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN stealth_alerted_mcap REAL NOT NULL DEFAULT 0.0;"
            )
        if "pump_verified" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN pump_verified INTEGER NOT NULL DEFAULT 0;"
            )
        if "pump_verified_at_ts" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN pump_verified_at_ts REAL NOT NULL DEFAULT 0.0;"
            )
        if "pump_ath_mcap" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN pump_ath_mcap REAL NOT NULL DEFAULT 0.0;"
            )
        # Idempotent schema migrations for alert_call_log columns
        call_cols: set[str] = set()
        async with self._db.execute("PRAGMA table_info(alert_call_log);") as cur:
            async for row in cur:
                call_cols.add(str(row[1]))
        if "community_pts" not in call_cols:
            await self._db.execute("ALTER TABLE alert_call_log ADD COLUMN community_pts REAL;")
        if "dispatched" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN dispatched INTEGER NOT NULL DEFAULT 1;"
            )
        if "suppressed_reason" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN suppressed_reason TEXT NOT NULL DEFAULT '';"
            )
        if "dev_mints" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN dev_mints INTEGER;"
            )
        if "velocity_pts" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN velocity_pts REAL;"
            )
        if "setup_type" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN setup_type TEXT NOT NULL DEFAULT 'revival';"
            )
        if "net_buy_1h" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN net_buy_1h REAL;"
            )
        if "buy_skew_1h" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN buy_skew_1h REAL;"
            )
        if "effective_buyers_1h" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN effective_buyers_1h INTEGER;"
            )
        if "chain" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN chain TEXT NOT NULL DEFAULT 'solana';"
            )
        if "quality_score" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN quality_score REAL;"
            )
        if "extension_risk" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN extension_risk REAL;"
            )
        if "peak_15m_x" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN peak_15m_x REAL;"
            )
        if "peak_1h_x" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN peak_1h_x REAL;"
            )
        if "peak_6h_x" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN peak_6h_x REAL;"
            )
        if "close_3h_x" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN close_3h_x REAL;"
            )
        if "outcome_finalized" not in call_cols:
            await self._db.execute(
                "ALTER TABLE alert_call_log ADD COLUMN outcome_finalized INTEGER NOT NULL DEFAULT 0;"
            )
        # One-time idempotent backfill of pre-existing alert_locks into append-only alert_call_log
        async with self._db.execute("SELECT COUNT(*) FROM alert_call_log;") as cur:
            row = await cur.fetchone()
            call_log_count = int(row[0]) if row else 0
        if call_log_count == 0:
            await self._db.execute(
                """
                INSERT INTO alert_call_log (
                    mint, symbol, name, alerted_at, score_version, total_score,
                    mcap_usd, watch_entry_mcap, age_minutes, silence_minutes,
                    effective_buyers_5m, catalyst_echo, matched_keyword,
                    catalyst_mint_count, og_rank, source_tag
                )
                SELECT
                    a.mint,
                    a.symbol,
                    COALESCE(w.name, ''),
                    a.alerted_at,
                    CASE WHEN a.alerted_at < ? THEN 'v1' ELSE 'v2' END,
                    a.score,
                    a.mcap_usd,
                    w.entry_mcap,
                    w.age_minutes,
                    w.silence_minutes,
                    w.peak_organic_buyers,
                    COALESCE(w.catalyst_echo, 0),
                    w.matched_keyword,
                    COALESCE(w.catalyst_mint_count, 0),
                    w.og_rank,
                    COALESCE(w.source_tag, '')
                FROM alert_locks a
                LEFT JOIN watched_candidates w ON a.mint = w.mint
                ORDER BY a.alerted_at ASC;
                """,
                (V2_SCORE_CUTOVER_TS,),
            )
        await self._db.commit()
        await self._hydrate_caches(time.time())

    async def close(self) -> None:
        if self._db is not None:
            await self.flush_young_mints()
            await self._db.close()
            self._db = None

    async def _hydrate_caches(self, now_ts: float) -> None:
        assert self._db is not None
        async with self._db.execute(
            "SELECT mint, eligible_at FROM young_mints WHERE eligible_at > ?",
            (now_ts,),
        ) as cur:
            async for mint, eligible_at in cur:
                self._young_mints[mint] = float(eligible_at)

        async with self._db.execute(
            "SELECT mint, expires_at FROM rejected_mints WHERE expires_at > ?",
            (now_ts,),
        ) as cur:
            async for mint, expires_at in cur:
                self._rejected_mints[mint] = float(expires_at)

        async with self._db.execute(
            "SELECT mint, cooldown_until FROM alert_locks WHERE cooldown_until > ?",
            (now_ts,),
        ) as cur:
            async for mint, cooldown_until in cur:
                self._alert_locks[mint] = float(cooldown_until)

        async with self._db.execute(
            "SELECT mint, cooldown_until FROM stealth_alert_locks WHERE cooldown_until > ?",
            (now_ts,),
        ) as cur:
            async for mint, cooldown_until in cur:
                self._stealth_alert_locks[mint] = float(cooldown_until)

        async with self._db.execute(
            """
            SELECT mint, verified_updated_at, first_seen_at, pump_ath_mcap, info_pinged_at
            FROM pump_verified_mints
            """
        ) as cur:
            async for mint, ver_upd, first_seen, ath_mc, info_ping in cur:
                self._pump_verified[str(mint)] = (
                    float(ver_upd or 0.0),
                    float(first_seen or 0.0),
                    float(ath_mc or 0.0),
                    float(info_ping or 0.0),
                )

        # Backfill any pre-existing pump_verified_mints as verified_state=1 so they never false-fire
        await self._db.execute(
            """
            INSERT OR IGNORE INTO pump_verify_tracker (mint, symbol, verified_state, last_checked_at, mcap_usd)
            SELECT mint, symbol, 1, first_seen_at, 0.0 FROM pump_verified_mints
            """
        )
        await self._db.commit()

        async with self._db.execute(
            "SELECT mint, verified_state, last_checked_at, mcap_usd FROM pump_verify_tracker"
        ) as cur:
            async for mint, v_state, checked_at, mc_usd in cur:
                self._pump_tracker[str(mint)] = (
                    int(v_state),
                    float(checked_at or 0.0),
                    float(mc_usd or 0.0),
                )

    # --- Synchronous O(1) Gate Checks ---

    def is_young(self, mint: str, now_ts: float | None = None) -> bool:
        now = now_ts if now_ts is not None else time.time()
        exp = self._young_mints.get(mint)
        if exp is None:
            return False
        if now >= exp:
            self._young_mints.pop(mint, None)
            return False
        return True

    def is_rejected(self, mint: str, now_ts: float | None = None) -> bool:
        now = now_ts if now_ts is not None else time.time()
        exp = self._rejected_mints.get(mint)
        if exp is None:
            return False
        if now >= exp:
            self._rejected_mints.pop(mint, None)
            return False
        return True

    def is_on_cooldown(self, mint: str, now_ts: float | None = None) -> bool:
        now = now_ts if now_ts is not None else time.time()
        exp = self._alert_locks.get(mint)
        if exp is None:
            return False
        if now >= exp:
            self._alert_locks.pop(mint, None)
            return False
        return True

    def is_stealth_on_cooldown(self, mint: str, now_ts: float | None = None) -> bool:
        now = now_ts if now_ts is not None else time.time()
        if self.is_on_cooldown(mint, now):
            return True
        exp = self._stealth_alert_locks.get(mint)
        if exp is None:
            return False
        if now >= exp:
            self._stealth_alert_locks.pop(mint, None)
            return False
        return True

    def cooldown_until(self, mint: str) -> float:
        return self._alert_locks.get(mint, 0.0)

    def should_skip_fast(self, mint: str, now_ts: float | None = None) -> bool:
        now = now_ts if now_ts is not None else time.time()
        return (
            self.is_young(mint, now)
            or self.is_rejected(mint, now)
            or self.is_on_cooldown(mint, now)
        )

    # --- Mutations ---

    def mark_young_fast(self, mint: str, created_at: float, min_age_minutes: float) -> float:
        eligible_at = created_at + min_age_minutes * 60.0
        self._young_mints[mint] = eligible_at
        self._dirty_young[mint] = (created_at, eligible_at)
        return eligible_at

    async def flush_young_mints(self) -> None:
        if not self._dirty_young or self._db is None:
            return
        batch = [
            (mint, created_at, eligible_at)
            for mint, (created_at, eligible_at) in self._dirty_young.items()
        ]
        self._dirty_young.clear()
        await self._db.executemany(
            """
            INSERT INTO young_mints (mint, created_at, eligible_at)
            VALUES (?, ?, ?)
            ON CONFLICT(mint) DO UPDATE SET eligible_at = excluded.eligible_at
            """,
            batch,
        )
        await self._db.commit()

    async def record_young(
        self, mint: str, created_at: float, min_age_minutes: float
    ) -> None:
        eligible_at = self.mark_young_fast(mint, created_at, min_age_minutes)
        if self._db is not None:
            await self._db.execute(
                """
                INSERT INTO young_mints (mint, created_at, eligible_at)
                VALUES (?, ?, ?)
                ON CONFLICT(mint) DO UPDATE SET eligible_at = excluded.eligible_at
                """,
                (mint, created_at, eligible_at),
            )
            await self._db.commit()

    async def record_rejected(
        self, mint: str, reason: str, ttl_seconds: float, now_ts: float | None = None
    ) -> None:
        now = now_ts if now_ts is not None else time.time()
        expires_at = now + ttl_seconds
        self._rejected_mints[mint] = expires_at
        if self._db is not None:
            await self._db.execute(
                """
                INSERT INTO rejected_mints (mint, reason, expires_at)
                VALUES (?, ?, ?)
                ON CONFLICT(mint) DO UPDATE SET
                    reason = excluded.reason,
                    expires_at = excluded.expires_at
                """,
                (mint, reason, expires_at),
            )
            await self._db.commit()

    def claim_alert_slot_sync(
        self, mint: str, cooldown_seconds: float, now_ts: float | None = None
    ) -> bool:
        """
        Atomically claims the alert slot in memory BEFORE any `await` occurs.
        Guarantees zero race-condition duplicate alerts across concurrent tasks.
        """
        now = now_ts if now_ts is not None else time.time()
        existing = self._alert_locks.get(mint)
        if existing is not None and now < existing:
            return False
        self._alert_locks[mint] = now + cooldown_seconds
        return True

    def release_alert_slot_sync(self, mint: str) -> None:
        self._alert_locks.pop(mint, None)

    async def persist_alert(
        self,
        mint: str,
        symbol: str,
        mcap_usd: float,
        score: float,
        cooldown_seconds: float,
        now_ts: float | None = None,
    ) -> None:
        now = now_ts if now_ts is not None else time.time()
        cooldown_until = self._alert_locks.get(mint, now + cooldown_seconds)
        self._alert_locks[mint] = cooldown_until
        if self._db is not None:
            await self._db.execute(
                """
                INSERT INTO alert_locks (mint, symbol, alerted_at, cooldown_until, mcap_usd, score)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(mint) DO UPDATE SET
                    symbol = excluded.symbol,
                    alerted_at = excluded.alerted_at,
                    cooldown_until = excluded.cooldown_until,
                    mcap_usd = excluded.mcap_usd,
                    score = excluded.score
                """,
                (mint, symbol, now, cooldown_until, mcap_usd, score),
            )
            await self._db.commit()

    def claim_stealth_alert_slot_sync(
        self, mint: str, cooldown_seconds: float, now_ts: float | None = None
    ) -> bool:
        now = now_ts if now_ts is not None else time.time()
        if self.is_stealth_on_cooldown(mint, now):
            return False
        self._stealth_alert_locks[mint] = now + cooldown_seconds
        return True

    def release_stealth_alert_slot_sync(self, mint: str) -> None:
        self._stealth_alert_locks.pop(mint, None)

    def pump_verified_count(self) -> int:
        return len(self._pump_verified)

    def pump_tracker_count(self, max_mcap_usd: float | None = None) -> int:
        if max_mcap_usd is None:
            return len(self._pump_tracker)
        return sum(
            1
            for _st, _ts, mc in self._pump_tracker.values()
            if 0.0 <= mc <= max_mcap_usd
        )

    def get_pump_tracker_state(self, mint: str) -> int | None:
        rec = self._pump_tracker.get(mint)
        return rec[0] if rec is not None else None

    async def enqueue_pump_tracker_mints(
        self, mints: Iterable[str], default_mcap_usd: float = 0.0
    ) -> int:
        """
        Registers unseen candidate mints with `verified_state = -1` (pending initial
        baseline observation) so their first `/coins-v3` check sets `0` or `1` without
        firing a false alert, and any subsequent `0 -> 1` flip fires immediately.
        """
        new_rows: list[tuple[str, str, int, float, float]] = []
        for m in mints:
            clean = (m or "").strip()
            if not clean or clean in self._pump_tracker:
                continue
            self._pump_tracker[clean] = (-1, 0.0, default_mcap_usd)
            new_rows.append((clean, "", -1, 0.0, default_mcap_usd))
        if new_rows and self._db is not None:
            await self._db.executemany(
                """
                INSERT OR IGNORE INTO pump_verify_tracker (
                    mint, symbol, verified_state, last_checked_at, mcap_usd
                ) VALUES (?, ?, ?, ?, ?)
                """,
                new_rows,
            )
            await self._db.commit()
        return len(new_rows)

    async def record_pump_tracker_observations(
        self,
        observations: Iterable[tuple[str, str, bool, float]],
        now_ts: float | None = None,
    ) -> set[str]:
        """
        Updates `(mint, symbol, is_verified, mcap_usd)` in `pump_verify_tracker` and returns
        the exact set of mints that transitioned from CONFIRMED UNVERIFIED (`0`) -> VERIFIED (`1`).
        """
        now = now_ts if now_ts is not None else time.time()
        flipped_0_to_1: set[str] = set()
        batch: list[tuple[str, str, int, float, float]] = []
        for mint, sym, is_ver, mcap in observations:
            prev = self._pump_tracker.get(mint)
            new_state = 1 if is_ver else 0
            if prev is not None and prev[0] == 0 and new_state == 1:
                flipped_0_to_1.add(mint)
            # Never downgrade a confirmed verified=1 state back to 0 on transient glitch
            if prev is not None and prev[0] == 1:
                new_state = 1
            eff_mc = mcap if mcap > 0.0 else (prev[2] if prev is not None else 0.0)
            self._pump_tracker[mint] = (new_state, now, eff_mc)
            batch.append((mint, sym, new_state, now, eff_mc))

        if batch and self._db is not None:
            await self._db.executemany(
                """
                INSERT INTO pump_verify_tracker (
                    mint, symbol, verified_state, last_checked_at, mcap_usd
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(mint) DO UPDATE SET
                    symbol = CASE WHEN excluded.symbol != '' THEN excluded.symbol ELSE pump_verify_tracker.symbol END,
                    verified_state = MAX(pump_verify_tracker.verified_state, excluded.verified_state),
                    last_checked_at = excluded.last_checked_at,
                    mcap_usd = CASE WHEN excluded.mcap_usd > 0 THEN excluded.mcap_usd ELSE pump_verify_tracker.mcap_usd END
                """,
                batch,
            )
            await self._db.commit()
        return flipped_0_to_1

    def select_due_pump_tracker_mints(
        self,
        limit: int,
        recheck_interval_sec: float = 900.0,
        max_mcap_usd: float = 40000.0,
        now_ts: float | None = None,
    ) -> list[str]:
        """
        Picks up to `limit` sub-$40k mints due for a 0-bid `/coins-v3/{mint}` check:
          1) `verified_state == -1` (never baselined yet) first,
          2) then `verified_state == 0` with oldest `last_checked_at <= now - recheck_interval_sec`.
        """
        if limit <= 0 or not self._pump_tracker:
            return []
        now = now_ts if now_ts is not None else time.time()
        unbaselined: list[str] = []
        due_unverified: list[tuple[float, str]] = []
        for m, (st, checked_at, mc) in self._pump_tracker.items():
            if mc > max_mcap_usd:
                continue
            if st == -1:
                unbaselined.append(m)
                if len(unbaselined) >= limit:
                    break
            elif st == 0 and (now - checked_at) >= recheck_interval_sec:
                due_unverified.append((checked_at, m))

        picked = unbaselined[:limit]
        if len(picked) < limit and due_unverified:
            due_unverified.sort(key=lambda x: x[0])
            picked.extend(m for _t, m in due_unverified[: limit - len(picked)])
        for m in picked:
            st, _old_ts, mc = self._pump_tracker[m]
            self._pump_tracker[m] = (st, now, mc)
        return picked

    def get_pump_verified(self, mint: str) -> tuple[float, float, float, float] | None:
        return self._pump_verified.get(mint)

    def has_pump_verified(self, mint: str) -> bool:
        return mint in self._pump_verified

    def has_pump_verified_info_pinged(self, mint: str) -> bool:
        rec = self._pump_verified.get(mint)
        return rec is not None and rec[3] > 0.0

    def claim_pump_verified_info_sync(
        self,
        mint: str,
        verified_updated_at: float = 0.0,
        pump_ath_mcap: float = 0.0,
        now_ts: float | None = None,
    ) -> bool:
        """
        Atomically claims the one-shot Stage 1 raw-checkmark info ping lock BEFORE
        awaiting Telegram I/O so concurrent sweeps/wakeups can never double-ping.
        """
        now = now_ts if now_ts is not None else time.time()
        rec = self._pump_verified.get(mint)
        if rec is not None and rec[3] > 0.0:
            return False
        first_seen = rec[1] if rec is not None and rec[1] > 0.0 else now
        ver_upd = max(rec[0] if rec is not None else 0.0, verified_updated_at)
        ath_mc = max(rec[2] if rec is not None else 0.0, pump_ath_mcap)
        self._pump_verified[mint] = (ver_upd, first_seen, ath_mc, now)
        return True

    def release_pump_verified_info_sync(self, mint: str) -> None:
        rec = self._pump_verified.get(mint)
        if rec is not None:
            self._pump_verified[mint] = (rec[0], rec[1], rec[2], 0.0)

    async def persist_pump_verified_mint(
        self,
        mint: str,
        symbol: str,
        name: str = "",
        verified_updated_at: float = 0.0,
        pump_ath_mcap: float = 0.0,
        info_pinged_at: float | None = None,
        now_ts: float | None = None,
    ) -> None:
        now = now_ts if now_ts is not None else time.time()
        rec = self._pump_verified.get(mint)
        first_seen = rec[1] if rec is not None and rec[1] > 0.0 else now
        ver_upd = max(rec[0] if rec is not None else 0.0, verified_updated_at)
        ath_mc = max(rec[2] if rec is not None else 0.0, pump_ath_mcap)
        ping_ts = (
            info_pinged_at
            if info_pinged_at is not None
            else (rec[3] if rec is not None else 0.0)
        )
        self._pump_verified[mint] = (ver_upd, first_seen, ath_mc, ping_ts)
        if self._db is not None:
            await self._db.execute(
                """
                INSERT INTO pump_verified_mints (
                    mint, symbol, name, verified_updated_at, first_seen_at,
                    pump_ath_mcap, info_pinged_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(mint) DO UPDATE SET
                    symbol = excluded.symbol,
                    name = CASE WHEN excluded.name != '' THEN excluded.name ELSE pump_verified_mints.name END,
                    verified_updated_at = MAX(pump_verified_mints.verified_updated_at, excluded.verified_updated_at),
                    pump_ath_mcap = MAX(pump_verified_mints.pump_ath_mcap, excluded.pump_ath_mcap),
                    info_pinged_at = MAX(pump_verified_mints.info_pinged_at, excluded.info_pinged_at)
                """,
                (mint, symbol, name, ver_upd, first_seen, ath_mc, ping_ts),
            )
            await self._db.commit()

    async def persist_stealth_alert(
        self,
        mint: str,
        symbol: str,
        mcap_usd: float,
        score: float,
        cooldown_seconds: float,
        now_ts: float | None = None,
    ) -> None:
        now = now_ts if now_ts is not None else time.time()
        cooldown_until = self._stealth_alert_locks.get(mint, now + cooldown_seconds)
        self._stealth_alert_locks[mint] = cooldown_until
        if self._db is not None:
            await self._db.execute(
                """
                INSERT INTO stealth_alert_locks (mint, symbol, alerted_at, cooldown_until, mcap_usd, score)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(mint) DO UPDATE SET
                    symbol = excluded.symbol,
                    alerted_at = excluded.alerted_at,
                    cooldown_until = excluded.cooldown_until,
                    mcap_usd = excluded.mcap_usd,
                    score = excluded.score
                """,
                (mint, symbol, now, cooldown_until, mcap_usd, score),
            )
            await self._db.commit()

    async def record_alert_call(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        breakdown: RevivalScoreBreakdown,
        effective_buyers_5m: int,
        now_ts: float | None = None,
        score_version: str = "v3",
        dispatched: bool = True,
        suppressed_reason: str = "",
        setup_type: str = "revival",
        effective_buyers_1h: int | None = None,
        chain: str | None = None,
    ) -> None:
        """
        Appends an immutable telemetry row for dispatched Sniper calls (`dispatched=1`) AND
        suppressed counterfactual Stage-1 wakeups (`dispatched=0`), preserving full sub-score
        components and entry market/flow covariates for unbiased ROI evaluation.
        """
        if self._db is None:
            return
        now = now_ts if now_ts is not None else time.time()
        resolved_chain = (chain or wc.chain or "solana").strip().lower() or "solana"
        eff_1h = (
            effective_buyers_1h
            if effective_buyers_1h is not None
            else max(snap.num_organic_buyers_1h, snap.num_net_buyers_1h)
        )
        await self._db.execute(
            """
            INSERT INTO alert_call_log (
                mint, symbol, name, alerted_at, score_version,
                total_score, conviction_label,
                dormancy_pts, buyers_pts, skew_pts, inflow_pts, velocity_pts, mcap_pts, catalyst_pts, community_pts,
                mcap_usd, watch_entry_mcap, usd_price, liquidity_usd,
                age_minutes, silence_minutes, effective_buyers_5m,
                buy_vol_5m, sell_vol_5m, net_buy_5m, buy_skew_5m,
                price_change_5m, price_change_1h,
                holder_count, dev_balance_pct, top_holders_pct, dev_mints,
                catalyst_echo, matched_keyword, catalyst_mint_count, og_rank, source_tag,
                dispatched, suppressed_reason,
                setup_type, net_buy_1h, buy_skew_1h, effective_buyers_1h, chain,
                quality_score, extension_risk
            ) VALUES (
                ?, ?, ?, ?, ?,
                ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?, ?, ?,
                ?, ?,
                ?, ?, ?, ?, ?,
                ?, ?
            )
            """,
            (
                wc.mint,
                wc.symbol,
                wc.name,
                now,
                score_version,
                breakdown.total_score,
                breakdown.label,
                breakdown.dormancy_pts,
                breakdown.buyers_pts,
                breakdown.skew_pts,
                breakdown.inflow_pts,
                breakdown.velocity_pts,
                breakdown.mcap_pts,
                breakdown.catalyst_pts,
                breakdown.community_pts,
                snap.mcap,
                wc.entry_mcap,
                snap.usd_price,
                snap.liquidity,
                wc.age_minutes,
                wc.silence_minutes,
                effective_buyers_5m,
                snap.buy_vol_5m,
                snap.sell_vol_5m,
                snap.buy_vol_5m - snap.sell_vol_5m,
                snap.buy_skew_5m,
                snap.price_change_5m,
                snap.price_change_1h,
                snap.holder_count,
                snap.dev_balance_pct,
                snap.top_holders_pct,
                snap.dev_mints,
                1 if wc.catalyst_echo else 0,
                wc.matched_keyword,
                wc.catalyst_mint_count,
                wc.og_rank,
                wc.source_tag,
                1 if dispatched else 0,
                suppressed_reason,
                setup_type,
                snap.net_buy_1h,
                snap.buy_skew_1h,
                eff_1h,
                resolved_chain,
                getattr(breakdown, "quality_score", 0.0) or breakdown.total_score,
                getattr(breakdown, "extension_risk", 0.0),
            ),
        )
        await self._db.commit()

    async def get_pending_outcome_calls(
        self, now_ts: float | None = None, lookback_sec: float = 12.0 * 3600.0
    ) -> list[dict[str, object]]:
        if self._db is None:
            return []
        now = now_ts if now_ts is not None else time.time()
        since = now - lookback_sec
        rows: list[dict[str, object]] = []
        async with self._db.execute(
            """
            SELECT id, mint, alerted_at, mcap_usd, usd_price, dispatched,
                   peak_15m_x, peak_1h_x, peak_6h_x, close_3h_x, outcome_finalized
            FROM alert_call_log
            WHERE alerted_at >= ?
              AND outcome_finalized = 0
              AND COALESCE(chain, 'solana') = 'solana'
            ORDER BY alerted_at ASC
            """,
            (since,),
        ) as cur:
            async for r in cur:
                rows.append(
                    {
                        "id": int(r[0]),
                        "mint": str(r[1]),
                        "alerted_at": float(r[2] or 0.0),
                        "mcap_usd": float(r[3] or 0.0),
                        "usd_price": float(r[4] or 0.0),
                        "dispatched": bool(r[5]),
                        "peak_15m_x": float(r[6]) if r[6] is not None else None,
                        "peak_1h_x": float(r[7]) if r[7] is not None else None,
                        "peak_6h_x": float(r[8]) if r[8] is not None else None,
                        "close_3h_x": float(r[9]) if r[9] is not None else None,
                        "outcome_finalized": int(r[10] or 0),
                    }
                )
        return rows

    async def update_call_outcomes(
        self,
        updates: list[tuple[float | None, float | None, float | None, float | None, int, int]],
    ) -> None:
        """Batch updates `(peak_15m_x, peak_1h_x, peak_6h_x, close_3h_x, outcome_finalized, id)`."""
        if self._db is None or not updates:
            return
        await self._db.executemany(
            """
            UPDATE alert_call_log
            SET peak_15m_x = ?,
                peak_1h_x = ?,
                peak_6h_x = ?,
                close_3h_x = ?,
                outcome_finalized = ?
            WHERE id = ?
            """,
            updates,
        )
        await self._db.commit()

    async def get_recent_outcome_win_rate(
        self, since_ts: float
    ) -> tuple[float | None, int]:
        """Returns `(win_rate_2x, sample_count)` for dispatched Solana calls with backfilled peaks."""
        if self._db is None:
            return None, 0
        async with self._db.execute(
            """
            SELECT
                COUNT(*) AS total,
                SUM(CASE WHEN COALESCE(peak_6h_x, peak_1h_x, 0.0) >= 2.0 THEN 1 ELSE 0 END) AS wins
            FROM alert_call_log
            WHERE alerted_at >= ?
              AND dispatched = 1
              AND COALESCE(chain, 'solana') = 'solana'
              AND (peak_6h_x IS NOT NULL OR peak_1h_x IS NOT NULL)
            """,
            (since_ts,),
        ) as cur:
            row = await cur.fetchone()
            if not row or not row[0]:
                return None, 0
            total = int(row[0])
            wins = int(row[1] or 0)
            return (wins / total) if total > 0 else None, total

    # --- Persistent 48h Watchlist ---

    async def upsert_watched_candidate(self, wc: WatchedCandidate) -> None:
        if self._db is None:
            return
        await self._db.execute(
            """
            INSERT INTO watched_candidates (
                mint, symbol, name, created_at_ts, age_minutes,
                enrolled_at, expires_at, hot_until_ts, entry_mcap,
                silence_minutes, tape_unique_buyers, catalyst_echo,
                matched_keyword, catalyst_mint_count, source_tag,
                og_rank, peak_organic_buyers, silence_verified,
                coiled_candidate, accum_verified, initial_holders,
                initial_top_holders_pct, observed_peak_mcap,
                stealth_alerted_mcap, pump_verified, pump_verified_at_ts,
                pump_ath_mcap
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(mint) DO UPDATE SET
                symbol = excluded.symbol,
                name = excluded.name,
                created_at_ts = COALESCE(excluded.created_at_ts, watched_candidates.created_at_ts),
                age_minutes = excluded.age_minutes,
                expires_at = excluded.expires_at,
                hot_until_ts = excluded.hot_until_ts,
                entry_mcap = excluded.entry_mcap,
                silence_minutes = excluded.silence_minutes,
                tape_unique_buyers = excluded.tape_unique_buyers,
                catalyst_echo = excluded.catalyst_echo,
                matched_keyword = excluded.matched_keyword,
                catalyst_mint_count = excluded.catalyst_mint_count,
                source_tag = excluded.source_tag,
                og_rank = COALESCE(excluded.og_rank, watched_candidates.og_rank),
                peak_organic_buyers = excluded.peak_organic_buyers,
                silence_verified = excluded.silence_verified,
                coiled_candidate = excluded.coiled_candidate,
                accum_verified = excluded.accum_verified,
                initial_holders = CASE
                    WHEN watched_candidates.initial_holders > 0 THEN watched_candidates.initial_holders
                    ELSE excluded.initial_holders
                END,
                initial_top_holders_pct = CASE
                    WHEN watched_candidates.initial_top_holders_pct > 0 THEN watched_candidates.initial_top_holders_pct
                    ELSE excluded.initial_top_holders_pct
                END,
                observed_peak_mcap = MAX(watched_candidates.observed_peak_mcap, excluded.observed_peak_mcap),
                stealth_alerted_mcap = MAX(watched_candidates.stealth_alerted_mcap, excluded.stealth_alerted_mcap),
                pump_verified = MAX(watched_candidates.pump_verified, excluded.pump_verified),
                pump_verified_at_ts = MAX(watched_candidates.pump_verified_at_ts, excluded.pump_verified_at_ts),
                pump_ath_mcap = MAX(watched_candidates.pump_ath_mcap, excluded.pump_ath_mcap)
            """,
            (
                wc.mint,
                wc.symbol,
                wc.name,
                wc.created_at_ts,
                wc.age_minutes,
                wc.enrolled_at,
                wc.expires_at,
                wc.hot_until_ts,
                wc.entry_mcap,
                wc.silence_minutes,
                wc.tape_unique_buyers,
                1 if wc.catalyst_echo else 0,
                wc.matched_keyword,
                wc.catalyst_mint_count,
                wc.source_tag,
                wc.og_rank,
                wc.peak_organic_buyers,
                1 if wc.silence_verified else 0,
                1 if wc.coiled_candidate else 0,
                1 if wc.accum_verified else 0,
                wc.initial_holders,
                wc.initial_top_holders_pct,
                wc.observed_peak_mcap,
                wc.stealth_alerted_mcap,
                1 if wc.pump_verified else 0,
                wc.pump_verified_at_ts,
                wc.pump_ath_mcap,
            ),
        )
        await self._db.commit()

    async def remove_watched_candidate(self, mint: str) -> None:
        if self._db is None:
            return
        await self._db.execute(
            "DELETE FROM watched_candidates WHERE mint = ?", (mint,)
        )
        await self._db.commit()

    async def flush_watched_candidates(
        self, candidates: Iterable[WatchedCandidate]
    ) -> None:
        if self._db is None:
            return
        rows = [
            (
                wc.mint,
                wc.symbol,
                wc.name,
                wc.created_at_ts,
                wc.age_minutes,
                wc.enrolled_at,
                wc.expires_at,
                wc.hot_until_ts,
                wc.entry_mcap,
                wc.silence_minutes,
                wc.tape_unique_buyers,
                1 if wc.catalyst_echo else 0,
                wc.matched_keyword,
                wc.catalyst_mint_count,
                wc.source_tag,
                wc.og_rank,
                wc.peak_organic_buyers,
                1 if wc.silence_verified else 0,
                1 if wc.coiled_candidate else 0,
                1 if wc.accum_verified else 0,
                wc.initial_holders,
                wc.initial_top_holders_pct,
                wc.observed_peak_mcap,
                wc.stealth_alerted_mcap,
                1 if wc.pump_verified else 0,
                wc.pump_verified_at_ts,
                wc.pump_ath_mcap,
            )
            for wc in candidates
        ]
        if not rows:
            return
        await self._db.executemany(
            """
            INSERT INTO watched_candidates (
                mint, symbol, name, created_at_ts, age_minutes,
                enrolled_at, expires_at, hot_until_ts, entry_mcap,
                silence_minutes, tape_unique_buyers, catalyst_echo,
                matched_keyword, catalyst_mint_count, source_tag,
                og_rank, peak_organic_buyers, silence_verified,
                coiled_candidate, accum_verified, initial_holders,
                initial_top_holders_pct, observed_peak_mcap,
                stealth_alerted_mcap, pump_verified, pump_verified_at_ts,
                pump_ath_mcap
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(mint) DO UPDATE SET
                symbol = excluded.symbol,
                name = excluded.name,
                created_at_ts = COALESCE(excluded.created_at_ts, watched_candidates.created_at_ts),
                age_minutes = excluded.age_minutes,
                expires_at = excluded.expires_at,
                hot_until_ts = excluded.hot_until_ts,
                entry_mcap = excluded.entry_mcap,
                silence_minutes = excluded.silence_minutes,
                tape_unique_buyers = excluded.tape_unique_buyers,
                catalyst_echo = excluded.catalyst_echo,
                matched_keyword = excluded.matched_keyword,
                catalyst_mint_count = excluded.catalyst_mint_count,
                source_tag = excluded.source_tag,
                og_rank = COALESCE(excluded.og_rank, watched_candidates.og_rank),
                peak_organic_buyers = excluded.peak_organic_buyers,
                silence_verified = excluded.silence_verified,
                coiled_candidate = excluded.coiled_candidate,
                accum_verified = excluded.accum_verified,
                initial_holders = CASE
                    WHEN watched_candidates.initial_holders > 0 THEN watched_candidates.initial_holders
                    ELSE excluded.initial_holders
                END,
                initial_top_holders_pct = CASE
                    WHEN watched_candidates.initial_top_holders_pct > 0 THEN watched_candidates.initial_top_holders_pct
                    ELSE excluded.initial_top_holders_pct
                END,
                observed_peak_mcap = MAX(watched_candidates.observed_peak_mcap, excluded.observed_peak_mcap),
                stealth_alerted_mcap = MAX(watched_candidates.stealth_alerted_mcap, excluded.stealth_alerted_mcap),
                pump_verified = MAX(watched_candidates.pump_verified, excluded.pump_verified),
                pump_verified_at_ts = MAX(watched_candidates.pump_verified_at_ts, excluded.pump_verified_at_ts),
                pump_ath_mcap = MAX(watched_candidates.pump_ath_mcap, excluded.pump_ath_mcap)
            """,
            rows,
        )
        await self._db.commit()

    async def load_watched_candidates(
        self, now_ts: float | None = None
    ) -> list[WatchedCandidate]:
        if self._db is None:
            return []
        now = now_ts if now_ts is not None else time.time()
        out: list[WatchedCandidate] = []
        async with self._db.execute(
            """
            SELECT
                mint, symbol, name, created_at_ts, age_minutes,
                enrolled_at, expires_at, hot_until_ts, entry_mcap,
                silence_minutes, tape_unique_buyers, catalyst_echo,
                matched_keyword, catalyst_mint_count, source_tag,
                og_rank, peak_organic_buyers, silence_verified,
                coiled_candidate, accum_verified, initial_holders,
                initial_top_holders_pct, observed_peak_mcap,
                stealth_alerted_mcap, pump_verified, pump_verified_at_ts,
                pump_ath_mcap
            FROM watched_candidates
            WHERE expires_at > ?
            """,
            (now,),
        ) as cur:
            async for row in cur:
                mint = str(row[0])
                out.append(
                    WatchedCandidate(
                        mint=mint,
                        symbol=str(row[1]),
                        name=str(row[2]),
                        created_at_ts=float(row[3]) if row[3] is not None else None,
                        age_minutes=float(row[4]),
                        enrolled_at=float(row[5]),
                        expires_at=float(row[6]),
                        hot_until_ts=float(row[7]),
                        entry_mcap=float(row[8]),
                        silence_minutes=float(row[9]),
                        tape_unique_buyers=int(row[10]),
                        catalyst_echo=bool(row[11]),
                        matched_keyword=str(row[12]) if row[12] else None,
                        catalyst_mint_count=int(row[13]),
                        source_tag=str(row[14]),
                        og_rank=int(row[15]) if row[15] is not None else None,
                        peak_organic_buyers=int(row[16]),
                        silence_verified=bool(row[17]),
                        coiled_candidate=bool(row[18]),
                        accum_verified=bool(row[19]),
                        initial_holders=int(row[20]),
                        initial_top_holders_pct=float(row[21] or 0.0),
                        observed_peak_mcap=float(row[22] or 0.0),
                        stealth_alerted_mcap=float(row[23] or 0.0),
                        pump_verified=bool(row[24]),
                        pump_verified_at_ts=float(row[25] or 0.0),
                        pump_ath_mcap=float(row[26] or 0.0),
                    )
                )
        return out

    # --- Persistent Active Catalysts ---

    async def upsert_active_catalyst(
        self,
        keyword: str,
        triggered_at: float,
        expires_at: float,
        last_search_at: float,
        mint_count_90s: int,
    ) -> None:
        if self._db is None:
            return
        await self._db.execute(
            """
            INSERT INTO active_catalysts (
                keyword, triggered_at, expires_at, last_search_at, mint_count_90s
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(keyword) DO UPDATE SET
                triggered_at = excluded.triggered_at,
                expires_at = excluded.expires_at,
                last_search_at = excluded.last_search_at,
                mint_count_90s = excluded.mint_count_90s
            """,
            (keyword, triggered_at, expires_at, last_search_at, mint_count_90s),
        )
        await self._db.commit()

    async def load_active_catalysts(
        self, now_ts: float | None = None
    ) -> list[tuple[str, float, float, float, int]]:
        if self._db is None:
            return []
        now = now_ts if now_ts is not None else time.time()
        out: list[tuple[str, float, float, float, int]] = []
        async with self._db.execute(
            """
            SELECT keyword, triggered_at, expires_at, last_search_at, mint_count_90s
            FROM active_catalysts
            WHERE expires_at > ?
            """,
            (now,),
        ) as cur:
            async for kw, trig, exp, lsearch, cnt in cur:
                out.append((str(kw), float(trig), float(exp), float(lsearch), int(cnt)))
        return out

    async def load_recent_catalyst_alert_times(
        self, since_ts: float
    ) -> dict[str, list[float]]:
        if self._db is None:
            return {}
        out: dict[str, list[float]] = {}
        async with self._db.execute(
            """
            SELECT matched_keyword, alerted_at
            FROM alert_call_log
            WHERE alerted_at > ? AND dispatched = 1 AND catalyst_echo = 1 AND matched_keyword IS NOT NULL
            ORDER BY alerted_at ASC
            """,
            (since_ts,),
        ) as cur:
            async for kw, alerted_at in cur:
                key = str(kw).strip().lower()
                if key:
                    out.setdefault(key, []).append(float(alerted_at))
        return out

    # --- Tracked / Marked Bundler Wallets ---

    async def seed_tracked_wallets(
        self,
        rows: Iterable[tuple[str, str, str, bool, str, str]],
        now_ts: float | None = None,
    ) -> int:
        """
        Idempotently insert default tracked wallets (address, cluster_id, label,
        is_main, source_mint, reason) without overwriting existing user edits.
        """
        if self._db is None:
            return 0
        now = now_ts if now_ts is not None else time.time()
        inserted = 0
        for address, cluster_id, label, is_main, source_mint, reason in rows:
            cur = await self._db.execute(
                """
                INSERT OR IGNORE INTO tracked_wallets
                (address, cluster_id, label, is_main, source_mint, reason, added_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    address.strip(),
                    cluster_id.strip() or "default",
                    label.strip(),
                    1 if is_main else 0,
                    source_mint.strip(),
                    reason.strip(),
                    now,
                ),
            )
            inserted += cur.rowcount or 0
        if inserted > 0:
            await self._db.commit()
        return inserted

    async def upsert_tracked_wallet(
        self,
        address: str,
        label: str,
        cluster_id: str = "default",
        is_main: bool = False,
        source_mint: str = "",
        reason: str = "",
        now_ts: float | None = None,
    ) -> None:
        if self._db is None:
            return
        now = now_ts if now_ts is not None else time.time()
        await self._db.execute(
            """
            INSERT INTO tracked_wallets
            (address, cluster_id, label, is_main, source_mint, reason, added_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(address) DO UPDATE SET
                cluster_id = excluded.cluster_id,
                label = excluded.label,
                is_main = excluded.is_main,
                source_mint = CASE WHEN excluded.source_mint != '' THEN excluded.source_mint ELSE tracked_wallets.source_mint END,
                reason = CASE WHEN excluded.reason != '' THEN excluded.reason ELSE tracked_wallets.reason END
            """,
            (
                address.strip(),
                cluster_id.strip() or "default",
                label.strip(),
                1 if is_main else 0,
                source_mint.strip(),
                reason.strip(),
                now,
            ),
        )
        await self._db.commit()

    async def remove_tracked_wallet(self, address: str) -> bool:
        if self._db is None:
            return False
        cur = await self._db.execute(
            "DELETE FROM tracked_wallets WHERE address = ?",
            (address.strip(),),
        )
        await self._db.commit()
        return (cur.rowcount or 0) > 0

    async def get_tracked_wallets(self) -> list[dict[str, object]]:
        if self._db is None:
            return []
        rows: list[dict[str, object]] = []
        async with self._db.execute(
            """
            SELECT address, cluster_id, label, is_main, source_mint, reason, added_at
            FROM tracked_wallets
            ORDER BY cluster_id ASC, is_main DESC, added_at ASC
            """
        ) as cur:
            async for address, cluster_id, label, is_main, source_mint, reason, added_at in cur:
                rows.append(
                    {
                        "address": str(address),
                        "cluster_id": str(cluster_id),
                        "label": str(label),
                        "is_main": bool(is_main),
                        "source_mint": str(source_mint or ""),
                        "reason": str(reason or ""),
                        "added_at": float(added_at),
                    }
                )
        return rows

    # --- Birdeye CU Ledger ---

    async def get_daily_cu_usage(self, utc_date: str) -> dict[str, int]:
        cached = self._cu_cache.get(utc_date)
        if cached is not None:
            return dict(cached)
        result: dict[str, int] = {}
        if self._db is not None:
            async with self._db.execute(
                "SELECT bucket, used_cu FROM cu_ledger WHERE utc_date = ?",
                (utc_date,),
            ) as cur:
                async for bucket, used_cu in cur:
                    result[str(bucket)] = int(used_cu)
        self._cu_cache[utc_date] = dict(result)
        return result

    async def add_daily_cu_usage(
        self, utc_date: str, bucket: str, delta_cu: int
    ) -> None:
        day_map = self._cu_cache.setdefault(utc_date, {})
        day_map[bucket] = day_map.get(bucket, 0) + delta_cu
        if self._db is not None:
            await self._db.execute(
                """
                INSERT INTO cu_ledger (utc_date, bucket, used_cu)
                VALUES (?, ?, ?)
                ON CONFLICT(utc_date, bucket) DO UPDATE SET
                    used_cu = cu_ledger.used_cu + excluded.used_cu
                """,
                (utc_date, bucket, delta_cu),
            )
            await self._db.commit()

    async def get_hourly_cu_usage(self, utc_hour: str, bucket: str) -> int:
        cached_hour = self._cu_hourly_cache.get(utc_hour)
        if cached_hour is not None and bucket in cached_hour:
            return cached_hour[bucket]
        if cached_hour is None:
            loaded: dict[str, int] = {}
            if self._db is not None:
                async with self._db.execute(
                    "SELECT bucket, used_cu FROM cu_hourly_ledger WHERE utc_hour = ?",
                    (utc_hour,),
                ) as cur:
                    async for b, used_cu in cur:
                        loaded[str(b)] = int(used_cu)
            self._cu_hourly_cache[utc_hour] = loaded
            if len(self._cu_hourly_cache) > 72:
                oldest_keys = sorted(self._cu_hourly_cache.keys())[:-48]
                for k in oldest_keys:
                    self._cu_hourly_cache.pop(k, None)
        return self._cu_hourly_cache.get(utc_hour, {}).get(bucket, 0)

    async def add_hourly_cu_usage(
        self, utc_hour: str, bucket: str, delta_cu: int
    ) -> int:
        if utc_hour not in self._cu_hourly_cache:
            await self.get_hourly_cu_usage(utc_hour, bucket)
        hour_map = self._cu_hourly_cache.setdefault(utc_hour, {})
        new_val = hour_map.get(bucket, 0) + delta_cu
        hour_map[bucket] = new_val
        if self._db is not None:
            await self._db.execute(
                """
                INSERT INTO cu_hourly_ledger (utc_hour, bucket, used_cu)
                VALUES (?, ?, ?)
                ON CONFLICT(utc_hour, bucket) DO UPDATE SET
                    used_cu = cu_hourly_ledger.used_cu + excluded.used_cu
                """,
                (utc_hour, bucket, delta_cu),
            )
            await self._db.commit()
        return new_val

    async def prune_expired(self, now_ts: float | None = None) -> None:
        now = now_ts if now_ts is not None else time.time()
        await self.flush_young_mints()
        self._young_mints = {m: t for m, t in self._young_mints.items() if t > now}
        self._rejected_mints = {m: t for m, t in self._rejected_mints.items() if t > now}
        self._alert_locks = {m: t for m, t in self._alert_locks.items() if t > now}
        self._stealth_alert_locks = {
            m: t for m, t in self._stealth_alert_locks.items() if t > now
        }
        if self._db is not None:
            await self._db.execute("DELETE FROM young_mints WHERE eligible_at <= ?", (now,))
            await self._db.execute("DELETE FROM rejected_mints WHERE expires_at <= ?", (now,))
            await self._db.execute("DELETE FROM watched_candidates WHERE expires_at <= ?", (now,))
            await self._db.execute(
                "DELETE FROM robinhood_watched_candidates WHERE expires_at <= ?", (now,)
            )
            await self._db.execute("DELETE FROM active_catalysts WHERE expires_at <= ?", (now,))
            await self._db.execute(
                "DELETE FROM wallet_token_entries WHERE MAX(first_buy_ts, first_sell_ts) < ?",
                (now - 30.0 * 86400.0,),
            )
            await self._db.commit()

    # --- Persistent Cross-Token Wallet Intelligence ---

    async def upsert_wallet_token_entries(
        self,
        rows: list[tuple[str, str, float, float, float, float, float, int, int]],
    ) -> None:
        if self._db is None or not rows:
            return
        await self._db.executemany(
            """
            INSERT INTO wallet_token_entries (
                wallet, mint, first_buy_ts, entry_mcap_usd,
                total_buy_usd, total_sell_usd, first_sell_ts,
                buy_tx_count, sell_tx_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(wallet, mint) DO UPDATE SET
                first_buy_ts = CASE
                    WHEN wallet_token_entries.first_buy_ts > 0 AND excluded.first_buy_ts > 0
                        THEN MIN(wallet_token_entries.first_buy_ts, excluded.first_buy_ts)
                    WHEN excluded.first_buy_ts > 0 THEN excluded.first_buy_ts
                    ELSE wallet_token_entries.first_buy_ts
                END,
                entry_mcap_usd = CASE
                    WHEN wallet_token_entries.entry_mcap_usd > 0 THEN wallet_token_entries.entry_mcap_usd
                    ELSE excluded.entry_mcap_usd
                END,
                total_buy_usd = MAX(wallet_token_entries.total_buy_usd, excluded.total_buy_usd),
                total_sell_usd = MAX(wallet_token_entries.total_sell_usd, excluded.total_sell_usd),
                first_sell_ts = CASE
                    WHEN wallet_token_entries.first_sell_ts > 0 AND excluded.first_sell_ts > 0
                        THEN MIN(wallet_token_entries.first_sell_ts, excluded.first_sell_ts)
                    WHEN excluded.first_sell_ts > 0 THEN excluded.first_sell_ts
                    ELSE wallet_token_entries.first_sell_ts
                END,
                buy_tx_count = MAX(wallet_token_entries.buy_tx_count, excluded.buy_tx_count),
                sell_tx_count = MAX(wallet_token_entries.sell_tx_count, excluded.sell_tx_count)
            """,
            rows,
        )
        await self._db.commit()

    async def get_wallet_entry_stats(
        self, wallets: Iterable[str]
    ) -> dict[str, tuple[int, int]]:
        """Returns {wallet: (tokens_bought, fast_flips)} where fast_flip = sold >=80% within 180s."""
        clean = [w.strip() for w in wallets if w and w.strip()]
        if self._db is None or not clean:
            return {}
        out: dict[str, tuple[int, int]] = {}
        for i in range(0, len(clean), 200):
            chunk = clean[i : i + 200]
            placeholders = ",".join("?" for _ in chunk)
            async with self._db.execute(
                f"""
                SELECT
                    wallet,
                    SUM(CASE WHEN total_buy_usd > 0 THEN 1 ELSE 0 END) AS tokens_bought,
                    SUM(
                        CASE
                            WHEN total_buy_usd > 0
                             AND first_buy_ts > 0
                             AND first_sell_ts >= first_buy_ts
                             AND (first_sell_ts - first_buy_ts) <= 180.0
                             AND total_sell_usd >= 0.80 * total_buy_usd
                            THEN 1 ELSE 0
                        END
                    ) AS fast_flips
                FROM wallet_token_entries
                WHERE wallet IN ({placeholders})
                GROUP BY wallet
                """,
                chunk,
            ) as cur:
                async for wallet, bought, flips in cur:
                    out[str(wallet)] = (int(bought or 0), int(flips or 0))
        return out

    async def get_mint_entry_wallets(self, mint: str) -> list[dict[str, object]]:
        if self._db is None:
            return []
        rows: list[dict[str, object]] = []
        async with self._db.execute(
            """
            SELECT wallet, first_buy_ts, entry_mcap_usd, total_buy_usd, total_sell_usd, first_sell_ts
            FROM wallet_token_entries
            WHERE mint = ? AND total_buy_usd > 0
            """,
            (mint,),
        ) as cur:
            async for w, fb, mc, tb, ts, fs in cur:
                rows.append(
                    {
                        "wallet": str(w),
                        "first_buy_ts": float(fb or 0.0),
                        "entry_mcap_usd": float(mc or 0.0),
                        "total_buy_usd": float(tb or 0.0),
                        "total_sell_usd": float(ts or 0.0),
                        "first_sell_ts": float(fs or 0.0),
                    }
                )
        return rows

    async def get_all_wallet_reputations(self) -> dict[str, dict[str, object]]:
        if self._db is None:
            return {}
        out: dict[str, dict[str, object]] = {}
        async with self._db.execute(
            """
            SELECT wallet, role, tokens_bought, fast_flips, wins_2x, wins_5x,
                   alpha_score, funding_root, updated_at
            FROM wallet_reputation
            """
        ) as cur:
            async for w, role, tb, ff, w2, w5, score, fund, upd in cur:
                out[str(w)] = {
                    "wallet": str(w),
                    "role": str(role or "neutral"),
                    "tokens_bought": int(tb or 0),
                    "fast_flips": int(ff or 0),
                    "wins_2x": int(w2 or 0),
                    "wins_5x": int(w5 or 0),
                    "alpha_score": float(score or 0.0),
                    "funding_root": str(fund or ""),
                    "updated_at": float(upd or 0.0),
                }
        return out

    async def upsert_wallet_reputations(
        self,
        rows: list[tuple[str, str, int, int, int, int, float, str, float]],
    ) -> None:
        if self._db is None or not rows:
            return
        await self._db.executemany(
            """
            INSERT INTO wallet_reputation (
                wallet, role, tokens_bought, fast_flips, wins_2x, wins_5x,
                alpha_score, funding_root, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(wallet) DO UPDATE SET
                role = excluded.role,
                tokens_bought = excluded.tokens_bought,
                fast_flips = excluded.fast_flips,
                wins_2x = excluded.wins_2x,
                wins_5x = excluded.wins_5x,
                alpha_score = excluded.alpha_score,
                funding_root = CASE
                    WHEN excluded.funding_root != '' THEN excluded.funding_root
                    ELSE wallet_reputation.funding_root
                END,
                updated_at = excluded.updated_at
            """,
            rows,
        )
        await self._db.commit()

    async def get_wallet_outcome_credit_tier(self, mint: str) -> int:
        if self._db is None:
            return 0
        async with self._db.execute(
            "SELECT credited_tier FROM wallet_outcome_credits WHERE mint = ?",
            (mint,),
        ) as cur:
            row = await cur.fetchone()
            return int(row[0]) if row else 0

    async def set_wallet_outcome_credit_tier(
        self, mint: str, tier: int, peak_mult: float, now_ts: float
    ) -> None:
        if self._db is None:
            return
        await self._db.execute(
            """
            INSERT INTO wallet_outcome_credits (mint, credited_tier, peak_mult, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(mint) DO UPDATE SET
                credited_tier = MAX(wallet_outcome_credits.credited_tier, excluded.credited_tier),
                peak_mult = MAX(wallet_outcome_credits.peak_mult, excluded.peak_mult),
                updated_at = excluded.updated_at
            """,
            (mint, tier, peak_mult, now_ts),
        )
        await self._db.commit()

    # --- Robinhood Chain Persistent Watchlist & Pool Cache ---

    async def upsert_robinhood_watched_candidate(self, wc: WatchedCandidate) -> None:
        if self._db is None:
            return
        await self._db.execute(
            """
            INSERT INTO robinhood_watched_candidates (
                mint, symbol, name, pool_address, dex_id, quote_symbol,
                age_minutes, created_at_ts, enrolled_at, expires_at,
                entry_mcap, silence_minutes, hot_until_ts, tape_unique_buyers,
                source_tag, peak_organic_buyers, silence_verified,
                coiled_candidate, accum_verified, accum_tape_wallets, accum_retention_ratio
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(mint) DO UPDATE SET
                symbol = excluded.symbol,
                name = excluded.name,
                pool_address = CASE WHEN excluded.pool_address != '' THEN excluded.pool_address ELSE robinhood_watched_candidates.pool_address END,
                dex_id = CASE WHEN excluded.dex_id != '' THEN excluded.dex_id ELSE robinhood_watched_candidates.dex_id END,
                quote_symbol = CASE WHEN excluded.quote_symbol != '' THEN excluded.quote_symbol ELSE robinhood_watched_candidates.quote_symbol END,
                age_minutes = MAX(robinhood_watched_candidates.age_minutes, excluded.age_minutes),
                created_at_ts = COALESCE(robinhood_watched_candidates.created_at_ts, excluded.created_at_ts),
                expires_at = MAX(robinhood_watched_candidates.expires_at, excluded.expires_at),
                entry_mcap = MIN(robinhood_watched_candidates.entry_mcap, excluded.entry_mcap),
                silence_minutes = MAX(robinhood_watched_candidates.silence_minutes, excluded.silence_minutes),
                hot_until_ts = MAX(robinhood_watched_candidates.hot_until_ts, excluded.hot_until_ts),
                tape_unique_buyers = MAX(robinhood_watched_candidates.tape_unique_buyers, excluded.tape_unique_buyers),
                peak_organic_buyers = MAX(robinhood_watched_candidates.peak_organic_buyers, excluded.peak_organic_buyers),
                silence_verified = MAX(robinhood_watched_candidates.silence_verified, excluded.silence_verified),
                coiled_candidate = MAX(robinhood_watched_candidates.coiled_candidate, excluded.coiled_candidate),
                accum_verified = MAX(robinhood_watched_candidates.accum_verified, excluded.accum_verified),
                accum_tape_wallets = MAX(robinhood_watched_candidates.accum_tape_wallets, excluded.accum_tape_wallets),
                accum_retention_ratio = MAX(robinhood_watched_candidates.accum_retention_ratio, excluded.accum_retention_ratio)
            """,
            (
                wc.mint.lower(),
                wc.symbol,
                wc.name,
                wc.pool_address,
                wc.dex_id,
                wc.quote_symbol,
                wc.age_minutes,
                wc.created_at_ts,
                wc.enrolled_at,
                wc.expires_at,
                wc.entry_mcap,
                wc.silence_minutes,
                wc.hot_until_ts,
                wc.tape_unique_buyers,
                wc.source_tag,
                wc.peak_organic_buyers,
                1 if wc.silence_verified else 0,
                1 if wc.coiled_candidate else 0,
                1 if wc.accum_verified else 0,
                wc.accum_tape_wallets,
                wc.accum_retention_ratio,
            ),
        )
        await self._db.commit()

    async def remove_robinhood_watched_candidate(self, mint: str) -> None:
        if self._db is None:
            return
        await self._db.execute(
            "DELETE FROM robinhood_watched_candidates WHERE mint = ?",
            (mint.lower(),),
        )
        await self._db.commit()

    async def load_robinhood_watched_candidates(
        self, now_ts: float | None = None
    ) -> list[WatchedCandidate]:
        if self._db is None:
            return []
        now = now_ts if now_ts is not None else time.time()
        out: list[WatchedCandidate] = []
        async with self._db.execute(
            """
            SELECT
                mint, symbol, name, pool_address, dex_id, quote_symbol,
                age_minutes, created_at_ts, enrolled_at, expires_at,
                entry_mcap, silence_minutes, hot_until_ts, tape_unique_buyers,
                source_tag, peak_organic_buyers, silence_verified,
                coiled_candidate, accum_verified, accum_tape_wallets, accum_retention_ratio
            FROM robinhood_watched_candidates
            WHERE expires_at > ?
            """,
            (now,),
        ) as cur:
            async for row in cur:
                out.append(
                    WatchedCandidate(
                        mint=str(row[0]).lower(),
                        symbol=str(row[1]),
                        name=str(row[2]),
                        pool_address=str(row[3] or ""),
                        dex_id=str(row[4] or ""),
                        quote_symbol=str(row[5] or ""),
                        age_minutes=float(row[6]),
                        created_at_ts=float(row[7]) if row[7] is not None else None,
                        enrolled_at=float(row[8]),
                        expires_at=float(row[9]),
                        entry_mcap=float(row[10]),
                        silence_minutes=float(row[11]),
                        hot_until_ts=float(row[12]),
                        tape_unique_buyers=int(row[13] or 0),
                        source_tag=str(row[14] or "rh_screener"),
                        peak_organic_buyers=int(row[15] or 0),
                        silence_verified=bool(row[16]),
                        coiled_candidate=bool(row[17]),
                        accum_verified=bool(row[18]),
                        accum_tape_wallets=int(row[19] or 0),
                        accum_retention_ratio=float(row[20] or 0.0),
                        chain="robinhood",
                    )
                )
        return out

    async def load_robinhood_pools(self) -> dict[str, dict[str, object]]:
        if self._db is None:
            return {}
        pools: dict[str, dict[str, object]] = {}
        async with self._db.execute(
            """
            SELECT pool_key, base_token, quote_token, base_symbol, base_name, quote_symbol, dex_id, created_at_ts
            FROM robinhood_pools
            """
        ) as cur:
            async for pk, bt, qt, bsym, bname, qsym, dex, cat in cur:
                pools[str(pk).lower()] = {
                    "pool_key": str(pk).lower(),
                    "base_token": str(bt).lower(),
                    "quote_token": str(qt).lower(),
                    "base_symbol": str(bsym or ""),
                    "base_name": str(bname or ""),
                    "quote_symbol": str(qsym or ""),
                    "dex_id": str(dex or ""),
                    "created_at_ts": float(cat) if cat is not None else None,
                }
        return pools

    async def upsert_robinhood_pool(
        self,
        pool_key: str,
        base_token: str,
        quote_token: str,
        base_symbol: str = "",
        base_name: str = "",
        quote_symbol: str = "",
        dex_id: str = "",
        created_at_ts: float | None = None,
        now_ts: float | None = None,
    ) -> None:
        if self._db is None:
            return
        now = now_ts if now_ts is not None else time.time()
        await self._db.execute(
            """
            INSERT INTO robinhood_pools (
                pool_key, base_token, quote_token, base_symbol, base_name, quote_symbol, dex_id, created_at_ts, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(pool_key) DO UPDATE SET
                base_symbol = CASE WHEN excluded.base_symbol != '' THEN excluded.base_symbol ELSE robinhood_pools.base_symbol END,
                base_name = CASE WHEN excluded.base_name != '' THEN excluded.base_name ELSE robinhood_pools.base_name END,
                quote_symbol = CASE WHEN excluded.quote_symbol != '' THEN excluded.quote_symbol ELSE robinhood_pools.quote_symbol END,
                dex_id = CASE WHEN excluded.dex_id != '' THEN excluded.dex_id ELSE robinhood_pools.dex_id END,
                created_at_ts = COALESCE(robinhood_pools.created_at_ts, excluded.created_at_ts),
                updated_at = excluded.updated_at
            """,
            (
                pool_key.lower(),
                base_token.lower(),
                quote_token.lower(),
                base_symbol,
                base_name,
                quote_symbol,
                dex_id,
                created_at_ts,
                now,
            ),
        )
        await self._db.commit()
