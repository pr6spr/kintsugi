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
        self._cu_cache: dict[str, dict[str, int]] = {}  # utc_date -> {bucket: cu}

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
            CREATE TABLE IF NOT EXISTS cu_ledger (
                utc_date TEXT NOT NULL,
                bucket TEXT NOT NULL,
                used_cu INTEGER NOT NULL,
                PRIMARY KEY (utc_date, bucket)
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
                stealth_alerted_mcap REAL NOT NULL DEFAULT 0.0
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
                effective_buyers_1h INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_alert_call_log_alerted_at ON alert_call_log(alerted_at);
            CREATE INDEX IF NOT EXISTS idx_alert_call_log_mint ON alert_call_log(mint);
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
        if "stealth_alerted_mcap" not in cols:
            await self._db.execute(
                "ALTER TABLE watched_candidates ADD COLUMN stealth_alerted_mcap REAL NOT NULL DEFAULT 0.0;"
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
    ) -> None:
        """
        Appends an immutable telemetry row for dispatched Sniper calls (`dispatched=1`) AND
        suppressed counterfactual Stage-1 wakeups (`dispatched=0`), preserving full sub-score
        components and entry market/flow covariates for unbiased ROI evaluation.
        """
        if self._db is None:
            return
        now = now_ts if now_ts is not None else time.time()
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
                setup_type, net_buy_1h, buy_skew_1h, effective_buyers_1h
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
                ?, ?, ?, ?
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
            ),
        )
        await self._db.commit()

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
                stealth_alerted_mcap
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                stealth_alerted_mcap = MAX(watched_candidates.stealth_alerted_mcap, excluded.stealth_alerted_mcap)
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
                wc.stealth_alerted_mcap,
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
                wc.stealth_alerted_mcap,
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
                stealth_alerted_mcap
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                stealth_alerted_mcap = MAX(watched_candidates.stealth_alerted_mcap, excluded.stealth_alerted_mcap)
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
                stealth_alerted_mcap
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
                        stealth_alerted_mcap=float(row[21] or 0.0),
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
            await self._db.execute("DELETE FROM active_catalysts WHERE expires_at <= ?", (now,))
            await self._db.commit()
