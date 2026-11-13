from __future__ import annotations

import time
from pathlib import Path
import aiosqlite


class StateStore:
    """
    Persistent SQLite WAL store + O(1) synchronous in-memory caches.
    Guarantees zero race conditions on alert deduplication by claiming memory locks
    synchronously BEFORE any async network dispatch.
    """

    def __init__(self, db_path: Path | str) -> None:
        self._db_path = Path(db_path)
        self._db: aiosqlite.Connection | None = None

        # Hot O(1) in-memory caches
        self._young_mints: dict[str, float] = {}      # mint -> eligible_at_ts
        self._dirty_young: dict[str, tuple[float, float]] = {}  # mint -> (created_at, eligible_at)
        self._rejected_mints: dict[str, float] = {}   # mint -> expires_at_ts
        self._alert_locks: dict[str, float] = {}      # mint -> cooldown_until_ts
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
            CREATE TABLE IF NOT EXISTS cu_ledger (
                utc_date TEXT NOT NULL,
                bucket TEXT NOT NULL,
                used_cu INTEGER NOT NULL,
                PRIMARY KEY (utc_date, bucket)
            );
            """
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
        if self._db is not None:
            await self._db.execute("DELETE FROM young_mints WHERE eligible_at <= ?", (now,))
            await self._db.execute("DELETE FROM rejected_mints WHERE expires_at <= ?", (now,))
            await self._db.commit()
