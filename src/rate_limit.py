from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator, TYPE_CHECKING

if TYPE_CHECKING:
    from src.state import StateStore


class AsyncRateGate:
    """Combines an asyncio.Semaphore concurrency cap with a smooth token-bucket RPS limiter."""

    def __init__(self, max_concurrency: int, max_rps: float) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        if max_rps <= 0:
            raise ValueError("max_rps must be > 0")
        self._sem = asyncio.Semaphore(max_concurrency)
        self._rate = max_rps
        self._capacity = max(1.0, max_rps)
        self._tokens = self._capacity
        self._updated_at = time.monotonic()
        self._lock = asyncio.Lock()

    async def _acquire_token(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self._updated_at)
                self._updated_at = now
                self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                wait_sec = (1.0 - self._tokens) / self._rate
            await asyncio.sleep(wait_sec)

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[None]:
        async with self._sem:
            await self._acquire_token()
            yield


class BirdeyeCuGovernor:
    """
    3-bucket daily Compute Unit (CU) governor backed by StateStore.
    Prevents Birdeye Lite (2.5M CUs/month) from ever hitting monthly exhaustion or overages.
    """

    VALID_BUCKETS = ("screener", "turbo", "txs")

    def __init__(
        self,
        store: StateStore,
        daily_total_cap: int = 80000,
        screener_cap: int = 50000,
        turbo_cap: int = 15000,
        txs_cap: int = 15000,
    ) -> None:
        self._store = store
        self._daily_total_cap = daily_total_cap
        self._bucket_caps = {
            "screener": screener_cap,
            "turbo": turbo_cap,
            "txs": txs_cap,
        }
        self._lock = asyncio.Lock()

    @staticmethod
    def _utc_day(now_ts: float | None = None) -> str:
        dt = (
            datetime.fromtimestamp(now_ts, tz=timezone.utc)
            if now_ts is not None
            else datetime.now(tz=timezone.utc)
        )
        return dt.strftime("%Y-%m-%d")

    async def has_budget(
        self, bucket: str, cu_cost: int, now_ts: float | None = None
    ) -> bool:
        if bucket not in self._bucket_caps:
            raise ValueError(f"Unknown CU bucket: {bucket}")
        if cu_cost <= 0:
            return True
        day = self._utc_day(now_ts)
        usage = await self._store.get_daily_cu_usage(day)
        if usage.get(bucket, 0) + cu_cost > self._bucket_caps[bucket]:
            return False
        return sum(usage.values()) + cu_cost <= self._daily_total_cap

    async def try_consume(
        self, bucket: str, cu_cost: int, now_ts: float | None = None
    ) -> bool:
        if bucket not in self._bucket_caps:
            raise ValueError(f"Unknown CU bucket: {bucket}")
        if cu_cost <= 0:
            return True

        day = self._utc_day(now_ts)
        async with self._lock:
            usage = await self._store.get_daily_cu_usage(day)
            bucket_used = usage.get(bucket, 0)
            total_used = sum(usage.values())

            if bucket_used + cu_cost > self._bucket_caps[bucket]:
                return False
            if total_used + cu_cost > self._daily_total_cap:
                return False

            await self._store.add_daily_cu_usage(day, bucket, cu_cost)
            return True

    async def snapshot(self, now_ts: float | None = None) -> dict[str, int]:
        day = self._utc_day(now_ts)
        usage = await self._store.get_daily_cu_usage(day)
        return {
            "screener": usage.get("screener", 0),
            "turbo": usage.get("turbo", 0),
            "txs": usage.get("txs", 0),
            "total": sum(usage.values()),
            "cap": self._daily_total_cap,
        }
