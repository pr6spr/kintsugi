from __future__ import annotations

from pathlib import Path
import pytest

from src.rate_limit import BirdeyeCuGovernor
from src.state import StateStore


@pytest.mark.asyncio
async def test_cu_governor_enforces_bucket_and_daily_caps_and_persists(tmp_path: Path) -> None:
    db_file = tmp_path / "cu.sqlite"
    store = StateStore(db_file)
    await store.open()

    gov = BirdeyeCuGovernor(
        store=store,
        daily_total_cap=500,
        screener_cap=300,
        turbo_cap=200,
        txs_cap=100,
    )
    ts = 1_760_000_000.0

    assert await gov.try_consume("screener", 100, now_ts=ts) is True
    assert await gov.try_consume("screener", 200, now_ts=ts) is True
    # Screener bucket now at 300/300 -> must reject next 100
    assert await gov.try_consume("screener", 100, now_ts=ts) is False

    # Turbo bucket still allowed up to total cap (300 + 200 = 500/500)
    assert await gov.try_consume("turbo", 200, now_ts=ts) is True
    # Total daily cap (500/500) now full -> txs bucket also blocked for today
    assert await gov.try_consume("txs", 10, now_ts=ts) is False

    await store.close()

    # Re-open store to prove CU ledger survives process restarts
    store2 = StateStore(db_file)
    await store2.open()
    gov2 = BirdeyeCuGovernor(
        store=store2,
        daily_total_cap=500,
        screener_cap=300,
        turbo_cap=200,
        txs_cap=100,
    )
    snap = await gov2.snapshot(now_ts=ts)
    assert snap["total"] == 500
    assert await gov2.try_consume("txs", 10, now_ts=ts) is False
    await store2.close()


@pytest.mark.asyncio
async def test_cu_governor_turbo_hourly_pacing_and_carry_forward(tmp_path: Path) -> None:
    from datetime import datetime, timezone

    db_file = tmp_path / "cu_hourly.sqlite"
    store = StateStore(db_file)
    await store.open()

    gov = BirdeyeCuGovernor(
        store=store,
        daily_total_cap=82500,
        screener_cap=37500,
        turbo_cap=3000,
        txs_cap=42000,
        turbo_hourly_cap=250,
    )

    # At 00:05 UTC: elapsed_hours = 5/60 = 0.0833 -> paced ceiling = int(250 * 2.0833) = 520
    t_0005 = datetime(2026, 11, 25, 0, 5, 0, tzinfo=timezone.utc).timestamp()
    assert gov._turbo_paced_ceiling(t_0005) == 520
    assert await gov.has_budget("turbo", 250, now_ts=t_0005) is True
    assert await gov.try_consume("turbo", 250, now_ts=t_0005) is True
    assert await gov.try_consume("turbo", 250, now_ts=t_0005) is True  # total = 500 <= 520
    # Next 100 CU sweep would push to 600 > 520 -> must be paced/rejected!
    assert await gov.has_budget("turbo", 100, now_ts=t_0005) is False
    assert await gov.try_consume("turbo", 100, now_ts=t_0005) is False

    # Hourly ledger recorded exact 500 CU in hour 2026-11-25T00
    assert await store.get_hourly_cu_usage("2026-11-25T00", "turbo") == 500

    # At 02:00 UTC: elapsed = 2.0 -> ceiling = int(250 * 4.0) = 1000 -> 500 more unlocked
    t_0200 = datetime(2026, 11, 25, 2, 0, 0, tzinfo=timezone.utc).timestamp()
    assert gov._turbo_paced_ceiling(t_0200) == 1000
    assert await gov.try_consume("turbo", 500, now_ts=t_0200) is True
    assert await gov.try_consume("turbo", 100, now_ts=t_0200) is False

    # At 12:00 UTC: idle hours carried forward -> ceiling = min(3000, int(250 * 14.0)) = 3000
    t_1200 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc).timestamp()
    assert gov._turbo_paced_ceiling(t_1200) == 3000
    assert await gov.try_consume("turbo", 2000, now_ts=t_1200) is True  # total = 3000/3000
    # Daily turbo cap now reached -> blocked even later in the day
    t_2000 = datetime(2026, 11, 25, 20, 0, 0, tzinfo=timezone.utc).timestamp()
    assert await gov.has_budget("turbo", 10, now_ts=t_2000) is False
    assert await gov.try_consume("turbo", 10, now_ts=t_2000) is False

    # Verify hourly ledger persists across restart
    await store.close()
    store2 = StateStore(db_file)
    await store2.open()
    assert await store2.get_hourly_cu_usage("2026-11-25T00", "turbo") == 500
    assert await store2.get_hourly_cu_usage("2026-11-25T02", "turbo") == 500
    assert await store2.get_hourly_cu_usage("2026-11-25T12", "turbo") == 2000
    await store2.close()
