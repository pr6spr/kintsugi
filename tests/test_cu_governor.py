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
