from __future__ import annotations

from pathlib import Path
import pytest

from src.config import ScannerConfig
from src.models import TokenSnapshot
from src.prefilter import evaluate_prefilter
from src.state import StateStore


@pytest.mark.asyncio
async def test_sameday_lore_passes_despite_morning_launch_volume(tmp_path: Path) -> None:
    """
    Critical edge case: Token launched 3 hours ago with $38k launch volume (still in vol_24h!),
    died completely for 2.5 hours (vol_1h == vol_5m == $650), and now wakes up at $5.2k MC.
    """
    cfg = ScannerConfig(db_path=tmp_path / "test.sqlite", revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    now = 1_760_010_800.0
    snap = TokenSnapshot(
        mint="SameDayLoreMint111",
        symbol="PEANUT",
        name="Morning Peanut",
        mcap=5200.0,
        liquidity=4800.0,
        usd_price=0.0000052,
        created_at_ts=now - 3 * 3600.0,  # 180 minutes old (>= 90m)
        launchpad="pump.fun",
        vol_5m=650.0,
        buy_vol_5m=550.0,
        sell_vol_5m=100.0,
        vol_1h=650.0,       # 0 volume in minutes -60..-5!
        vol_24h=38_650.0,   # Morning launch had $38k volume
        num_organic_buyers_5m=4,
        price_change_5m=22.5,
        price_change_1h=22.5,
    )

    verdict = evaluate_prefilter(snap, cfg, store, now_ts=now)
    assert verdict.passed is True
    assert verdict.reason == "sameday_wakeup_candidate"
    assert abs(verdict.age_minutes - 180.0) < 0.1
    await store.close()


@pytest.mark.asyncio
async def test_bleeding_intraday_rug_rejected(tmp_path: Path) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "test.sqlite", revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    now = 1_760_010_800.0
    bleeding = TokenSnapshot(
        mint="DyingRugMint999",
        symbol="RUG",
        name="Slow Bleed",
        mcap=8900.0,
        liquidity=5000.0,
        usd_price=0.0000089,
        created_at_ts=now - 4 * 3600.0,
        launchpad="pump.fun",
        vol_5m=900.0,
        buy_vol_5m=600.0,
        sell_vol_5m=300.0,
        vol_1h=42_000.0,  # Heavy trading over the past hour -> NOT dormant!
        vol_24h=120_000.0,
        price_change_5m=8.0,
        price_change_1h=-74.0,
    )

    verdict = evaluate_prefilter(bleeding, cfg, store, now_ts=now)
    assert verdict.passed is False
    assert verdict.reason == "sameday_active_chop_or_bleed"
    await store.close()


@pytest.mark.asyncio
async def test_young_slop_and_unsafe_dev_supply_rejected(tmp_path: Path) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "test.sqlite", revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    now = 1_760_010_800.0
    slop = TokenSnapshot(
        mint="FreshSlopMint",
        symbol="SLOP",
        name="Copycat Slop",
        mcap=4500.0,
        liquidity=4000.0,
        usd_price=0.0000045,
        created_at_ts=now - 12 * 60.0,  # Only 12 minutes old!
        launchpad="pump.fun",
        vol_5m=1200.0,
        buy_vol_5m=1000.0,
        sell_vol_5m=200.0,
        vol_1h=1200.0,
        vol_24h=1200.0,
        price_change_5m=30.0,
    )
    v1 = evaluate_prefilter(slop, cfg, store, now_ts=now)
    assert v1.passed is False
    assert v1.reason == "too_young"
    assert store.is_young("FreshSlopMint", now_ts=now) is True

    dev_trap = TokenSnapshot(
        mint="DevTrapMint",
        symbol="TRAP",
        name="Old Dev Trap",
        mcap=4200.0,
        liquidity=3800.0,
        usd_price=0.0000042,
        created_at_ts=now - 90 * 86400.0,  # 90 days old
        launchpad="pump.fun",
        vol_5m=800.0,
        buy_vol_5m=700.0,
        sell_vol_5m=100.0,
        vol_1h=800.0,
        vol_24h=800.0,
        price_change_5m=25.0,
        dev_balance_pct=45.0,  # Dev holds 45%!
    )
    v2 = evaluate_prefilter(dev_trap, cfg, store, now_ts=now)
    assert v2.passed is False
    assert v2.reason == "high_dev_balance"
    await store.close()
