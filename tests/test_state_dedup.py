from __future__ import annotations

import asyncio
from pathlib import Path
from pydantic import SecretStr
import pytest

from src.config import ScannerConfig
from src.state import StateStore


@pytest.mark.asyncio
async def test_concurrent_alert_deduplication_zero_race_condition(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "dedup.sqlite")
    await store.open()

    dispatched_count = 0

    async def worker() -> bool:
        nonlocal dispatched_count
        if not store.claim_alert_slot_sync("RaceMintABC", cooldown_seconds=3600.0, now_ts=1000.0):
            return False
        await asyncio.sleep(0.01)  # Simulate async Telegram HTTP round-trip
        dispatched_count += 1
        await store.persist_alert("RaceMintABC", "RACE", 6500.0, 82.0, 3600.0, now_ts=1000.0)
        return True

    results = await asyncio.gather(*(worker() for _ in range(15)))
    assert sum(1 for r in results if r) == 1
    assert dispatched_count == 1
    assert store.is_on_cooldown("RaceMintABC", now_ts=2000.0) is True
    assert store.is_on_cooldown("RaceMintABC", now_ts=5000.0) is False

    await store.close()


def test_config_masks_all_secrets_in_repr_and_str() -> None:
    fake_secret = "SUPER_SENSITIVE_KEY_VALUE_12345"
    cfg = ScannerConfig(
        jupiter_api_key=SecretStr(fake_secret),
        birdeye_api_key=SecretStr(fake_secret),
        alchemy_rpc_url=SecretStr(f"https://solana-mainnet.g.alchemy.com/v2/{fake_secret}"),
        telegram_bot_token=SecretStr(fake_secret),
    )
    assert fake_secret not in repr(cfg)
    assert fake_secret not in str(cfg)
