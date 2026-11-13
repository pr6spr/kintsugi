from __future__ import annotations

from pathlib import Path
import pytest

from src.catalyst_detector import CatalystDetector, extract_keywords
from src.config import ScannerConfig
from src.models import NewLaunchEvent
from src.state import StateStore


def test_extract_keywords_filters_stopwords_and_keeps_lore() -> None:
    kws = extract_keywords("GUS", "Gus The Official Solana Cat Pump")
    assert "gus" in kws
    assert "solana" not in kws
    assert "cat" not in kws
    assert "pump" not in kws
    assert "official" not in kws


@pytest.mark.asyncio
async def test_catalyst_burst_triggers_proactive_search_and_caches_young(tmp_path: Path) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "test.sqlite")
    store = StateStore(cfg.db_path)
    await store.open()

    fired: list[tuple[str, int]] = []

    async def on_burst(kw: str, count: int) -> None:
        fired.append((kw, count))

    detector = CatalystDetector(cfg, store, on_keyword_burst=on_burst)
    t0 = 1_760_000_000.0

    # 4 distinct mints across 3 deployers sharing "whiskers" in 40 seconds
    for idx in range(4):
        evt = NewLaunchEvent(
            mint=f"SlopMint{idx}",
            symbol="WHISKERS",
            name=f"Mr Whiskers {idx}",
            created_at_ts=t0 + idx * 10,
            deployer=f"Deployer{idx % 3}",
        )
        await detector.ingest_launch(evt, now_ts=t0 + idx * 10)
        assert store.is_young(f"SlopMint{idx}", now_ts=t0 + 60)

    assert len(fired) == 1
    assert fired[0] == ("whiskers", 4)
    assert detector.is_turbo_active(now_ts=t0 + 50)

    # Mint #5 arriving 5s later must NOT spam duplicate search within 180s cooldown
    await detector.ingest_launch(
        NewLaunchEvent(
            mint="SlopMint5",
            symbol="WHISKERS",
            name="Whiskers Returns",
            created_at_ts=t0 + 45,
            deployer="Deployer9",
        ),
        now_ts=t0 + 45,
    )
    assert len(fired) == 1

    matched, kw, count = detector.match_candidate("WHSK", "Old Whiskers Lore", now_ts=t0 + 50)
    assert matched is True
    assert kw == "whiskers"
    assert count == 5

    await store.close()


@pytest.mark.asyncio
async def test_single_deployer_spam_blocked(tmp_path: Path) -> None:
    cfg = ScannerConfig(db_path=tmp_path / "test.sqlite")
    store = StateStore(cfg.db_path)
    await store.open()

    fired: list[str] = []

    async def on_burst(kw: str, _count: int) -> None:
        fired.append(kw)

    detector = CatalystDetector(cfg, store, on_keyword_burst=on_burst)
    t0 = 1_760_000_000.0

    # 6 mints all from the EXACT SAME wallet -> blocked!
    for idx in range(6):
        await detector.ingest_launch(
            NewLaunchEvent(
                mint=f"Spam{idx}",
                symbol="ZORBLAX",
                name="Zorblax",
                created_at_ts=t0 + idx * 5,
                deployer="SameBotWallet111",
            ),
            now_ts=t0 + idx * 5,
        )

    assert fired == []
    await store.close()
