from __future__ import annotations

import asyncio
from pathlib import Path
import httpx
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.og_finder import OgFinder, matches_catalyst_lore
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.prefilter import evaluate_prefilter
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.telegram import build_alert_html
from src.watcher import RevivalWatcher


def test_matches_catalyst_lore_handles_symbol_only_and_unicode_names() -> None:
    # Exact symbol match even when name is different ($Sakura / 'Baby Punch')
    matched, exact = matches_catalyst_lore("Sakura", "Baby Punch", "sakura")
    assert matched is True
    assert exact is True

    # Kanji symbol with English name ('桜' / 'Sakura')
    matched2, exact2 = matches_catalyst_lore("桜", "Sakura", "sakura")
    assert matched2 is True
    assert exact2 is True

    # Whole-word lore match in multi-word name
    matched3, exact3 = matches_catalyst_lore("CHAN", "Sakura Chan", "sakura")
    assert matched3 is True
    assert exact3 is False

    # Substring collision must NOT match
    matched4, _ = matches_catalyst_lore("SKJ", "Sakurajima Volcano", "sakura")
    assert matched4 is False


@pytest.mark.asyncio
async def test_og_finder_unions_sources_and_ranks_oldest_first(tmp_path: Path) -> None:
    now = 1_763_033_330.0
    store = StateStore(tmp_path / "og.sqlite")
    await store.open()

    mint_6mo = "95qFrPBHPxXt6moOldSakuraMint11111111111111"
    mint_3d = "5qJndMjxRtK6W8WPBbLeJ7WfvBAw1cmhpxR5Zs7epump"
    mint_recent = "FbJjTLLFX13URecentSakuraMint22222222222222"

    def mock_handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "api.dexscreener.com":
            return httpx.Response(
                200,
                json={
                    "pairs": [
                        {
                            "chainId": "solana",
                            "dexId": "pumpfun",
                            "pairCreatedAt": int((now - 90.2 * 3600) * 1000),
                            "liquidity": {"usd": 3200.0},
                            "baseToken": {
                                "address": mint_3d,
                                "symbol": "Sakura",
                                "name": "Baby Punch",
                            },
                            "quoteToken": {
                                "address": "So11111111111111111111111111111111111111112",
                                "symbol": "SOL",
                                "name": "Wrapped SOL",
                            },
                        }
                    ]
                },
            )
        if host == "api.geckoterminal.com":
            page = request.url.params.get("page", "1")
            if page != "1":
                return httpx.Response(200, json={"data": [], "included": []})
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "attributes": {
                                "name": "SAKURA / SOL",
                                "pool_created_at": "2026-05-10T12:00:00Z",
                                "reserve_in_usd": "4100.0",
                            },
                            "relationships": {
                                "base_token": {"data": {"id": f"solana_{mint_6mo}"}},
                                "dex": {"data": {"id": "pump-fun"}},
                            },
                        }
                    ],
                    "included": [
                        {
                            "id": f"solana_{mint_6mo}",
                            "type": "token",
                            "attributes": {"symbol": "SAKURA", "name": "サクラ"},
                        }
                    ],
                },
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(mock_handler)
    http_client = httpx.AsyncClient(transport=transport)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr("test"), gate, http_client=http_client)

    snap_recent = TokenSnapshot(
        mint=mint_recent,
        symbol="Sakura",
        name="サクラ",
        mcap=2260.0,
        liquidity=2200.0,
        usd_price=0.0000022,
        created_at_ts=now - 178 * 60.0,
        launchpad="pump.fun",
    )
    snap_3d = TokenSnapshot(
        mint=mint_3d,
        symbol="Sakura",
        name="Baby Punch",
        mcap=2850.0,
        liquidity=3200.0,
        usd_price=0.0000028,
        created_at_ts=now - 90.0 * 3600.0,
        launchpad="pump.fun",
    )
    snap_6mo = TokenSnapshot(
        mint=mint_6mo,
        symbol="SAKURA",
        name="サクラ",
        mcap=2480.0,
        liquidity=4100.0,
        usd_price=0.0000025,
        created_at_ts=now - 180 * 86400.0,
        launchpad="pump.fun",
    )

    # Simulate Jupiter keyword search returning ONLY the recent 3h coin (the exact real-world bias!)
    async def fake_search_keyword(_kw: str) -> list[TokenSnapshot]:
        return [snap_recent]

    async def fake_get_by_mints(mints: list[str]) -> dict[str, TokenSnapshot]:
        table = {mint_3d: snap_3d, mint_6mo: snap_6mo, mint_recent: snap_recent}
        return {m: table[m] for m in mints if m in table}

    jup.search_keyword = fake_search_keyword  # type: ignore[method-assign]
    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    finder = OgFinder(
        jupiter=jup,
        store=store,
        http_client=http_client,
        dex_gate=gate,
        gecko_gate=gate,
    )
    ogs = await finder.find_ogs("sakura", now_ts=now)

    assert [c.snapshot.mint for c in ogs] == [mint_6mo, mint_3d, mint_recent]
    assert [c.og_rank for c in ogs] == [1, 2, 3]
    # DexScreener's 90.2h timestamp is earlier than Jupiter's 90.0h timestamp -> preserved!
    assert abs((now - ogs[1].snapshot.created_at_ts) - 90.2 * 3600.0) < 2.0  # type: ignore[operator]

    await http_client.aclose()
    await store.close()


@pytest.mark.asyncio
async def test_multi_wave_og_sakura_passes_prefilter_and_alerts_via_tape_buyers(
    tmp_path: Path,
) -> None:
    """
    Regression test for 5qJndMjxRtK6W8WPBbLeJ7WfvBAw1cmhpxR5Zs7epump:
      - 3.8d old OG had an earlier wave 5h ago (vol_24h=$16,629), quiet prior hour (vol_1h=$186).
      - Enrolled lazily at 14:28:51 with 0 Birdeye CUs.
      - At 14:29:32, 4 buyers bid $315 (MC $2,850 -> $4,100), Jupiter `num_organic_buyers_5m=0`
        while `num_traders_5m=4`, and Birdeye tape confirms 28.3m silence + 4 unique buyers!
    """
    cfg = ScannerConfig(db_path=tmp_path / "sakura.sqlite", sniper_mode=False, revival_mode=True)
    store = StateStore(cfg.db_path)
    await store.open()

    now = 1_763_033_330.0
    mint = "5qJndMjxRtK6W8WPBbLeJ7WfvBAw1cmhpxR5Zs7epump"

    dormant_snap = TokenSnapshot(
        mint=mint,
        symbol="Sakura",
        name="Baby Punch",
        mcap=2850.0,
        liquidity=3100.0,
        usd_price=0.00000285,
        created_at_ts=now - 5410 * 60.0,
        launchpad="pump.fun",
        vol_5m=0.0,
        vol_1h=186.0,
        vol_6h=16400.0,
        vol_24h=16629.0,
        price_change_1h=-4.0,
    )

    verdict = evaluate_prefilter(
        dormant_snap, cfg, store, now_ts=now, proactive_catalyst=True, has_catalyst=True
    )
    assert verdict.passed is True
    assert verdict.reason == "proactive_older_dormant"
    assert verdict.is_proactive_dormant is True

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr("test"), gate)
    be = BirdeyeClient(SecretStr("test_be"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    tape_calls = 0

    async def fake_get_recent_swaps(_mint: str, limit: int = 30) -> tuple[list[SwapEvent], bool]:
        nonlocal tape_calls
        tape_calls += 1
        t_wake = now + 40.0
        return (
            [
                SwapEvent("b1", t_wake - 1.0, 82.0, "buy", "Wallet1"),
                SwapEvent("b2", t_wake - 2.0, 79.0, "buy", "Wallet2"),
                SwapEvent("b3", t_wake - 4.0, 75.0, "buy", "Wallet3"),
                SwapEvent("b4", t_wake - 5.0, 79.0, "buy", "Wallet4"),
                # Prior trade 28.3 minutes before wakeup cluster!
                SwapEvent("p1", t_wake - 28.3 * 60.0, 12.66, "buy", "OldBuyer"),
            ],
            True,
        )

    be.get_recent_swaps = fake_get_recent_swaps  # type: ignore[method-assign]

    alerts: list[tuple[WatchedCandidate, RevivalScoreBreakdown]] = []

    async def on_alert(
        wc: WatchedCandidate, snap: TokenSnapshot, score: RevivalScoreBreakdown
    ) -> bool:
        html_msg = build_alert_html(wc, snap, score)
        assert "OG #7" in html_msg
        alerts.append((wc, score))
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    ok = await watcher.enroll_candidate(
        snap=dormant_snap,
        age_minutes=verdict.age_minutes,
        source_tag="catalyst:sakura",
        is_proactive_dormant=True,
        forced_keyword="sakura",
        forced_burst_count=4,
        og_rank=7,
        now_ts=now,
    )
    assert ok is True
    # Zero Birdeye swap calls spent while unbid!
    assert tape_calls == 0

    # 42s later: 4 wallets bid $315, Jupiter `num_organic_buyers_5m` lags at 0 while `num_traders_5m=4`
    waking_snap = TokenSnapshot(
        mint=mint,
        symbol="Sakura",
        name="Baby Punch",
        mcap=4100.0,
        liquidity=3900.0,
        usd_price=0.0000041,
        created_at_ts=now - 5410 * 60.0,
        launchpad="pump.fun",
        vol_5m=315.0,
        buy_vol_5m=315.0,
        sell_vol_5m=0.0,
        vol_1h=501.0,
        vol_6h=16715.0,
        vol_24h=16944.0,
        num_buys_5m=4,
        num_traders_5m=4,
        num_organic_buyers_5m=0,
        price_change_5m=43.8,
    )

    async def fake_get_by_mints(_mints: list[str]) -> dict[str, TokenSnapshot]:
        return {mint: waking_snap}

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    fired = await watcher.poll_once(now_ts=now + 42.0)
    assert fired == 1
    assert tape_calls == 1
    assert len(alerts) == 1
    assert alerts[0][0].og_rank == 7
    assert abs(alerts[0][0].silence_minutes - 28.2) < 0.3

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_stale_watchlist_trimming_zero_vol_3h_cooldown_and_mcap_eviction(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "stale_trim.sqlite"
    cfg = ScannerConfig(db_path=db_file, sniper_mode=False, revival_mode=True)  # default 24h cooldown > 8h TTL
    store = StateStore(db_file)
    await store.open()

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    fired_mints: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _snap: TokenSnapshot, _score: RevivalScoreBreakdown
    ) -> bool:
        fired_mints.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_763_300_000.0

    m_dead = "DeadZeroVol3hMint1111111111111111111111111"
    m_slow = "SlowActive6hVolMint11111111111111111111111"
    m_moon = "EscapedAbove35kMint11111111111111111111111"
    m_call = "Called24hCooldownMint111111111111111111111"

    for m in (m_dead, m_slow, m_moon, m_call):
        await watcher.enroll_candidate(
            snap=TokenSnapshot(
                mint=m,
                symbol=m[:5].upper(),
                name=m,
                mcap=3200.0,
                liquidity=3000.0,
                usd_price=0.0000032,
                created_at_ts=t0 - 5 * 86400.0,
                launchpad="pump.fun",
            ),
            age_minutes=7200.0,
            source_tag="catalyst:trimtest",
            is_proactive_dormant=True,
            forced_keyword="trimtest",
            forced_burst_count=4,
            og_rank=1,
            now_ts=t0,
        )
    assert watcher.active_count == 4

    # 1) m_call fires at t0 + 30s -> 24h cooldown outlives 8h TTL -> immediately evicted!
    t_30s = t0 + 30.0

    async def snap_at_30s(_mints: list[str]) -> dict[str, TokenSnapshot]:
        out: dict[str, TokenSnapshot] = {}
        for m in _mints:
            if m == m_call:
                out[m] = TokenSnapshot(
                    mint=m,
                    symbol="CALLE",
                    name=m,
                    mcap=6400.0,
                    liquidity=5500.0,
                    usd_price=0.0000064,
                    created_at_ts=t0 - 5 * 86400.0,
                    launchpad="pump.fun",
                    vol_5m=650.0,
                    buy_vol_5m=600.0,
                    sell_vol_5m=50.0,
                    num_organic_buyers_5m=4,
                    price_change_5m=100.0,
                )
            else:
                out[m] = TokenSnapshot(
                    mint=m,
                    symbol=m[:5].upper(),
                    name=m,
                    mcap=3200.0,
                    liquidity=3000.0,
                    usd_price=0.0000032,
                    created_at_ts=t0 - 5 * 86400.0,
                    launchpad="pump.fun",
                )
        return out

    jup.get_by_mints = snap_at_30s  # type: ignore[method-assign]
    assert await watcher.poll_once(now_ts=t_30s) == 1
    assert fired_mints == [m_call]
    assert m_call not in watcher._ring

    # 2) At t0 + 3.2h:
    #    - m_dead has $0 vol across 5m/1h/6h -> evicted!
    #    - m_moon has mcap=$42,000 (>= $35,000) & liq=$12,000 -> evicted!
    #    - m_slow has vol_5m=$0, vol_1h=$0, but vol_6h=$220 -> RETAINED up to 8h!
    t_3_2h = t0 + 3.2 * 3600.0

    async def snap_at_3_2h(_mints: list[str]) -> dict[str, TokenSnapshot]:
        return {
            m_dead: TokenSnapshot(
                mint=m_dead,
                symbol="DEADZ",
                name=m_dead,
                mcap=3100.0,
                liquidity=2900.0,
                usd_price=0.0000031,
                created_at_ts=t0 - 5 * 86400.0,
                launchpad="pump.fun",
                vol_5m=0.0,
                vol_1h=0.0,
                vol_6h=0.0,
            ),
            m_slow: TokenSnapshot(
                mint=m_slow,
                symbol="SLOWA",
                name=m_slow,
                mcap=3900.0,
                liquidity=3400.0,
                usd_price=0.0000039,
                created_at_ts=t0 - 5 * 86400.0,
                launchpad="pump.fun",
                vol_5m=0.0,
                vol_1h=0.0,
                vol_6h=220.0,
            ),
            m_moon: TokenSnapshot(
                mint=m_moon,
                symbol="ESCAP",
                name=m_moon,
                mcap=42000.0,
                liquidity=12000.0,
                usd_price=0.000042,
                created_at_ts=t0 - 5 * 86400.0,
                launchpad="pump.fun",
                vol_5m=150.0,
                vol_6h=18000.0,
            ),
        }

    jup.get_by_mints = snap_at_3_2h  # type: ignore[method-assign]
    # Run across all 4 warm shards so every warm candidate is evaluated
    for idx in range(4):
        await watcher.poll_once(now_ts=t_3_2h + idx * 3.1)

    assert set(watcher._ring.keys()) == {m_slow}
    persisted_mints = {wc.mint for wc in await store.load_watched_candidates(t_3_2h + 15.0)}
    assert persisted_mints == {m_slow}

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_48h_two_tier_watchlist_hot_warm_promotion_and_sqlite_persistence(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "persist.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        sniper_mode=False,
        alert_cooldown_seconds=1800,
        revival_mode=True,
    )
    assert cfg.watch_ttl_seconds == 8.0 * 3600.0
    assert cfg.watch_catalyst_ttl_seconds == 8.0 * 3600.0

    store = StateStore(db_file)
    await store.open()

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    alerted: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _snap: TokenSnapshot, _score: RevivalScoreBreakdown
    ) -> bool:
        alerted.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_763_100_000.0
    mint = "Persistent48hOgMint11111111111111111111111"

    idle_snap = TokenSnapshot(
        mint=mint,
        symbol="GHOST",
        name="Dormant Ghost",
        mcap=2400.0,
        liquidity=2500.0,
        usd_price=0.0000024,
        created_at_ts=t0 - 10 * 86400.0,
        launchpad="pump.fun",
    )

    await watcher.enroll_candidate(
        snap=idle_snap,
        age_minutes=14400.0,
        source_tag="catalyst:ghost",
        is_proactive_dormant=True,
        forced_keyword="ghost",
        forced_burst_count=4,
        og_rank=1,
        now_ts=t0,
    )
    assert watcher.hot_count(t0) == 1
    assert watcher.warm_count(t0) == 0

    # Simulate service restart 20 minutes later (past 90s idle Hot window -> now in Warm Tier!)
    await store.close()

    store2 = StateStore(db_file)
    await store2.open()
    watcher2 = RevivalWatcher(cfg, store2, jup, be, rpc, cat, on_alert=on_alert)
    t_20m = t0 + 20 * 60.0
    restored = await watcher2.hydrate_from_store(now_ts=t_20m)
    assert restored == 1
    assert watcher2.hot_count(t_20m) == 0
    assert watcher2.warm_count(t_20m) == 1

    polled_calls = 0
    current_snap = idle_snap

    async def fake_get_by_mints(_mints: list[str]) -> dict[str, TokenSnapshot]:
        nonlocal polled_calls
        polled_calls += 1
        return {mint: current_snap}

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]

    # First Warm poll runs immediately since _last_warm_poll_ts == 0
    await watcher2.poll_once(now_ts=t_20m)
    assert polled_calls == 1

    # 3 seconds later: single Warm shard candidate is NOT re-polled yet (saves credits!)
    await watcher2.poll_once(now_ts=t_20m + 3.0)
    assert polled_calls == 1

    # 5 hours later (< 8h Catalyst TTL!): scout buy ($60 vol_5m) hits on Warm poll -> promotes back to Hot Tier!
    t_5h = t0 + 5 * 3600.0
    current_snap = TokenSnapshot(
        mint=mint,
        symbol="GHOST",
        name="Dormant Ghost",
        mcap=2650.0,
        liquidity=2600.0,
        usd_price=0.00000265,
        created_at_ts=t0 - 10 * 86400.0,
        launchpad="pump.fun",
        vol_5m=60.0,
        buy_vol_5m=60.0,
        num_organic_buyers_5m=1,
        price_change_5m=10.4,
    )
    await watcher2.poll_once(now_ts=t_5h)
    assert watcher2.hot_count(t_5h) == 1
    assert watcher2.warm_count(t_5h) == 0

    # 3 seconds later (now in 3s Hot Tier!): full wakeup hits -> alerts immediately!
    current_snap = TokenSnapshot(
        mint=mint,
        symbol="GHOST",
        name="Dormant Ghost",
        mcap=5400.0,
        liquidity=4900.0,
        usd_price=0.0000054,
        created_at_ts=t0 - 10 * 86400.0,
        launchpad="pump.fun",
        vol_5m=420.0,
        buy_vol_5m=390.0,
        sell_vol_5m=30.0,
        num_organic_buyers_5m=3,
        price_change_5m=125.0,
    )
    fired = await watcher2.poll_once(now_ts=t_5h + 3.0)
    assert fired == 1
    assert alerted == [mint]
    # Still retained in the 8h Catalyst watchlist (demoted to Warm Tier while on cooldown)!
    assert watcher2.active_count == 1
    assert watcher2.hot_count(t_5h + 3.0) == 0
    assert watcher2.warm_count(t_5h + 3.0) == 1

    # Simulate ANOTHER restart at 6.5h -> still restored from SQLite!
    await watcher2.flush_to_store()
    await store2.close()

    store3 = StateStore(db_file)
    await store3.open()
    watcher3 = RevivalWatcher(cfg, store3, jup, be, rpc, cat, on_alert=on_alert)
    assert await watcher3.hydrate_from_store(now_ts=t0 + 6.5 * 3600.0) == 1

    # Cleared once full 8h Catalyst TTL has elapsed!
    await watcher3.poll_once(now_ts=t0 + 8 * 3600.0 + 1.0)
    assert watcher3.active_count == 0

    await jup.close()
    await be.close()
    await rpc.close()
    await store3.close()


@pytest.mark.asyncio
async def test_legacy_48h_ttl_clamping_and_parallel_jupiter_get_by_mints(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "clamp.sqlite"
    cfg = ScannerConfig(db_path=db_file, sniper_mode=False, revival_mode=True)
    store = StateStore(db_file)
    await store.open()

    now = 1_763_200_000.0

    def _legacy_wc(mint: str, age_hours: float, catalyst: bool) -> WatchedCandidate:
        enrolled = now - age_hours * 3600.0
        return WatchedCandidate(
            mint=mint,
            symbol=mint[:5].upper(),
            name=mint,
            created_at_ts=enrolled - 86400.0,
            age_minutes=1440.0,
            enrolled_at=enrolled,
            expires_at=enrolled + 48.0 * 3600.0,  # Legacy 48h expiry
            hot_until_ts=enrolled + 90.0,
            entry_mcap=3000.0,
            silence_minutes=180.0,
            catalyst_echo=catalyst,
            matched_keyword="alpha" if catalyst else None,
            og_rank=1 if catalyst else None,
        )

    await store.upsert_watched_candidate(_legacy_wc("Cat5hMint11111111111111111111111", 5.0, True))
    await store.upsert_watched_candidate(_legacy_wc("Cat9hExpired11111111111111111111", 9.0, True))
    await store.upsert_watched_candidate(_legacy_wc("Org6hMint11111111111111111111111", 6.0, False))
    await store.upsert_watched_candidate(_legacy_wc("Org9hExpired11111111111111111111", 9.0, False))

    gov = BirdeyeCuGovernor(store)
    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    async def noop_alert(
        _wc: WatchedCandidate, _snap: TokenSnapshot, _score: RevivalScoreBreakdown
    ) -> bool:
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=noop_alert)
    restored = await watcher.hydrate_from_store(now_ts=now)
    assert restored == 2

    persisted = {wc.mint: wc for wc in await store.load_watched_candidates(now)}
    assert set(persisted.keys()) == {
        "Cat5hMint11111111111111111111111",
        "Org6hMint11111111111111111111111",
    }
    assert persisted["Cat5hMint11111111111111111111111"].expires_at == pytest.approx(
        (now - 5.0 * 3600.0) + 8.0 * 3600.0
    )
    assert persisted["Org6hMint11111111111111111111111"].expires_at == pytest.approx(
        (now - 6.0 * 3600.0) + 8.0 * 3600.0
    )

    # Verify concurrent 100-mint chunking in JupiterClient.get_by_mints
    in_flight = 0
    peak_in_flight = 0
    chunk_sizes: list[int] = []

    async def fake_get_json(_path: str, params: dict[str, str] | None = None) -> list[dict[str, object]]:
        nonlocal in_flight, peak_in_flight
        q = (params or {}).get("query", "")
        batch = [m for m in q.split(",") if m]
        chunk_sizes.append(len(batch))
        in_flight += 1
        peak_in_flight = max(peak_in_flight, in_flight)
        await asyncio.sleep(0.02)
        in_flight -= 1
        return [
            {
                "id": m,
                "symbol": f"T{idx}",
                "name": f"Token {idx}",
                "mcap": 4000.0,
                "liquidity": 3000.0,
                "usdPrice": 0.000004,
            }
            for idx, m in enumerate(batch)
        ]

    jup._get_json = fake_get_json  # type: ignore[method-assign]
    mints = [f"MintIdx{i:04d}111111111111111111111111" for i in range(250)] + [
        "MintIdx0000111111111111111111111111"
    ]
    snaps = await jup.get_by_mints(mints)
    assert len(snaps) == 250
    assert sorted(chunk_sizes) == [50, 100, 100]
    assert peak_in_flight >= 2

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()
