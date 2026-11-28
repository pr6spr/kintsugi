from __future__ import annotations

from pathlib import Path
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.og_finder import OgFinder
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.discovery import DiscoveryEngine
from src.models import SwapEvent, TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.watcher import RevivalWatcher, _net_accumulating_buyers


@pytest.mark.asyncio
async def test_sniper_mode_filters_noise_logs_shadow_counterfactuals_and_confirms_runners(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "sniper.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True)  # Default: sniper_mode=True!
    assert cfg.sniper_mode is True
    assert cfg.sniper_max_mcap_catalyst_usd == 14500.0
    assert cfg.sniper_max_mcap_organic_usd == 14500.0
    assert cfg.sniper_min_holders_organic == 45
    assert cfg.sniper_min_holders_catalyst == 45
    assert cfg.sniper_max_solo_dev_mints == 0
    assert cfg.alert_cooldown_seconds == 86400

    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched_mints: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        dispatched_mints.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_800_100_000.0

    # --- 1) Noise setups that used to spam alerts under loose mode -> MUST NOT dispatch! ---
    noise_cases = [
        # a) Late chased $21.5k MCap organic pump (> $20k ceiling)
        (
            TokenSnapshot(
                mint="LateChaseMint",
                symbol="LATE",
                name="Late Chase",
                mcap=21500.0,
                liquidity=9000.0,
                usd_price=0.0000215,
                created_at_ts=t0 - 5 * 86400.0,
                launchpad="pump.fun",
                holder_count=220,
                vol_5m=2200.0,
                buy_vol_5m=1800.0,
                sell_vol_5m=400.0,
                num_organic_buyers_5m=8,
                price_change_5m=45.0,
            ),
            False,
            None,
        ),
        # b) Parabolic +265% 1-candle bundler blowoff (> +105% ceiling)
        (
            TokenSnapshot(
                mint="BlowoffMint",
                symbol="HOPE",
                name="Vertical Blowoff",
                mcap=7800.0,
                liquidity=5000.0,
                usd_price=0.0000078,
                created_at_ts=t0 - 12 * 3600.0,
                launchpad="pump.fun",
                holder_count=130,
                vol_5m=1800.0,
                buy_vol_5m=1600.0,
                sell_vol_5m=200.0,
                num_organic_buyers_5m=8,
                price_change_5m=265.0,
            ),
            False,
            None,
        ),
        # c) Weak $320 5m poke (TAXICAT / Sasha pattern)
        (
            TokenSnapshot(
                mint="WeakFlowMint",
                symbol="POKE",
                name="Tiny Poke",
                mcap=5100.0,
                liquidity=3500.0,
                usd_price=0.0000051,
                created_at_ts=t0 - 6 * 86400.0,
                launchpad="pump.fun",
                holder_count=180,
                vol_5m=320.0,
                buy_vol_5m=320.0,
                sell_vol_5m=0.0,
                num_organic_buyers_5m=5,
                price_change_5m=22.0,
            ),
            False,
            None,
        ),
        # e) Deep OG #12 dilution copycat (!LAMPs OG #23 / paper OG #8 pattern)
        (
            TokenSnapshot(
                mint="DeepOgMint",
                symbol="LAMPS",
                name="Deep OG",
                mcap=3400.0,
                liquidity=3000.0,
                usd_price=0.0000034,
                created_at_ts=t0 - 2 * 86400.0,
                launchpad="pump.fun",
                holder_count=45,
                vol_5m=1150.0,
                buy_vol_5m=1000.0,
                sell_vol_5m=150.0,
                num_organic_buyers_5m=6,
                price_change_5m=38.0,
            ),
            True,
            12,
        ),
    ]

    for idx, (snap, is_cat, ogr) in enumerate(noise_cases):
        await watcher.enroll_candidate(
            snap,
            age_minutes=3000.0,
            source_tag="catalyst:lamps" if is_cat else "screener",
            is_proactive_dormant=False,
            forced_keyword="lamps" if is_cat else None,
            forced_burst_count=5 if is_cat else 0,
            og_rank=ogr,
            now_ts=t0 + idx,
        )

    assert dispatched_mints == []

    # --- 2) 1-Tick Sniper Pump & Dump (arms at t0+10, dumps -20% before 15s hold check!) ---
    spoof_arm = TokenSnapshot(
        mint="SpoofBundleMint",
        symbol="SPOOF",
        name="10s Bundle",
        mcap=7200.0,
        liquidity=4500.0,
        usd_price=0.0000072,
        created_at_ts=t0 - 8 * 86400.0,
        launchpad="pump.fun",
        holder_count=120,
        vol_5m=1450.0,
        buy_vol_5m=1220.0,
        sell_vol_5m=230.0,
        num_organic_buyers_5m=6,
        price_change_5m=34.0,
    )
    await watcher.enroll_candidate(
        spoof_arm, age_minutes=11520.0, source_tag="screener", now_ts=t0 + 10.0
    )
    assert dispatched_mints == []  # Armed in Hot Tier, NOT yet dispatched!

    # --- 3) Genuine A+ Organic Runner ($Rex / :p profile inside 64.0-80.9 sweet spot, holds & builds!) ---
    rex_arm = TokenSnapshot(
        mint="RexSniperWinner",
        symbol="Rex",
        name="Rex",
        mcap=7600.0,
        liquidity=5200.0,
        usd_price=0.0000076,
        created_at_ts=t0 - 3 * 86400.0,
        launchpad="pump.fun",
        holder_count=110,
        vol_5m=1500.0,
        buy_vol_5m=1260.0,
        sell_vol_5m=240.0,
        num_organic_buyers_5m=7,
        price_change_5m=38.0,
    )
    await watcher.enroll_candidate(
        rex_arm, age_minutes=4320.0, source_tag="screener", now_ts=t0 + 10.0
    )
    assert dispatched_mints == []  # Armed at t0+10, awaiting 15s hold confirmation!

    # 16 seconds later (t0 + 26.0): SpoofBundleMint dumped to $5,300 (-26%), while Rex built to $8,200!
    spoof_dumped = TokenSnapshot(
        mint="SpoofBundleMint",
        symbol="SPOOF",
        name="10s Bundle",
        mcap=5300.0,
        liquidity=3600.0,
        usd_price=0.0000053,
        created_at_ts=t0 - 8 * 86400.0,
        launchpad="pump.fun",
        holder_count=115,
        vol_5m=1550.0,
        buy_vol_5m=1220.0,
        sell_vol_5m=330.0,
        num_organic_buyers_5m=6,
        price_change_5m=15.0,
    )
    rex_confirmed = TokenSnapshot(
        mint="RexSniperWinner",
        symbol="Rex",
        name="Rex",
        mcap=8200.0,
        liquidity=5600.0,
        usd_price=0.0000082,
        created_at_ts=t0 - 3 * 86400.0,
        launchpad="pump.fun",
        holder_count=118,
        vol_5m=1640.0,
        buy_vol_5m=1380.0,
        sell_vol_5m=260.0,
        num_organic_buyers_5m=7,
        price_change_5m=46.0,
    )

    async def fake_get_by_mints(_mints: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "SpoofBundleMint": spoof_dumped,
            "RexSniperWinner": rex_confirmed,
        }

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 56.0)
    assert fired == 1
    assert dispatched_mints == ["RexSniperWinner"]

    # Verify SQLite recorded BOTH the 1 live call (dispatched=1) AND the suppressed shadow setups (dispatched=0)!
    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, dispatched, suppressed_reason, ROUND(total_score, 1) FROM alert_call_log ORDER BY id ASC"
    ) as cur:
        rows = await cur.fetchall()

    live_rows = [r for r in rows if r[1] == 1]
    shadow_rows = [r for r in rows if r[1] == 0]
    assert len(live_rows) == 1
    assert live_rows[0][0] == "RexSniperWinner"
    assert live_rows[0][2] == ""
    assert live_rows[0][3] >= 75.0

    shadow_reasons = {r[0]: r[2] for r in shadow_rows}
    assert shadow_reasons["LateChaseMint"] == "mcap_above_sniper_cap"
    assert shadow_reasons["BlowoffMint"] == "parabolic_blowoff_5m"
    assert shadow_reasons["WeakFlowMint"] == "insufficient_buy_vol"
    assert shadow_reasons["DeepOgMint"] == "og_rank_too_deep"
    assert shadow_reasons["SpoofBundleMint"] == "failed_hold_confirmation"

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_canonical_og_dominance_and_wash_bot_deployer_guards(
    tmp_path: Path,
) -> None:
    # 0) Swap-tape ping-pong ring: 4 wallets buying $90 & selling $90 in the same window -> 0 net buyers!
    ping_pong = [
        SwapEvent("b1", 100.0, 90.0, "buy", "BotA"),
        SwapEvent("s1", 102.0, 90.0, "sell", "BotA"),
        SwapEvent("b2", 103.0, 90.0, "buy", "BotB"),
        SwapEvent("s2", 104.0, 90.0, "sell", "BotB"),
        SwapEvent("b3", 105.0, 120.0, "buy", "RealHolder"),
    ]
    assert _net_accumulating_buyers(ping_pong, min_usd=5.0) == {"RealHolder"}

    db_file = tmp_path / "canonical_dom.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True)
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_800_200_000.0

    # 1) Canonical OG Ranking + Top-3 Enrollment Cap:
    #    TestMint0 deployed 1h earlier with ONLY 3 holders (aborted test deploy),
    #    while CanonicalOg_1..5 have 30..180 real holders!
    chain_ogs = [
        TokenSnapshot(
            mint="Dead3HolderTestMint",
            symbol="KITSUNE",
            name="Kitsune Test",
            mcap=2200.0,
            liquidity=2100.0,
            usd_price=0.0000022,
            created_at_ts=t0 - 15 * 86400.0 - 3600.0,
            launchpad="pump.fun",
            holder_count=3,
        )
    ] + [
        TokenSnapshot(
            mint=f"CanonicalOg_{i}",
            symbol="KITSUNE",
            name=f"Kitsune {i}",
            mcap=2600.0 + i * 100.0,
            liquidity=2800.0,
            usd_price=0.0000026,
            created_at_ts=t0 - (15 - i) * 86400.0,
            launchpad="pump.fun",
            holder_count=150 - i * 15,
        )
        for i in range(1, 6)
    ]

    og_finder = OgFinder(jupiter=jup, store=store)

    async def fake_dex(_kw: str) -> list:
        return []

    async def fake_gecko(_kw: str) -> list:
        return []

    async def fake_jup_search(_kw: str) -> list[TokenSnapshot]:
        return chain_ogs

    og_finder._fetch_dexscreener = fake_dex  # type: ignore[method-assign]
    og_finder._fetch_geckoterminal = fake_gecko  # type: ignore[method-assign]
    jup.search_keyword = fake_jup_search  # type: ignore[method-assign]

    ranked = await og_finder.find_ogs("kitsune", now_ts=t0, min_canonical_holders=12)
    # 3-holder test mint stripped! CanonicalOg_1 is crowned OG #1!
    assert [c.snapshot.mint for c in ranked] == [
        "CanonicalOg_1",
        "CanonicalOg_2",
        "CanonicalOg_3",
        "CanonicalOg_4",
        "CanonicalOg_5",
    ]
    assert ranked[0].og_rank == 1

    disc = DiscoveryEngine(cfg, store, jup, be, cat, watcher, og_finder=og_finder)
    enrolled_n = await disc.handle_proactive_keyword_burst(
        "kitsune", burst_count=5, now_ts=t0
    )
    # Enrolls up to Top 5 Canonical OGs (0 Birdeye CUs; #4-#5 gated by >=85% dominance)
    assert enrolled_n == 5
    assert watcher.active_count == 5

    # 2) Cross-OG Volume Dominance (>=65% required):
    #    CanonicalOg_1 ($1,100 buy vol = 52.4%) vs CanonicalOg_2 ($1,000 buy vol = 47.6%) -> BOTH blocked!
    split_1 = TokenSnapshot(
        mint="CanonicalOg_1",
        symbol="KITSUNE",
        name="Kitsune 1",
        mcap=4200.0,
        liquidity=3800.0,
        usd_price=0.0000042,
        created_at_ts=t0 - 14 * 86400.0,
        launchpad="pump.fun",
        holder_count=135,
        vol_5m=1250.0,
        buy_vol_5m=1100.0,
        sell_vol_5m=150.0,
        num_organic_buyers_5m=6,
        price_change_5m=42.0,
    )
    split_2 = TokenSnapshot(
        mint="CanonicalOg_2",
        symbol="KITSUNE",
        name="Kitsune 2",
        mcap=4100.0,
        liquidity=3700.0,
        usd_price=0.0000041,
        created_at_ts=t0 - 13 * 86400.0,
        launchpad="pump.fun",
        holder_count=120,
        vol_5m=1150.0,
        buy_vol_5m=1000.0,
        sell_vol_5m=150.0,
        num_organic_buyers_5m=6,
        price_change_5m=38.0,
    )

    current_map: dict[str, TokenSnapshot] = {
        "CanonicalOg_1": split_1,
        "CanonicalOg_2": split_2,
    }

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return current_map

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 6.0)
    await watcher.poll_once(now_ts=t0 + 24.0)
    assert dispatched == []  # Split 54%/46% -> neither OG crowned!

    # Now trenches crown CanonicalOg_1 ($1,150 buy vol vs $300 = 79.3% >= 65%, 72-80.9 sweet spot) -> arms & fires!
    crowned_1 = TokenSnapshot(
        mint="CanonicalOg_1",
        symbol="KITSUNE",
        name="Kitsune 1",
        mcap=7800.0,
        liquidity=4300.0,
        usd_price=0.0000078,
        created_at_ts=t0 - 14 * 86400.0,
        launchpad="pump.fun",
        holder_count=65,
        vol_5m=1370.0,
        buy_vol_5m=1150.0,
        sell_vol_5m=220.0,
        num_organic_buyers_5m=6,
        price_change_5m=34.0,
    )
    faded_2 = TokenSnapshot(
        mint="CanonicalOg_2",
        symbol="KITSUNE",
        name="Kitsune 2",
        mcap=3400.0,
        liquidity=3200.0,
        usd_price=0.0000034,
        created_at_ts=t0 - 13 * 86400.0,
        launchpad="pump.fun",
        holder_count=118,
        vol_5m=380.0,
        buy_vol_5m=300.0,
        sell_vol_5m=80.0,
        num_organic_buyers_5m=3,
        price_change_5m=12.0,
    )
    current_map = {"CanonicalOg_1": crowned_1, "CanonicalOg_2": faded_2}
    await watcher.poll_once(now_ts=t0 + 30.0)  # Arms CanonicalOg_1
    assert dispatched == []
    await watcher.poll_once(now_ts=t0 + 76.0)  # Confirms 46s hold (>=45s) -> dispatches!
    assert dispatched == ["CanonicalOg_1"]

    # 3) Wash-Bot Churn -> MUST suppress!
    wash_loop = TokenSnapshot(
        mint="WashChurnMint",
        symbol="WASHBOT",
        name="Wash Loop",
        mcap=5400.0,
        liquidity=4200.0,
        usd_price=0.0000054,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        holder_count=125,
        vol_5m=1800.0,
        buy_vol_5m=1450.0,
        sell_vol_5m=350.0,
        num_buys_5m=24,
        num_sells_5m=16,
        num_traders_5m=4,  # 40 swaps across 4 wallets = 10.0 txs/trader (> 5.5 wash cap!)
        num_organic_buyers_5m=6,
        price_change_5m=39.0,
        dev_mints=2,
    )
    await watcher.enroll_candidate(wash_loop, age_minutes=7200.0, now_ts=t0 + 81.0)
    assert dispatched == ["CanonicalOg_1"]

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, suppressed_reason FROM alert_call_log WHERE dispatched = 0"
    ) as cur:
        sup_map = {r[0]: r[1] for r in await cur.fetchall()}

    assert sup_map["CanonicalOg_2"] == "og_volume_split"
    assert sup_map["WashChurnMint"] == "wash_bot_volume"

    await disc.close()
    await og_finder.close()
    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v4_fixes_longuro_self_disarm_fading_hold_nicki_inflow_and_organic_score(
    tmp_path: Path,
) -> None:
    from src.scoring.revival_score import compute_revival_score

    # 1) HEALTH (14 buyers, +$660 net buy, +37.1% 5m, 65 holders, 120m silence) clears 64 in v4!
    health_bd = compute_revival_score(
        silence_minutes=120.0,
        organic_buyers_5m=14,
        buy_skew_5m=937.0 / (937.0 + 277.0),
        catalyst_echo=False,
        mcap_usd=8928.0,
        net_buy_5m_usd=660.0,
        holder_count=65,
        price_change_5m=37.1,
    )
    assert health_bd.total_score >= 64.0
    assert health_bd.velocity_pts >= 10.0

    db_file = tmp_path / "v4_fixes.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True)
    assert cfg.sniper_confirm_hold_min_ratio == 0.98
    assert cfg.sniper_confirm_hold_seconds == 45.0
    assert cfg.sniper_max_price_change_5m_pct == 105.0

    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_800_300_000.0

    # 2) LONGURO pattern: arms at $4,351 (+42% 5m, 130 holders), then rips to $11,200 (+245% 5m) during 45s hold!
    #    Must NEVER self-disarm on parabolic_blowoff_5m or $10k cap (and stays in 72.0-80.9 sweet spot)!
    longuro_arm = TokenSnapshot(
        mint="LonguroMint",
        symbol="LONGURO",
        name="Stoic Elephant",
        mcap=7800.0,
        liquidity=3900.0,
        usd_price=0.0000078,
        created_at_ts=t0 - 3 * 86400.0,
        launchpad="pump.fun",
        holder_count=130,
        vol_5m=1160.0,
        buy_vol_5m=960.0,
        sell_vol_5m=200.0,
        num_organic_buyers_5m=6,
        price_change_5m=42.0,
        dev_balance_pct=0.0,
        dev_mints=97,
        dev_migrations=0,  # 0% dev, >6h old, & >=120 community holders -> exempted from bot_deployer_farm!
    )
    await watcher.enroll_candidate(
        longuro_arm,
        age_minutes=4320.0,
        source_tag="catalyst:longuro",
        forced_keyword="longuro",
        forced_burst_count=4,
        og_rank=3,
        now_ts=t0,
    )

    # 3) Squirrel/buck -3% hold fade ($7,800 -> $7,566 = 0.97x < 0.98x) -> MUST disarm & suppress!
    fading_arm = TokenSnapshot(
        mint="FadingHoldMint",
        symbol="FADE",
        name="Fading Hold",
        mcap=7800.0,
        liquidity=5100.0,
        usd_price=0.0000078,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        holder_count=90,
        vol_5m=1360.0,
        buy_vol_5m=1160.0,
        sell_vol_5m=200.0,
        num_organic_buyers_5m=6,
        price_change_5m=34.0,
    )
    await watcher.enroll_candidate(
        fading_arm,
        age_minutes=7200.0,
        source_tag="catalyst:fade",
        forced_keyword="fade",
        forced_burst_count=4,
        og_rank=1,
        now_ts=t0,
    )

    # 4) NICKI zero-sell Organic stair-step ($910 buy / $0 sell = 100% skew, +$910 net >= $900) -> arms!
    nicki_arm = TokenSnapshot(
        mint="NickiZeroSellMint",
        symbol="NICKI",
        name="Zero Sell Stairstep",
        mcap=6910.0,
        liquidity=5400.0,
        usd_price=0.00000691,
        created_at_ts=t0 - 19 * 86400.0,
        launchpad="pump.fun",
        holder_count=586,
        vol_5m=910.0,
        buy_vol_5m=910.0,
        sell_vol_5m=0.0,
        num_organic_buyers_5m=5,
        price_change_5m=24.0,
        dev_balance_pct=0.0,
        dev_mints=898,  # 0% dev & 19d old -> exempted!
    )
    await watcher.enroll_candidate(nicki_arm, age_minutes=27360.0, now_ts=t0)

    assert dispatched == []  # Longuro, FadingHold, Nicki armed!

    # Poll 16s later:
    #  - Longuro accelerated to $11,200 (+245% 5m) -> MUST dispatch!
    #  - FadingHold faded -3.0% to $7,566 -> MUST fail >=0.98x hold!
    #  - Nicki stepped up to $7,150 -> MUST dispatch!
    longuro_rip = TokenSnapshot(
        mint="LonguroMint",
        symbol="LONGURO",
        name="Stoic Elephant",
        mcap=11200.0,
        liquidity=7800.0,
        usd_price=0.0000112,
        created_at_ts=t0 - 3 * 86400.0,
        launchpad="pump.fun",
        holder_count=135,
        vol_5m=1640.0,
        buy_vol_5m=1320.0,
        sell_vol_5m=320.0,
        num_organic_buyers_5m=6,
        price_change_5m=245.0,
        dev_balance_pct=0.0,
        dev_mints=97,
    )
    fading_after = TokenSnapshot(
        mint="FadingHoldMint",
        symbol="FADE",
        name="Fading Hold",
        mcap=7566.0,  # 0.970x < 0.980x!
        liquidity=4950.0,
        usd_price=0.000007566,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        holder_count=90,
        vol_5m=1360.0,
        buy_vol_5m=1160.0,
        sell_vol_5m=200.0,
        num_organic_buyers_5m=6,
        price_change_5m=34.0,
    )
    nicki_after = TokenSnapshot(
        mint="NickiZeroSellMint",
        symbol="NICKI",
        name="Zero Sell Stairstep",
        mcap=7150.0,
        liquidity=5550.0,
        usd_price=0.00000715,
        created_at_ts=t0 - 19 * 86400.0,
        launchpad="pump.fun",
        holder_count=588,
        vol_5m=960.0,
        buy_vol_5m=960.0,
        sell_vol_5m=0.0,
        num_organic_buyers_5m=6,
        price_change_5m=28.0,
        dev_balance_pct=0.0,
        dev_mints=898,
    )

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "LonguroMint": longuro_rip,
            "FadingHoldMint": fading_after,
            "NickiZeroSellMint": nicki_after,
        }

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 46.0)

    assert set(dispatched) == {"LonguroMint", "NickiZeroSellMint"}

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, score_version, dispatched, suppressed_reason, velocity_pts FROM alert_call_log"
    ) as cur:
        log_rows = {r[0]: r for r in await cur.fetchall()}

    assert log_rows["LonguroMint"][1] == "v7.2"
    assert log_rows["LonguroMint"][2] == 1
    assert log_rows["LonguroMint"][4] > 0.0
    assert log_rows["NickiZeroSellMint"][2] == 1
    assert log_rows["FadingHoldMint"][2] == 0
    assert log_rows["FadingHoldMint"][3] == "failed_hold_confirmation"

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v5_anti_pump_and_dump_guards(tmp_path: Path) -> None:
    db_file = tmp_path / "v5_anti_pnd.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True)
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_800_500_000.0

    # 1) Immediate Sniper Gate Rejections:
    #    - Bluehaven/ODDME 41% bundled top10
    #    - Nutella/COCO 22-holder serial factory shell (devMints=1909, holders=55 < 120)
    #    - Tanisha/ODDME 66% mid-distribution skew (< 74%)
    #    - HOMEBADGE -20% 1h dead-cat bounce into overhead supply
    #    - ODDME +165% un-armed vertical blowoff (> +105%)
    reject_cases = [
        TokenSnapshot(
            mint="BundledRingMint",
            symbol="ODDME",
            name="Bundled Ring",
            mcap=6100.0,
            liquidity=4500.0,
            usd_price=0.0000061,
            created_at_ts=t0 - 2 * 86400.0,
            launchpad="pump.fun",
            holder_count=150,
            top_holders_pct=41.2,
            vol_5m=1800.0,
            buy_vol_5m=1500.0,
            sell_vol_5m=300.0,
            num_organic_buyers_5m=8,
            price_change_5m=55.0,
            price_change_1h=55.0,
        ),
        TokenSnapshot(
            mint="MidDistributionMint",
            symbol="TANISHA",
            name="Mid Distribution",
            mcap=5200.0,
            liquidity=4200.0,
            usd_price=0.0000052,
            created_at_ts=t0 - 30 * 86400.0,
            launchpad="pump.fun",
            holder_count=250,
            top_holders_pct=22.0,
            vol_5m=2400.0,
            buy_vol_5m=1600.0,
            sell_vol_5m=800.0,  # 66.7% skew < 74%!
            num_organic_buyers_5m=9,
            price_change_5m=35.0,
            price_change_1h=35.0,
        ),
        TokenSnapshot(
            mint="OverheadBounceMint",
            symbol="HOMEBADGE",
            name="Overhead Dead Cat",
            mcap=7800.0,
            liquidity=5200.0,
            usd_price=0.0000078,
            created_at_ts=t0 - 10 * 3600.0,
            launchpad="pump.fun",
            holder_count=182,
            top_holders_pct=28.0,
            vol_5m=1300.0,
            buy_vol_5m=1150.0,
            sell_vol_5m=150.0,
            num_organic_buyers_5m=8,
            price_change_5m=48.0,
            price_change_1h=-20.0,  # Dumped from $15k inside the past hour!
        ),
    ]
    await watcher.enroll_candidate(reject_cases[0], age_minutes=2880.0, now_ts=t0)
    await watcher.enroll_candidate(reject_cases[1], age_minutes=43200.0, now_ts=t0 + 2.0)
    await watcher.enroll_candidate(reject_cases[2], age_minutes=600.0, now_ts=t0 + 3.0)
    assert dispatched == []

    # 2) Three candidates arm cleanly at t0+10:
    #    a) PostWickDumpMint: already wicked to $16k 4 minutes ago, caught on swap tape (-60% off 15m high)!
    #    b) FlipChurnMint: 4 of 7 (57% >= 30%) 5m buyers already dumped in same 5m window!
    #    c) PeakRolloverMint: arms at $5,000, spikes to $9,500 at +15s, rolls over to $6,800 at +46s (<0.92x peak)!
    #    d) TiredCleanWinner: clean organic accumulation, holds 45s, clean swap tape -> DISPATCHES!
    def _mk_clean(mint: str, mc: float = 5600.0, px: float = 0.0000056) -> TokenSnapshot:
        return TokenSnapshot(
            mint=mint,
            symbol=mint[:6].upper(),
            name=mint,
            mcap=mc,
            liquidity=4600.0,
            usd_price=px,
            created_at_ts=t0 - 3 * 86400.0,
            launchpad="pump.fun",
            holder_count=95,
            top_holders_pct=24.7,
            vol_5m=1450.0,
            buy_vol_5m=1250.0,
            sell_vol_5m=200.0,
            num_organic_buyers_5m=7,
            price_change_5m=46.0,
            price_change_1h=55.0,
            dev_mints=3,
        )

    tape_by_mint: dict[str, list[SwapEvent]] = {
        # Initial silence verification swaps (only 1 wakeup buy after long flatline)
        m: [
            SwapEvent("w1", t0 + 9.0, 200.0, "buy", "W1", 0.0000056),
            SwapEvent("old", t0 - 7200.0, 50.0, "sell", "OldW", 0.0000030),
        ]
        for m in ("PostWickDumpMint", "FlipChurnMint", "PeakRolloverMint", "TiredCleanWinner")
    }

    async def fake_swaps(mint: str, limit: int = 30, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        return tape_by_mint.get(mint, []), True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    for m in ("PostWickDumpMint", "FlipChurnMint", "PeakRolloverMint", "TiredCleanWinner"):
        await watcher.enroll_candidate(_mk_clean(m), age_minutes=4320.0, now_ts=t0 + 10.0)
    assert dispatched == []

    # At t0 + 25s (15s into hold): PeakRolloverMint spikes to $9,500!
    snap_mid = {
        "PostWickDumpMint": _mk_clean("PostWickDumpMint", 5800.0, 0.0000058),
        "FlipChurnMint": _mk_clean("FlipChurnMint", 5800.0, 0.0000058),
        "PeakRolloverMint": _mk_clean("PeakRolloverMint", 9500.0, 0.0000095),
        "TiredCleanWinner": _mk_clean("TiredCleanWinner", 5900.0, 0.0000059),
    }

    async def fake_mints_mid(_m: list[str]) -> dict[str, TokenSnapshot]:
        return snap_mid

    jup.get_by_mints = fake_mints_mid  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 25.0)
    assert dispatched == []

    # At t0 + 56s (46s >= 45s hold):
    # - PostWickDumpMint had a $0.000016 swap 4m ago -> $0.0000060 is -62.5% off 15m high -> post_wick_dump!
    tape_by_mint["PostWickDumpMint"] = [
        SwapEvent("hi", t0 - 200.0, 450.0, "buy", "PumpRing1", 0.0000160),
        SwapEvent("cur", t0 + 55.0, 120.0, "buy", "LateBuyer", 0.0000060),
    ]
    # - FlipChurnMint has 7 buyers in last 5m and 3 of them (42.8% >= 30%) already sold!
    tape_by_mint["FlipChurnMint"] = [
        SwapEvent(f"b{i}", t0 + 20.0 + i, 120.0, "buy", f"B{i}", 0.0000059) for i in range(7)
    ] + [
        SwapEvent(f"s{i}", t0 + 40.0 + i, 115.0, "sell", f"B{i}", 0.0000059) for i in range(3)
    ]
    # - TiredCleanWinner has 7 distinct accumulating buyers, 0 flippers, trading right at 15m high!
    tape_by_mint["TiredCleanWinner"] = [
        SwapEvent(f"tb{i}", t0 + 20.0 + i * 3, 160.0, "buy", f"RealBuyer{i}", 0.0000061)
        for i in range(7)
    ]

    snap_final = {
        "PostWickDumpMint": _mk_clean("PostWickDumpMint", 6000.0, 0.0000060),
        "FlipChurnMint": _mk_clean("FlipChurnMint", 5900.0, 0.0000059),
        "PeakRolloverMint": _mk_clean("PeakRolloverMint", 6800.0, 0.0000068),  # -28.4% off $9,500 peak!
        "TiredCleanWinner": _mk_clean("TiredCleanWinner", 6150.0, 0.00000615),
    }

    async def fake_mints_final(_m: list[str]) -> dict[str, TokenSnapshot]:
        return snap_final

    jup.get_by_mints = fake_mints_final  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 56.0)
    assert fired == 1
    assert dispatched == ["TiredCleanWinner"]

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        res_map = {r[0]: (r[1], r[2]) for r in await cur.fetchall()}

    assert res_map["BundledRingMint"] == (0, "bundled_top_holders")
    assert res_map["MidDistributionMint"] == (0, "heavy_sell_distribution")
    assert res_map["OverheadBounceMint"] == (0, "overhead_1h_supply")
    assert res_map["PeakRolloverMint"] == (0, "failed_hold_confirmation")
    assert res_map["PostWickDumpMint"] == (0, "post_wick_dump")
    assert res_map["FlipChurnMint"] == (0, "sniper_flip_churn")
    assert res_map["TiredCleanWinner"] == (1, "")

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v5_1_gta_20k_cap_no_holder_or_devmints_cap_and_txs_cu_fallback(
    tmp_path: Path,
) -> None:
    from src.prefilter import evaluate_prefilter

    db_file = tmp_path / "v5_1.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_max_mcap_organic_usd=20000.0,
        sniper_max_mcap_catalyst_usd=20000.0,
        sniper_armed_max_mcap_usd=30000.0,
        sniper_min_holders_organic=0,
        sniper_min_holders_catalyst=0,
        birdeye_daily_cu_budget=80000,
        birdeye_screener_daily_cu=42000,
        birdeye_turbo_daily_cu=4000,
        birdeye_txs_daily_cu=34000,
    )
    assert cfg.birdeye_screener_daily_cu == 42000
    assert cfg.birdeye_turbo_daily_cu == 4000
    assert cfg.birdeye_txs_daily_cu == 34000
    assert cfg.sniper_max_mcap_organic_usd == 20000.0
    assert cfg.sniper_max_mcap_catalyst_usd == 20000.0
    assert cfg.sniper_armed_max_mcap_usd == 30000.0
    assert cfg.sniper_min_holders_organic == 0
    assert cfg.sniper_min_holders_catalyst == 0
    assert cfg.sniper_max_solo_dev_mints == 0
    assert cfg.sniper_zero_sell_min_net_inflow_organic_usd == 900.0

    store = StateStore(db_file)
    await store.open()

    # 1) Prefilter rejects nameless UNKNOWN pools & <$25 dust pokes at 0 Birdeye CUs
    t0 = 1_800_600_000.0
    unknown_snap = TokenSnapshot(
        mint="UnknownPoolMint",
        symbol="UNKNOWN",
        name="",
        mcap=4500.0,
        liquidity=3500.0,
        usd_price=0.0000045,
        created_at_ts=t0 - 86400.0,
        launchpad="pump.fun",
        vol_5m=300.0,
        buy_vol_5m=300.0,
    )
    assert evaluate_prefilter(unknown_snap, cfg, store, now_ts=t0).reason == "missing_metadata"

    dust_snap = TokenSnapshot(
        mint="DustPokeMint",
        symbol="DUST",
        name="Dust Poke",
        mcap=4500.0,
        liquidity=3500.0,
        usd_price=0.0000045,
        created_at_ts=t0 - 86400.0,
        launchpad="pump.fun",
        vol_5m=12.0,
        buy_vol_5m=12.0,
    )
    assert evaluate_prefilter(dust_snap, cfg, store, now_ts=t0).reason == "dust_5m_volume"

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(
        store,
        screener_cap=cfg.birdeye_screener_daily_cu,
        turbo_cap=cfg.birdeye_turbo_daily_cu,
        txs_cap=cfg.birdeye_txs_daily_cu,
    )
    be = BirdeyeClient(SecretStr("test-be-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr("https://example-rpc.invalid"), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    swaps_called: list[str] = []

    async def fake_be_swaps(mint: str, limit: int = 30, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        swaps_called.append(mint)
        if not await be.can_fetch_txs():
            return [], False
        return [
            SwapEvent(f"b{i}", t0 + 1.0 + i, 150.0, "buy", f"Buyer{i}", 0.0000145)
            for i in range(7)
        ], True

    async def fake_rpc_swaps(
        mint: str,
        graduated_pool: str | None = None,
        first_pool_id: str | None = None,
        limit: int = 30,
    ) -> tuple[list[SwapEvent], bool]:
        # RPC fallback never extracts owner addresses on ungraduated curves (owner="")
        return [
            SwapEvent("rpc1", t0 + 2.0, 200.0, "buy", ""),
            SwapEvent("rpc0", t0 - 14400.0, 50.0, "sell", ""),
        ], True

    be.get_recent_swaps = fake_be_swaps  # type: ignore[method-assign]
    rpc.get_recent_activity_swaps = fake_rpc_swaps  # type: ignore[method-assign]

    # 2) 0-CU Jupiter flatline latching on sub-Stage-1 scout enrollment (vol_5m == vol_1h == vol_24h == $80)
    scout_snap = TokenSnapshot(
        mint="ZeroCuScoutMint",
        symbol="SCOUT",
        name="Silent Scout",
        mcap=4200.0,
        liquidity=3500.0,
        usd_price=0.0000042,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        vol_5m=80.0,
        buy_vol_5m=80.0,
        vol_1h=80.0,
        vol_6h=80.0,
        vol_24h=80.0,
    )
    assert await watcher.enroll_candidate(scout_snap, age_minutes=7200.0, now_ts=t0) is True
    assert swaps_called == []  # 0 Birdeye txs CUs spent!
    assert watcher._ring["ZeroCuScoutMint"].silence_verified is True

    # 3) GTA$ profile: 10.7d old (15,413m), 12 holders, devMints=23,621, breaking out at $14.5k (<= $20k)
    #    and expanding to $22.8k (<= $26k armed cap) across 45s hold -> MUST arm & dispatch!
    gta_mint = "8HdzcabjCJQLQsnnoxEhC7HqEWnbkhmysNXzZbidpump"
    gta_arm = TokenSnapshot(
        mint=gta_mint,
        symbol="GTA$",
        name="GTA Dollar",
        mcap=14500.0,
        liquidity=9200.0,
        usd_price=0.0000145,
        created_at_ts=t0 - 15413 * 60.0,
        launchpad="pump.fun",
        holder_count=12,
        top_holders_pct=24.0,
        dev_mints=23621,
        vol_5m=1650.0,
        buy_vol_5m=1500.0,
        sell_vol_5m=150.0,
        vol_1h=1650.0,
        vol_6h=1650.0,
        vol_24h=1650.0,
        num_organic_buyers_5m=7,
        price_change_5m=65.0,
        price_change_1h=65.0,
    )
    await watcher.enroll_candidate(gta_arm, age_minutes=15413.0, now_ts=t0 + 5.0)
    assert watcher._ring[gta_mint].armed_at_ts == t0 + 5.0

    # 4) Exhaust Birdeye txs CU sub-bucket (34,000 / 34,000) and verify ungraduated curve (DCYC pattern:
    #    num_organic_buyers_5m=0, num_traders_5m=6, num_net_buyers_5m=6) still resolves 6 buyers & arms!
    assert await gov.try_consume("txs", 34000) is True
    assert await be.can_fetch_txs() is False

    dcyc_arm = TokenSnapshot(
        mint="DcycUngraduatedMint",
        symbol="DCYC",
        name="DCYC Curve",
        mcap=6200.0,
        liquidity=4800.0,
        usd_price=0.0000062,
        created_at_ts=t0 - 8 * 86400.0,
        launchpad="pump.fun",
        holder_count=18,
        top_holders_pct=21.0,
        dev_mints=420,
        vol_5m=910.0,
        buy_vol_5m=910.0,
        sell_vol_5m=0.0,  # $910 >= $900 zero-sell stair-step (<= $8k MCap)!
        vol_1h=780.0,
        vol_6h=780.0,
        vol_24h=780.0,
        num_organic_buyers_5m=0,
        num_traders_5m=6,
        num_net_buyers_5m=6,
        price_change_5m=38.0,
        price_change_1h=38.0,
    )
    await watcher.enroll_candidate(dcyc_arm, age_minutes=11520.0, now_ts=t0 + 6.0)
    assert watcher._ring["DcycUngraduatedMint"].armed_at_ts == t0 + 6.0

    gta_confirm = TokenSnapshot(
        mint=gta_mint,
        symbol="GTA$",
        name="GTA Dollar",
        mcap=22800.0,  # Above $20k initial cap, inside $26k armed cap!
        liquidity=12500.0,
        usd_price=0.0000228,
        created_at_ts=t0 - 15413 * 60.0,
        launchpad="pump.fun",
        holder_count=19,
        top_holders_pct=22.5,
        dev_mints=23621,
        vol_5m=3200.0,
        buy_vol_5m=2950.0,
        sell_vol_5m=250.0,
        num_organic_buyers_5m=9,
        price_change_5m=135.0,
        price_change_1h=135.0,
    )
    dcyc_confirm = TokenSnapshot(
        mint="DcycUngraduatedMint",
        symbol="DCYC",
        name="DCYC Curve",
        mcap=7400.0,
        liquidity=5500.0,
        usd_price=0.0000074,
        created_at_ts=t0 - 8 * 86400.0,
        launchpad="pump.fun",
        holder_count=22,
        top_holders_pct=20.0,
        dev_mints=420,
        vol_5m=920.0,
        buy_vol_5m=920.0,
        sell_vol_5m=0.0,
        num_organic_buyers_5m=0,
        num_traders_5m=8,
        num_net_buyers_5m=8,
        price_change_5m=56.0,
        price_change_1h=56.0,
    )

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            gta_mint: gta_confirm,
            "DcycUngraduatedMint": dcyc_confirm,
        }

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 52.0)
    assert fired == 2
    assert set(dispatched) == {gta_mint, "DcycUngraduatedMint"}

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v5_2_mev_stampede_exemptions_and_mid_mcap_momentum_guards(
    tmp_path: Path,
) -> None:
    from src.catalyst_detector import extract_keywords

    # 'again' filler word stripped so 'Ah shit, here we go again.' does not match 'again' copycat bursts
    assert "again" not in extract_keywords("SHIT", "Ah shit, here we go again.")

    db_file = tmp_path / "v5_2.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_max_mcap_organic_usd=20000.0,
        sniper_max_mcap_catalyst_usd=20000.0,
        sniper_armed_max_mcap_usd=30000.0,
        sniper_min_holders_organic=0,
        sniper_min_holders_catalyst=0,
    )
    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr("test-be"), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _b: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_800_700_000.0

    swaps_map: dict[str, list[SwapEvent]] = {}

    async def fake_swaps(mint: str, limit: int = 50, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        return swaps_map.get(mint, [SwapEvent("w0", t0 - 1.0, 200.0, "buy", "InitW", 0.000007)]), True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]

    # 1) Rejections for v5.1 leaks:
    #  a) CJ flat +0.6% 5m despite prior baseline expansion (weak_5m_impulse)
    cj_idle = TokenSnapshot(
        mint="CjFlatMint",
        symbol="CJ",
        name="CJ",
        mcap=2452.0,
        liquidity=2600.0,
        usd_price=0.00000245,
        created_at_ts=t0 - 90 * 86400.0,
        launchpad="pump.fun",
        vol_5m=0.0,
        vol_1h=0.0,
        vol_24h=0.0,
    )
    await watcher.enroll_candidate(
        cj_idle,
        age_minutes=129600.0,
        is_proactive_dormant=True,
        forced_keyword="johnson",
        forced_burst_count=4,
        og_rank=1,
        now_ts=t0,
    )
    cj_flat = TokenSnapshot(
        mint="CjFlatMint",
        symbol="CJ",
        name="CJ",
        mcap=4271.0,  # 1.74x baseline expansion, but +0.6% 5m!
        liquidity=3800.0,
        usd_price=0.00000427,
        created_at_ts=t0 - 90 * 86400.0,
        launchpad="pump.fun",
        holder_count=316,
        top_holders_pct=28.7,
        vol_5m=645.0,
        buy_vol_5m=645.0,
        sell_vol_5m=0.0,
        vol_1h=645.0,
        vol_24h=645.0,
        num_organic_buyers_5m=8,
        price_change_5m=0.6,
        price_change_1h=70.0,
    )
    await watcher.enroll_candidate(cj_flat, age_minutes=129600.0, now_ts=t0 + 20.0)

    #  b) Buffape $507 (< $750) stair-step -> insufficient_buy_vol
    buffape = TokenSnapshot(
        mint="BuffapeThinStair",
        symbol="BUFFAPE",
        name="Buffape",
        mcap=5153.0,
        liquidity=4100.0,
        usd_price=0.00000515,
        created_at_ts=t0 - 24 * 3600.0,
        launchpad="pump.fun",
        holder_count=330,
        top_holders_pct=26.9,
        vol_5m=507.0,
        buy_vol_5m=507.0,
        sell_vol_5m=0.0,
        vol_1h=507.0,
        vol_24h=507.0,
        num_organic_buyers_5m=7,
        price_change_5m=28.8,
        price_change_1h=48.1,
    )
    await watcher.enroll_candidate(buffape, age_minutes=1440.0, now_ts=t0 + 21.0)

    #  c) Bubblegum $586 (< $1,200) at $11,988 (> $10k) -> insufficient_buy_vol
    bubblegum = TokenSnapshot(
        mint="BubblegumThinMid",
        symbol="BUBBLE",
        name="Bubblegum",
        mcap=11988.0,
        liquidity=7800.0,
        usd_price=0.00001198,
        created_at_ts=t0 - 34 * 86400.0,
        launchpad="pump.fun",
        holder_count=219,
        top_holders_pct=24.2,
        vol_5m=586.0,
        buy_vol_5m=586.0,
        sell_vol_5m=0.0,
        vol_1h=586.0,
        vol_24h=586.0,
        num_organic_buyers_5m=13,
        price_change_5m=16.8,
        price_change_1h=24.0,
    )
    await watcher.enroll_candidate(
        bubblegum,
        age_minutes=48960.0,
        forced_keyword="princess",
        forced_burst_count=4,
        og_rank=1,
        now_ts=t0 + 22.0,
    )

    #  d) CHROME 5 (< 7) buyers at $17,648 (> $10k) -> insufficient_buyers
    swaps_map["Chrome5BuyersMid"] = [
        SwapEvent(f"cb{i}", t0 + 10.0 + i, 260.0, "buy", f"CB{i}", 0.0000176) for i in range(5)
    ]
    chrome = TokenSnapshot(
        mint="Chrome5BuyersMid",
        symbol="CHROME",
        name="Chrome",
        mcap=17648.0,
        liquidity=10500.0,
        usd_price=0.0000176,
        created_at_ts=t0 - 22 * 86400.0,
        launchpad="pump.fun",
        holder_count=1176,
        top_holders_pct=26.1,
        vol_5m=1306.0,
        buy_vol_5m=1306.0,
        sell_vol_5m=0.0,
        vol_1h=1306.0,
        vol_24h=1306.0,
        num_organic_buyers_5m=5,
        price_change_5m=56.9,
        price_change_1h=68.5,
    )
    await watcher.enroll_candidate(chrome, age_minutes=31680.0, now_ts=t0 + 23.0)

    #  e) GI +319.3% 1h exhausted top at $14,775 (> $10k, chg5m=52.9% < 0.45*319.3%) -> late_1h_extension
    gi_late = TokenSnapshot(
        mint="GiLate1hTop",
        symbol="GI",
        name="GI",
        mcap=14775.0,
        liquidity=9400.0,
        usd_price=0.0000147,
        created_at_ts=t0 - 25 * 86400.0,
        launchpad="pump.fun",
        holder_count=100,
        top_holders_pct=25.0,
        vol_5m=1438.0,
        buy_vol_5m=1438.0,
        sell_vol_5m=200.0,
        vol_1h=1638.0,
        vol_24h=1638.0,
        num_organic_buyers_5m=20,
        price_change_5m=52.9,
        price_change_1h=319.3,
    )
    await watcher.enroll_candidate(gi_late, age_minutes=36000.0, now_ts=t0 + 24.0)

    # 2) Winners that MUST arm and dispatch:
    #  a) SHIT/WOULD MEV-sandwiched stampede: 63.8% gross skew (net_buy=$1,311 >= $1,200, 26 net buyers >= 12)
    #     and 14/40 (35% >= 30%) MEV flippers on pre-fire tape while expanding $7,231 -> $9,049 (+25%)!
    shit_swaps = [
        SwapEvent(f"nb{i}", t0 + 15.0 + i * 0.2, 80.0, "buy", f"NetHolder{i}", 0.0000072)
        for i in range(26)
    ] + [
        SwapEvent(f"mb{i}", t0 + 16.0 + i * 0.2, 65.0, "buy", f"MevBot{i}", 0.0000072)
        for i in range(14)
    ] + [
        SwapEvent(f"ms{i}", t0 + 19.0 + i * 0.2, 65.0, "sell", f"MevBot{i}", 0.0000073)
        for i in range(14)
    ]
    swaps_map["ShitStampedeMint"] = shit_swaps
    shit_arm = TokenSnapshot(
        mint="ShitStampedeMint",
        symbol="SHIT",
        name="Ah shit here we go again",
        mcap=7231.0,
        liquidity=5500.0,
        usd_price=0.00000723,
        created_at_ts=t0 - 30 * 86400.0,
        launchpad="pump.fun",
        holder_count=19,
        top_holders_pct=19.8,
        vol_5m=4745.0,
        buy_vol_5m=3028.0,
        sell_vol_5m=1717.0,  # 63.8% skew (>= 62% stampede floor), +$1,311 net inflow!
        vol_1h=4745.0,
        vol_24h=4745.0,
        num_organic_buyers_5m=0,
        num_traders_5m=40,
        num_buys_5m=40,
        num_sells_5m=14,
        price_change_5m=41.2,
        price_change_1h=41.2,
    )
    await watcher.enroll_candidate(shit_arm, age_minutes=43200.0, now_ts=t0 + 25.0)
    assert watcher._ring["ShitStampedeMint"].armed_at_ts == t0 + 25.0

    #  b) PREDICTOOR fresh >$10k Stage-1 breakout ($13,832, $1,578 buy, 7 buyers, +59.2% 5m / +68.5% 1h)
    swaps_map["PredictoorMidWinner"] = [
        SwapEvent(f"pb{i}", t0 + 20.0 + i, 225.0, "buy", f"PredBuyer{i}", 0.0000138)
        for i in range(7)
    ]
    pred_arm = TokenSnapshot(
        mint="PredictoorMidWinner",
        symbol="PREDICTOOR",
        name="Predictoor",
        mcap=13832.0,
        liquidity=8900.0,
        usd_price=0.00001383,
        created_at_ts=t0 - 4 * 86400.0,
        launchpad="pump.fun",
        holder_count=112,
        top_holders_pct=26.4,
        vol_5m=1848.0,
        buy_vol_5m=1578.0,
        sell_vol_5m=270.0,
        vol_1h=1848.0,
        vol_24h=1848.0,
        num_organic_buyers_5m=7,
        price_change_5m=59.2,
        price_change_1h=68.5,
    )
    await watcher.enroll_candidate(pred_arm, age_minutes=5760.0, now_ts=t0 + 26.0)
    assert watcher._ring["PredictoorMidWinner"].armed_at_ts == t0 + 26.0

    shit_confirm = TokenSnapshot(
        mint="ShitStampedeMint",
        symbol="SHIT",
        name="Ah shit here we go again",
        mcap=9049.0,  # 1.25x >= 1.05x armed expansion!
        liquidity=6800.0,
        usd_price=0.00000905,
        created_at_ts=t0 - 30 * 86400.0,
        launchpad="pump.fun",
        holder_count=38,
        top_holders_pct=21.0,
        vol_5m=5600.0,
        buy_vol_5m=3600.0,
        sell_vol_5m=2000.0,
        num_organic_buyers_5m=0,
        num_traders_5m=45,
        num_buys_5m=45,
        num_sells_5m=14,
        price_change_5m=48.0,
        price_change_1h=54.0,
    )
    pred_confirm = TokenSnapshot(
        mint="PredictoorMidWinner",
        symbol="PREDICTOOR",
        name="Predictoor",
        mcap=15200.0,
        liquidity=10200.0,
        usd_price=0.0000152,
        created_at_ts=t0 - 4 * 86400.0,
        launchpad="pump.fun",
        holder_count=118,
        top_holders_pct=25.8,
        vol_5m=1970.0,
        buy_vol_5m=1680.0,
        sell_vol_5m=290.0,
        num_organic_buyers_5m=7,
        price_change_5m=52.0,
        price_change_1h=64.0,
    )

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "ShitStampedeMint": shit_confirm,
            "PredictoorMidWinner": pred_confirm,
        }

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 72.0)
    assert fired == 2
    assert set(dispatched) == {"ShitStampedeMint", "PredictoorMidWinner"}

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        res_map = {r[0]: (r[1], r[2]) for r in await cur.fetchall()}

    assert res_map["CjFlatMint"] == (0, "weak_5m_impulse")
    assert res_map["BuffapeThinStair"] == (0, "insufficient_buy_vol")
    assert res_map["BubblegumThinMid"] == (0, "insufficient_buy_vol")
    assert res_map["Chrome5BuyersMid"] == (0, "insufficient_buyers")
    assert res_map["GiLate1hTop"] == (0, "late_1h_extension")
    assert res_map["ShitStampedeMint"] == (1, "")
    assert res_map["PredictoorMidWinner"] == (1, "")

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v5_3_catalyst_floor_equalization_and_below_72_catalyst_suppression(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "v5_3.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_min_holders_catalyst=0,
    )
    assert cfg.sniper_min_buy_vol_catalyst_usd == 900.0
    assert cfg.sniper_min_net_inflow_catalyst_usd == 550.0
    assert cfg.sniper_min_buyers_catalyst == 5
    assert cfg.sniper_min_alert_score == 64.0
    assert cfg.sniper_min_catalyst_alert_score == 72.0

    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[tuple[str, float]] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append((wc.mint, bd.total_score))
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_800_800_000.0

    # 1) Catalyst with $720 buy (< $900 equalized floor) -> MUST suppress (insufficient_buy_vol)
    cat_low_buy = TokenSnapshot(
        mint="CatLowBuy720",
        symbol="LOWCAT",
        name="Low Buy Cat",
        mcap=5400.0,
        liquidity=4200.0,
        usd_price=0.0000054,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        holder_count=180,
        top_holders_pct=24.0,
        vol_5m=800.0,
        buy_vol_5m=720.0,
        sell_vol_5m=80.0,
        num_organic_buyers_5m=6,
        price_change_5m=45.0,
        price_change_1h=45.0,
    )
    await watcher.enroll_candidate(
        cat_low_buy,
        age_minutes=7200.0,
        source_tag="catalyst:lowcat",
        forced_keyword="lowcat",
        forced_burst_count=4,
        og_rank=1,
        now_ts=t0,
    )

    # 2) Catalyst with 4 buyers (< 5 equalized floor) despite $1,050 buy -> MUST suppress (insufficient_buyers)
    cat_4_buyers = TokenSnapshot(
        mint="CatFourBuyers",
        symbol="FOURCAT",
        name="Four Buyers Cat",
        mcap=5600.0,
        liquidity=4300.0,
        usd_price=0.0000056,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        holder_count=180,
        top_holders_pct=24.0,
        vol_5m=1200.0,
        buy_vol_5m=1050.0,
        sell_vol_5m=150.0,
        num_organic_buyers_5m=4,
        price_change_5m=45.0,
        price_change_1h=45.0,
    )
    await watcher.enroll_candidate(
        cat_4_buyers,
        age_minutes=7200.0,
        source_tag="catalyst:fourcat",
        forced_keyword="fourcat",
        forced_burst_count=4,
        og_rank=1,
        now_ts=t0 + 1.0,
    )

    # 3) <72 [CATALYST REVIVAL] setup ($930 buy, +$630 net, 5 buyers, +16% 5m, 18 holders -> score ~65 < 72)
    #    MUST suppress as score_below_sniper_min!
    cat_sub_72 = TokenSnapshot(
        mint="CatSub72Score",
        symbol="SUBCAT",
        name="Sub 72 Cat",
        mcap=9200.0,
        liquidity=6200.0,
        usd_price=0.0000092,
        created_at_ts=t0 - 3 * 3600.0,
        launchpad="pump.fun",
        holder_count=18,
        top_holders_pct=25.0,
        vol_5m=1230.0,
        buy_vol_5m=930.0,
        sell_vol_5m=300.0,
        num_organic_buyers_5m=5,
        price_change_5m=16.0,
        price_change_1h=16.0,
    )
    await watcher.enroll_candidate(
        cat_sub_72,
        age_minutes=180.0,
        source_tag="catalyst:subcat",
        forced_keyword="subcat",
        forced_burst_count=4,
        og_rank=1,
        now_ts=t0 + 2.0,
    )

    # 4) [STRONG ORGANIC REVIVAL] (DOGCOIN 22.4x archetype: score 64.0..69.9, non-catalyst)
    #    MUST STILL ARM & DISPATCH!
    dogcoin_org_arm = TokenSnapshot(
        mint="DogcoinStrongOrg",
        symbol="DOGCOIN",
        name="Dogcoin Strong Organic",
        mcap=8500.0,
        liquidity=5800.0,
        usd_price=0.0000085,
        created_at_ts=t0 - 30 * 3600.0,
        launchpad="pump.fun",
        holder_count=45,
        top_holders_pct=24.0,
        vol_5m=1180.0,
        buy_vol_5m=980.0,
        sell_vol_5m=200.0,
        num_organic_buyers_5m=8,
        price_change_5m=34.0,
        price_change_1h=45.0,
    )
    await watcher.enroll_candidate(dogcoin_org_arm, age_minutes=1800.0, now_ts=t0 + 5.0)
    assert watcher._ring["DogcoinStrongOrg"].armed_at_ts == t0 + 5.0

    # 5) >=72 [HIGH CONVICTION CATALYST] (72.0-80.9 sweet spot, og_rank=1)
    #    MUST ARM & DISPATCH!
    high_conv_cat_arm = TokenSnapshot(
        mint="HighConvCatWinner",
        symbol="HCCAT",
        name="High Conv Cat",
        mcap=7800.0,
        liquidity=4900.0,
        usd_price=0.0000078,
        created_at_ts=t0 - 6 * 86400.0,
        launchpad="pump.fun",
        holder_count=75,
        top_holders_pct=23.0,
        vol_5m=1380.0,
        buy_vol_5m=1160.0,
        sell_vol_5m=220.0,
        num_organic_buyers_5m=6,
        price_change_5m=34.0,
        price_change_1h=38.0,
    )
    await watcher.enroll_candidate(
        high_conv_cat_arm,
        age_minutes=8640.0,
        source_tag="catalyst:hccat",
        forced_keyword="hccat",
        forced_burst_count=5,
        og_rank=1,
        now_ts=t0 + 6.0,
    )
    assert watcher._ring["HighConvCatWinner"].armed_at_ts == t0 + 6.0

    from dataclasses import replace

    dogcoin_org_confirm = replace(
        dogcoin_org_arm, mcap=8900.0, usd_price=0.0000089, price_change_5m=35.0
    )
    high_conv_cat_confirm = replace(
        high_conv_cat_arm, mcap=8400.0, usd_price=0.0000084, buy_vol_5m=1220.0, vol_5m=1440.0
    )

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "DogcoinStrongOrg": dogcoin_org_confirm,
            "HighConvCatWinner": high_conv_cat_confirm,
        }

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 52.0)
    assert fired == 2

    disp_map = dict(dispatched)
    assert set(disp_map.keys()) == {"DogcoinStrongOrg", "HighConvCatWinner"}
    assert 64.0 <= disp_map["DogcoinStrongOrg"] < 70.0  # [STRONG ORGANIC REVIVAL] preserved!
    assert 72.0 <= disp_map["HighConvCatWinner"] <= 80.9  # [HIGH CONVICTION CATALYST] confirmed!

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, score_version, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        log_map = {r[0]: (r[1], r[2], r[3]) for r in await cur.fetchall()}

    assert log_map["CatLowBuy720"] == ("v7.2", 0, "insufficient_buy_vol")
    assert log_map["CatFourBuyers"] == ("v7.2", 0, "insufficient_buyers")
    assert log_map["CatSub72Score"] == ("v7.2", 0, "score_below_sniper_min")
    assert log_map["DogcoinStrongOrg"] == ("v7.2", 1, "")
    assert log_map["HighConvCatWinner"] == ("v7.2", 1, "")

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v5_4_sub900_stairstep_block_stampede_and_mid_conviction(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    db_file = tmp_path / "v5_4.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_max_mcap_organic_usd=20000.0,
        sniper_armed_max_mcap_usd=30000.0,
    )
    assert cfg.sniper_zero_sell_min_net_inflow_organic_usd == 900.0
    assert cfg.birdeye_screener_daily_cu == 37500
    assert cfg.birdeye_turbo_daily_cu == 7000
    assert cfg.birdeye_txs_daily_cu == 38000
    assert cfg.birdeye_turbo_interval_sec == 45.0

    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[tuple[str, float]] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append((wc.mint, bd.total_score))
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_800_900_000.0

    # 1) Overnight sub-$900 stair-step creeps (CI $831/$765, pumpcat $809/$809, Visitz $760/$760)
    #    MUST all be blocked as `insufficient_buy_vol`:
    for idx, (mint, sym, mcap, buy, sell, buyers) in enumerate(
        [
            ("CiThinStair", "CI", 6319.0, 831.0, 66.0, 9),
            ("PumpcatThinStair", "pumpcat", 7868.0, 809.0, 0.0, 8),
            ("VisitzThinStair", "Visitz", 7220.0, 760.0, 0.0, 19),
        ]
    ):
        snap = TokenSnapshot(
            mint=mint,
            symbol=sym,
            name=sym,
            mcap=mcap,
            liquidity=4500.0,
            usd_price=mcap / 1e9,
            created_at_ts=t0 - 12 * 3600.0,
            launchpad="pump.fun",
            holder_count=52,
            top_holders_pct=25.0,
            vol_5m=buy + sell,
            buy_vol_5m=buy,
            sell_vol_5m=sell,
            num_organic_buyers_5m=buyers,
            price_change_5m=46.0,
            price_change_1h=46.0,
        )
        await watcher.enroll_candidate(snap, age_minutes=720.0, now_ts=t0 + idx)

    # 2) SI (7.20x winner: $15,994 MCap, $2,231 buy, +$919 net, 63.0% MEV-sandwiched skew, 22 buyers, 730 holders)
    #    MUST arm & dispatch inside the 64.0-80.9 Organic sweet spot!
    si_arm = TokenSnapshot(
        mint="SiStampedeWinner",
        symbol="SI",
        name="SI",
        mcap=15994.0,
        liquidity=10500.0,
        usd_price=0.000015994,
        created_at_ts=t0 - 25 * 86400.0,
        launchpad="pump.fun",
        holder_count=730,
        top_holders_pct=24.7,
        vol_5m=3543.0,
        buy_vol_5m=2231.0,
        sell_vol_5m=1312.0,
        num_organic_buyers_5m=22,
        price_change_5m=26.1,
        price_change_1h=91.7,
    )
    await watcher.enroll_candidate(si_arm, age_minutes=36000.0, now_ts=t0 + 10.0)
    watcher._ring["SiStampedeWinner"].silence_minutes = 15000.0
    assert watcher._ring["SiStampedeWinner"].armed_at_ts == t0 + 10.0

    # 3) Optimistic (5.91x winner: $11,704 MCap, $1,381 buy, +$1,254 net, 91.6% skew, 5 buyers, 1,853 holders)
    #    MUST arm & dispatch inside the 64.0-80.9 Organic sweet spot!
    opt_arm = TokenSnapshot(
        mint="OptimisticConvictionWinner",
        symbol="Optimistic",
        name="Optimistic",
        mcap=11704.0,
        liquidity=8900.0,
        usd_price=0.000011704,
        created_at_ts=t0 - 20 * 86400.0,
        launchpad="pump.fun",
        holder_count=1853,
        top_holders_pct=24.5,
        vol_5m=1508.0,
        buy_vol_5m=1381.0,
        sell_vol_5m=127.0,
        num_organic_buyers_5m=5,
        price_change_5m=18.3,
        price_change_1h=18.3,
    )
    await watcher.enroll_candidate(opt_arm, age_minutes=28800.0, now_ts=t0 + 11.0)
    assert watcher._ring["OptimisticConvictionWinner"].armed_at_ts == t0 + 11.0

    si_confirm = replace(si_arm, mcap=17200.0, usd_price=0.0000172, price_change_5m=34.0)
    opt_confirm = replace(opt_arm, mcap=12600.0, usd_price=0.0000126, price_change_5m=24.0)

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "SiStampedeWinner": si_confirm,
            "OptimisticConvictionWinner": opt_confirm,
        }

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 58.0)
    assert fired == 2

    disp_map = dict(dispatched)
    assert set(disp_map.keys()) == {"SiStampedeWinner", "OptimisticConvictionWinner"}
    assert 64.0 <= disp_map["SiStampedeWinner"] <= 80.9
    assert 64.0 <= disp_map["OptimisticConvictionWinner"] <= 80.9

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, score_version, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        log_map = {r[0]: (r[1], r[2], r[3]) for r in await cur.fetchall()}

    assert log_map["CiThinStair"] == ("v7.2", 0, "insufficient_buy_vol")
    assert log_map["PumpcatThinStair"] == ("v7.2", 0, "insufficient_buy_vol")
    assert log_map["VisitzThinStair"] == ("v7.2", 0, "insufficient_buy_vol")
    assert log_map["SiStampedeWinner"] == ("v7.2", 1, "")
    assert log_map["OptimisticConvictionWinner"] == ("v7.2", 1, "")

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v5_5_cyberleek_organic_protection_skew_tightening_and_30k_armed_cap(
    tmp_path: Path,
) -> None:
    from dataclasses import replace
    from src.models import NewLaunchEvent

    db_file = tmp_path / "v5_5.sqlite"
    cfg = ScannerConfig(
        db_path=db_file,
        revival_mode=True,
        sniper_max_mcap_organic_usd=20000.0,
        sniper_armed_max_mcap_usd=30000.0,
    )
    assert cfg.sniper_stampede_min_buy_skew == 0.68
    assert cfg.sniper_stampede_ultra_min_buyers == 18
    assert cfg.sniper_stampede_ultra_min_buy_skew == 0.62
    assert cfg.sniper_armed_max_mcap_usd == 30000.0

    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[tuple[str, float, bool]] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append((wc.mint, bd.total_score, wc.catalyst_echo))
        return True

    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)
    t0 = 1_801_000_000.0

    # Simulate copycat slops launching `CYBERLEEK` in 90s AFTER organic runner started moving:
    for idx in range(5):
        await cat.ingest_launch(
            NewLaunchEvent(
                mint=f"CyberleekCopycat{idx}",
                symbol="CYBERLEEK",
                name=f"Cyberleek Copy {idx}",
                created_at_ts=t0 + idx,
            )
        )
    matched_kw, _, _ = cat.match_candidate("CYBERLEEK", "Cyberleek", t0 + 5.0)
    assert matched_kw is True

    # 1) CYBERLEEK (142m < 14d unranked Same-Day Organic winner: $18,618 -> $54,108 = 2.91x, score ~69-75)
    #    MUST NOT be poisoned into `catalyst_echo=True` (`unranked_catalyst_not_ancient`)!
    cyber_arm = TokenSnapshot(
        mint="CyberleekOrgWinner",
        symbol="CYBERLEEK",
        name="Cyberleek",
        mcap=16400.0,
        liquidity=10800.0,
        usd_price=0.0000164,
        created_at_ts=t0 - 142 * 60.0,
        launchpad="pump.fun",
        holder_count=95,
        top_holders_pct=24.0,
        vol_5m=1650.0,
        buy_vol_5m=1420.0,
        sell_vol_5m=230.0,
        num_organic_buyers_5m=8,
        price_change_5m=28.0,
        price_change_1h=48.0,
    )
    await watcher.enroll_candidate(cyber_arm, age_minutes=142.0, now_ts=t0 + 6.0)
    assert watcher._ring["CyberleekOrgWinner"].catalyst_echo is False
    assert watcher._ring["CyberleekOrgWinner"].armed_at_ts == t0 + 6.0

    # 2) Brian (#886 fade: Catalyst OG #1, 14 buyers, $3,522 buy / $2,000 sell = 63.8% skew < 68%)
    #    MUST suppress as `heavy_sell_distribution`!
    brian_fade = TokenSnapshot(
        mint="BrianCatalystFade",
        symbol="Brian",
        name="Anthropic Cat",
        mcap=12400.0,
        liquidity=8200.0,
        usd_price=0.0000124,
        created_at_ts=t0 - 90 * 86400.0,
        launchpad="pump.fun",
        holder_count=310,
        top_holders_pct=23.5,
        vol_5m=5522.0,
        buy_vol_5m=3522.0,
        sell_vol_5m=2000.0,  # 63.8% skew (< 68% Catalyst/medium stampede floor!)
        num_organic_buyers_5m=14,
        price_change_5m=44.0,
        price_change_1h=48.0,
    )
    await watcher.enroll_candidate(
        brian_fade,
        age_minutes=129600.0,
        source_tag="catalyst:brian",
        forced_keyword="brian",
        forced_burst_count=5,
        og_rank=1,
        now_ts=t0 + 7.0,
    )
    assert watcher._ring["BrianCatalystFade"].armed_at_ts == 0.0

    # 3) TOMPEARL (#817 fade: Organic arms cleanly, then decays to 70.7% skew w/ 11 buyers < 15 during hold)
    #    MUST disarm & suppress as `heavy_sell_distribution` (< 72% armed skew floor)!
    tompearl_arm = TokenSnapshot(
        mint="TompearlDecayFade",
        symbol="TOMPEARL",
        name="Tompearl",
        mcap=7800.0,
        liquidity=5900.0,
        usd_price=0.0000078,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        holder_count=165,
        top_holders_pct=25.0,
        vol_5m=1320.0,
        buy_vol_5m=1100.0,
        sell_vol_5m=220.0,
        num_organic_buyers_5m=9,
        price_change_5m=38.0,
        price_change_1h=38.0,
    )
    await watcher.enroll_candidate(tompearl_arm, age_minutes=7200.0, now_ts=t0 + 8.0)
    assert watcher._ring["TompearlDecayFade"].armed_at_ts == t0 + 8.0

    # 4) Oranges (7.08x winner: Organic arms cleanly, holds at 73.2% skew w/ 17 buyers >= 15, above 70% floor!)
    oranges_arm = TokenSnapshot(
        mint="OrangesWinner",
        symbol="Oranges",
        name="Oranges",
        mcap=9200.0,
        liquidity=6800.0,
        usd_price=0.0000092,
        created_at_ts=t0 - 12 * 86400.0,
        launchpad="pump.fun",
        holder_count=290,
        top_holders_pct=22.0,
        vol_5m=1600.0,
        buy_vol_5m=1320.0,
        sell_vol_5m=280.0,
        num_organic_buyers_5m=14,
        price_change_5m=42.0,
        price_change_1h=45.0,
    )
    await watcher.enroll_candidate(oranges_arm, age_minutes=17280.0, now_ts=t0 + 9.0)
    assert watcher._ring["OrangesWinner"].armed_at_ts == t0 + 9.0

    # 5) KIMBTC (3.50x winner: arms at $17,128 <= $20k, expands to $26,700 <= $30k inside 64-80.9 sweet spot!)
    kim_arm = TokenSnapshot(
        mint="KimbtcBreakoutWinner",
        symbol="KIMBTC",
        name="Kim Bitcoin",
        mcap=17128.0,
        liquidity=11400.0,
        usd_price=0.000017128,
        created_at_ts=t0 - 9 * 86400.0,
        launchpad="pump.fun",
        holder_count=115,
        top_holders_pct=24.2,
        vol_5m=1930.0,
        buy_vol_5m=1650.0,
        sell_vol_5m=280.0,
        num_organic_buyers_5m=8,
        price_change_5m=36.0,
        price_change_1h=54.0,
    )
    await watcher.enroll_candidate(kim_arm, age_minutes=12960.0, now_ts=t0 + 10.0)
    assert watcher._ring["KimbtcBreakoutWinner"].armed_at_ts == t0 + 10.0

    cyber_confirm = replace(
        cyber_arm, mcap=18618.0, usd_price=0.000018618, price_change_5m=34.0
    )
    tompearl_decay = replace(
        tompearl_arm,
        mcap=8100.0,
        usd_price=0.0000081,
        vol_5m=1640.0,
        buy_vol_5m=1160.0,
        sell_vol_5m=480.0,  # 70.7% skew (< 72% for 11 buyers!)
        num_organic_buyers_5m=11,
        price_change_5m=40.0,
    )
    oranges_confirm = replace(
        oranges_arm,
        mcap=10142.0,
        usd_price=0.000010142,
        vol_5m=2240.0,
        buy_vol_5m=1640.0,
        sell_vol_5m=600.0,  # 73.2% skew (>= 70% for 17 buyers!)
        num_organic_buyers_5m=17,
        price_change_5m=51.0,
    )
    kim_confirm = replace(
        kim_arm,
        mcap=26700.0,  # Above old $26k cap, within new $30k armed cap!
        usd_price=0.0000267,
        vol_5m=2300.0,
        buy_vol_5m=1950.0,
        sell_vol_5m=350.0,
        num_organic_buyers_5m=9,
        price_change_5m=46.0,
    )

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "CyberleekOrgWinner": cyber_confirm,
            "TompearlDecayFade": tompearl_decay,
            "OrangesWinner": oranges_confirm,
            "KimbtcBreakoutWinner": kim_confirm,
        }

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 57.0)
    assert fired == 3

    disp_map = {m: (sc, is_cat) for m, sc, is_cat in dispatched}
    assert set(disp_map.keys()) == {
        "CyberleekOrgWinner",
        "OrangesWinner",
        "KimbtcBreakoutWinner",
    }
    assert disp_map["CyberleekOrgWinner"][1] is False  # Remained Organic for Paper Bot!

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, score_version, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        log_map = {r[0]: (r[1], r[2], r[3]) for r in await cur.fetchall()}

    assert log_map["BrianCatalystFade"] == ("v7.2", 0, "heavy_sell_distribution")
    assert log_map["TompearlDecayFade"] == ("v7.2", 0, "heavy_sell_distribution")
    assert log_map["CyberleekOrgWinner"] == ("v7.2", 1, "")
    assert log_map["OrangesWinner"] == ("v7.2", 1, "")
    assert log_map["KimbtcBreakoutWinner"] == ("v7.2", 1, "")

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_meteora_launchpad_and_pool_exclusion(tmp_path: Path) -> None:
    from dataclasses import replace
    import json
    import httpx
    from src.prefilter import evaluate_prefilter

    db_file = tmp_path / "no_meteora.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True)
    assert cfg.avoid_meteora is True

    store = StateStore(db_file)
    await store.open()

    t0 = 1_801_200_000.0

    # 1) Prefilter rejects direct met-dbc (REDACTED / patchbay) AND met-dbc wrappers (bags.fun / Believe)
    redacted_snap = TokenSnapshot(
        mint="RedactedMetDbcMint",
        symbol="REDACTED",
        name="Redacted",
        mcap=8468.0,
        liquidity=1364.0,
        usd_price=0.000008468,
        created_at_ts=t0 - 2 * 86400.0,
        launchpad="met-dbc",
        meta_launchpad="met-dbc",
        vol_5m=1400.0,
        buy_vol_5m=1200.0,
        sell_vol_5m=200.0,
        price_change_5m=40.0,
    )
    bags_wrapper_snap = replace(
        redacted_snap,
        mint="BagsMetWrapperMint",
        symbol="BAGS",
        launchpad="bags.fun",
        meta_launchpad="met-dbc",
    )
    assert evaluate_prefilter(redacted_snap, cfg, store, now_ts=t0).reason == "meteora_launchpad"
    assert evaluate_prefilter(bags_wrapper_snap, cfg, store, now_ts=t0).reason == "meteora_launchpad"

    # 2) Pre-fire DexScreener primary pool check blocks RINGSPAD (`launchpad="raydium-launchlab"`,
    #    only active pool is `dexId="meteora"` DYN2 $77 liq), while preserving PumpSwap winners
    #    that merely have a tiny $25 Meteora arb side-pool!
    def dex_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/RingspadMetPoolMint"):
            return httpx.Response(
                200,
                content=json.dumps(
                    [
                        {
                            "baseToken": {"address": "RingspadMetPoolMint"},
                            "dexId": "meteora",
                            "labels": ["DYN2"],
                            "liquidity": {"usd": 77.05},
                            "volume": {"m5": 950.0},
                        }
                    ]
                ).encode("utf-8"),
            )
        if path.endswith("/PumpSwapWithMetSidePool"):
            return httpx.Response(
                200,
                content=json.dumps(
                    [
                        {
                            "baseToken": {"address": "PumpSwapWithMetSidePool"},
                            "dexId": "pumpswap",
                            "liquidity": {"usd": 14500.0},
                            "volume": {"m5": 2400.0},
                        },
                        {
                            "baseToken": {"address": "PumpSwapWithMetSidePool"},
                            "dexId": "meteora",
                            "liquidity": {"usd": 25.0},
                            "volume": {"m5": 10.0},
                        },
                    ]
                ).encode("utf-8"),
            )
        return httpx.Response(200, content=b"[]")

    dex_client = httpx.AsyncClient(transport=httpx.MockTransport(dex_handler))
    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    watcher = RevivalWatcher(
        cfg, store, jup, be, rpc, cat, on_alert=on_alert, dex_http_client=dex_client
    )

    assert await watcher.enroll_candidate(redacted_snap, age_minutes=2880.0, now_ts=t0) is False

    ringspad_snap = TokenSnapshot(
        mint="RingspadMetPoolMint",
        symbol="RINGSPAD",
        name="Ringspad",
        mcap=8695.0,
        liquidity=2374.0,
        usd_price=0.000008695,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="raydium-launchlab",
        meta_launchpad="raydium-launchlab",
        holder_count=95,
        top_holders_pct=24.0,
        vol_5m=1400.0,
        buy_vol_5m=1180.0,
        sell_vol_5m=220.0,
        num_organic_buyers_5m=7,
        price_change_5m=36.0,
        price_change_1h=40.0,
    )
    await watcher.enroll_candidate(ringspad_snap, age_minutes=7200.0, now_ts=t0 + 1.0)
    assert "RingspadMetPoolMint" not in watcher._ring

    clean_ps_arm = replace(
        ringspad_snap,
        mint="PumpSwapWithMetSidePool",
        symbol="CLEANPS",
        launchpad="pump.fun",
        meta_launchpad=None,
    )
    await watcher.enroll_candidate(clean_ps_arm, age_minutes=7200.0, now_ts=t0 + 2.0)
    assert watcher._ring["PumpSwapWithMetSidePool"].armed_at_ts == t0 + 2.0

    clean_ps_confirm = replace(clean_ps_arm, mcap=9600.0, usd_price=0.0000096)

    async def fake_by_mints(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"PumpSwapWithMetSidePool": clean_ps_confirm}

    jup.get_by_mints = fake_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 50.0)
    assert fired == 1
    assert dispatched == ["PumpSwapWithMetSidePool"]

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        log_map = {r[0]: (r[1], r[2]) for r in await cur.fetchall()}
    assert log_map["RingspadMetPoolMint"] == (0, "meteora_pool")
    assert log_map["PumpSwapWithMetSidePool"] == (1, "")

    await dex_client.aclose()
    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_v5_6_max_score_cap_and_txs_cu_trim(tmp_path: Path) -> None:
    from dataclasses import replace

    db_file = tmp_path / "v5_6.sqlite"
    cfg = ScannerConfig(db_path=db_file, revival_mode=True, sniper_2d_scoring_enabled=False)
    assert cfg.sniper_max_alert_score == 80.9
    assert cfg.sniper_max_catalyst_alert_score == 80.9
    assert cfg.sniper_tape_buyer_poll_cooldown_sec == 20.0
    assert cfg.sniper_tape_buyer_min_buy_vol_usd == 600.0

    store = StateStore(db_file)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-be-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []
    tape_calls: list[str] = []

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    t0 = 1_801_500_000.0

    async def fake_swaps(mint: str, limit: int = 30, offset: int = 0) -> tuple[list[SwapEvent], bool]:
        tape_calls.append(mint)
        return [
            SwapEvent(f"b{i}", t0 + 1.0 + i, 140.0, "buy", f"W{i}", 0.0000085)
            for i in range(8)
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]
    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    # 1) Conway-Sol (#940 profile: pre-arm score >= 81.0 blowoff) -> rejected BEFORE arming!
    conway_pre_blowoff = TokenSnapshot(
        mint="ConwayBlowoffPreArm",
        symbol="CONWAY",
        name="Conway Sol",
        mcap=7200.0,
        liquidity=6200.0,
        usd_price=0.0000072,
        created_at_ts=t0 - 12 * 3600.0,
        launchpad="pump.fun",
        holder_count=280,
        top_holders_pct=28.0,
        vol_5m=1850.0,
        buy_vol_5m=1700.0,
        sell_vol_5m=150.0,
        vol_1h=1850.0,
        vol_24h=1850.0,
        num_organic_buyers_5m=11,
        price_change_5m=72.0,
        price_change_1h=85.0,
    )
    await watcher.enroll_candidate(
        conway_pre_blowoff, age_minutes=720.0, is_proactive_dormant=True, now_ts=t0
    )
    watcher._ring["ConwayBlowoffPreArm"].silence_verified = True
    watcher._ring["ConwayBlowoffPreArm"].silence_minutes = 360.0
    await watcher.enroll_candidate(conway_pre_blowoff, age_minutes=720.0, now_ts=t0 + 1.0)
    assert watcher._ring["ConwayBlowoffPreArm"].armed_at_ts == 0.0  # Never armed!

    # 2) SolFauc / BBTB (#1045 / #981 profile: arms cleanly at <= 80.9, then blows past 80.9 by 45s check)
    #    MUST disarm, log `score_above_sniper_max` (dispatched=0), skip `verify_pre_fire_tape`, and NOT send!
    solfauc_arm = TokenSnapshot(
        mint="SolFaucPostHoldBlowoff",
        symbol="SOLFAUC",
        name="Sol Fauc",
        mcap=7800.0,
        liquidity=5500.0,
        usd_price=0.0000078,
        created_at_ts=t0 - 6 * 3600.0,
        launchpad="pump.fun",
        holder_count=90,
        top_holders_pct=26.0,
        vol_5m=1200.0,
        buy_vol_5m=1020.0,
        sell_vol_5m=180.0,
        vol_1h=1200.0,
        vol_24h=1200.0,
        num_organic_buyers_5m=6,
        price_change_5m=34.0,
        price_change_1h=42.0,
    )
    await watcher.enroll_candidate(solfauc_arm, age_minutes=360.0, now_ts=t0 + 2.0)
    assert watcher._ring["SolFaucPostHoldBlowoff"].armed_at_ts == t0 + 2.0

    solfauc_blowoff = replace(
        solfauc_arm,
        mcap=8400.0,
        usd_price=0.0000084,
        holder_count=390,
        vol_5m=1900.0,
        buy_vol_5m=1900.0,
        sell_vol_5m=0.0,
        num_organic_buyers_5m=11,
        price_change_5m=75.0,
    )

    # 3) Case B `txs` CU Trim: already `silence_verified=True` curve candidate (`num_organic_buyers_5m=0`,
    #    `num_traders_5m=8`) waking up on $480 (< $600) MUST NOT poll Birdeye swap tape; once >= $900,
    #    re-polls are throttled by the 20s cooldown!
    cu_scout = TokenSnapshot(
        mint="CurveCuTrimMint",
        symbol="CUTRIM",
        name="CU Trim",
        mcap=6200.0,
        liquidity=4500.0,
        usd_price=0.0000062,
        created_at_ts=t0 - 2 * 86400.0,
        launchpad="pump.fun",
        holder_count=90,
        vol_5m=50.0,
        buy_vol_5m=50.0,
        vol_1h=50.0,
        vol_6h=50.0,
        vol_24h=50.0,
    )
    await watcher.enroll_candidate(cu_scout, age_minutes=2880.0, now_ts=t0 + 4.0)
    assert watcher._ring["CurveCuTrimMint"].silence_verified is True

    tape_calls.clear()

    sub_600_poke = replace(
        cu_scout,
        mcap=6900.0,
        usd_price=0.0000069,
        vol_5m=550.0,
        buy_vol_5m=480.0,
        sell_vol_5m=70.0,
        num_organic_buyers_5m=0,
        num_traders_5m=8,
        num_buys_5m=8,
        price_change_5m=22.0,
        price_change_1h=22.0,
    )

    async def fake_mints_step1(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "SolFaucPostHoldBlowoff": solfauc_blowoff,
            "CurveCuTrimMint": sub_600_poke,
        }

    jup.get_by_mints = fake_mints_step1  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 50.0)
    assert fired == 0
    assert dispatched == []
    assert watcher._ring["SolFaucPostHoldBlowoff"].armed_at_ts == 0.0  # Disarmed!
    assert tape_calls == []  # 0 Birdeye swap-tape calls for BOTH post-hold >80.9 AND sub-$600 poke!

    # Now CurveCuTrimMint crosses $950 (>= $900) with 3 buyers returned initially, then re-polls at +14s vs +21s:
    async def fake_three_buyers(
        mint: str, limit: int = 30, offset: int = 0
    ) -> tuple[list[SwapEvent], bool]:
        tape_calls.append(mint)
        return [
            SwapEvent(f"b{i}", t0 + 50.0 + i, 320.0, "buy", f"W{i}", 0.0000072)
            for i in range(3)
        ], True

    be.get_recent_swaps = fake_three_buyers  # type: ignore[method-assign]
    sniper_vol_poke = replace(
        sub_600_poke,
        mcap=7200.0,
        usd_price=0.0000072,
        vol_5m=1080.0,
        buy_vol_5m=950.0,
        sell_vol_5m=130.0,
    )

    async def fake_mints_step2(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"CurveCuTrimMint": sniper_vol_poke}

    jup.get_by_mints = fake_mints_step2  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 60.0)
    assert tape_calls == ["CurveCuTrimMint"]  # First >= $600 poll allowed

    await watcher.poll_once(now_ts=t0 + 74.0)  # +14s (< 20s cooldown) -> skipped!
    assert tape_calls == ["CurveCuTrimMint"]

    await watcher.poll_once(now_ts=t0 + 81.0)  # +21s (>= 20s cooldown) -> polled!
    assert tape_calls == ["CurveCuTrimMint", "CurveCuTrimMint"]

    assert store._db is not None
    async with store._db.execute(
        "SELECT mint, score_version, dispatched, suppressed_reason FROM alert_call_log"
    ) as cur:
        log_map = {r[0]: (r[1], r[2], r[3]) for r in await cur.fetchall()}

    assert log_map["ConwayBlowoffPreArm"] == ("v7.2", 0, "score_above_sniper_max")
    assert log_map["SolFaucPostHoldBlowoff"] == ("v7.2", 0, "score_above_sniper_max")

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_huang_dormant_trough_reanchor_and_midnight_blowoff_cooldown(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    cfg = ScannerConfig(
        db_path=tmp_path / "huang_midnight.sqlite",
        sniper_mode=True,
        sniper_confirm_hold_seconds=45.0,
        avoid_meteora=False,
        revival_mode=True,
    )
    store = StateStore(cfg.db_path)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(store)
    be = BirdeyeClient(SecretStr("test-be-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[str] = []
    t0 = 1_802_000_000.0

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, _bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append(wc.mint)
        return True

    async def fake_swaps(
        mint: str, limit: int = 30, offset: int = 0
    ) -> tuple[list[SwapEvent], bool]:
        return [
            SwapEvent(f"b{i}", t0 + 1.0 + i, 140.0, "buy", f"W{i}", 0.0000088)
            for i in range(8)
        ], True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]
    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    # 1) Huang (#1100 -> #1211): enrolled at $20,503 (above sniper cap), retraces to ~$5,550 during
    #    quiet dormancy (even with $12 dust vol_5m), then wakes +59.4% to $8,846 (Score 79.2).
    huang_initial = TokenSnapshot(
        mint="HuangDormantRevival",
        symbol="Huang",
        name="Daddy Huang",
        mcap=20503.0,
        liquidity=4960.0,
        usd_price=0.0000205,
        created_at_ts=t0 - 8 * 86400.0,
        launchpad="pump.fun",
        holder_count=254,
        top_holders_pct=25.0,
        vol_5m=30.0,
        buy_vol_5m=30.0,
        vol_1h=30.0,
        vol_24h=30.0,
    )
    await watcher.enroll_candidate(huang_initial, age_minutes=11520.0, now_ts=t0)
    assert watcher._ring["HuangDormantRevival"].entry_mcap == 20503.0

    # Quiet consolidation poll at $5,550 with $12 dust volume (< $50): entry_mcap MUST ratchet down!
    huang_quiet_trough = replace(
        huang_initial,
        mcap=5550.0,
        usd_price=0.00000555,
        liquidity=2100.0,
        vol_5m=12.0,
        buy_vol_5m=6.0,
        sell_vol_5m=6.0,
        vol_1h=180.0,
    )

    # Active dump token ($15,000 -> $9,200 on heavy $2,800 sell volume): MUST NOT ratchet entry_mcap!
    active_dump_init = TokenSnapshot(
        mint="ActiveDeadCatDump",
        symbol="DEADCAT",
        name="Dead Cat",
        mcap=15000.0,
        liquidity=6000.0,
        usd_price=0.000015,
        created_at_ts=t0 - 5 * 86400.0,
        launchpad="pump.fun",
        holder_count=120,
        top_holders_pct=24.0,
        vol_5m=20.0,
        buy_vol_5m=20.0,
        vol_1h=20.0,
        vol_24h=20.0,
    )
    await watcher.enroll_candidate(active_dump_init, age_minutes=7200.0, now_ts=t0 + 1.0)

    active_dump_bounce = replace(
        active_dump_init,
        mcap=9200.0,  # < 15000 * 0.92 (13,800) -> underwater_dead_cat!
        usd_price=0.0000092,
        vol_5m=1400.0,
        buy_vol_5m=1150.0,
        sell_vol_5m=250.0,
        vol_1h=4200.0,  # prior 55m had $2,800 dump volume!
        num_organic_buyers_5m=8,
        price_change_5m=28.0,
        price_change_1h=10.0,
    )

    async def fake_mints_quiet(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "HuangDormantRevival": huang_quiet_trough,
            "ActiveDeadCatDump": active_dump_bounce,
        }

    jup.get_by_mints = fake_mints_quiet  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 60.0)
    assert watcher._ring["HuangDormantRevival"].entry_mcap == 5550.0
    assert watcher._ring["ActiveDeadCatDump"].entry_mcap == 15000.0
    assert watcher._ring["ActiveDeadCatDump"].armed_at_ts == 0.0  # Blocked as underwater_dead_cat!

    # Now Huang wakes up +59.4% to $8,846 (Score ~79.2) -> arms & fires cleanly after 45s hold!
    huang_wakeup = replace(
        huang_initial,
        mcap=8846.0,
        usd_price=0.000008846,
        liquidity=3400.0,
        holder_count=139,
        top_holders_pct=24.3,
        vol_5m=1625.0,
        buy_vol_5m=1231.0,
        sell_vol_5m=394.0,
        vol_1h=1625.0,
        num_organic_buyers_5m=13,
        price_change_5m=59.4,
        price_change_1h=57.8,
    )

    async def fake_mints_wakeup(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"HuangDormantRevival": huang_wakeup}

    jup.get_by_mints = fake_mints_wakeup  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 120.0)
    assert watcher._ring["HuangDormantRevival"].armed_at_ts == t0 + 120.0

    await watcher.poll_once(now_ts=t0 + 168.0)
    assert dispatched == ["HuangDormantRevival"]

    # 2) MIDNIGHT (#1160 -> #1162): hits score 86.6 (> 80.9) at t0+200s -> rejected with 30m cooldown!
    #    94s later (t0+294s), cooling to score ~78 on the backside of the SAME blowoff MUST stay blocked!
    midnight_blowoff = TokenSnapshot(
        mint="MidnightBacksideMint",
        symbol="MIDNIGHT",
        name="Midnight City",
        mcap=6597.0,
        liquidity=4500.0,
        usd_price=0.000006597,
        created_at_ts=t0 - 8 * 3600.0,
        launchpad="pump.fun",
        holder_count=116,
        top_holders_pct=26.3,
        vol_5m=1357.0,
        buy_vol_5m=1126.0,
        sell_vol_5m=231.0,
        vol_1h=1357.0,
        vol_24h=1357.0,
        num_organic_buyers_5m=10,
        price_change_5m=104.6,
        price_change_1h=98.9,
    )
    await watcher.enroll_candidate(
        midnight_blowoff, age_minutes=480.0, is_proactive_dormant=True, now_ts=t0 + 190.0
    )
    watcher._ring["MidnightBacksideMint"].silence_verified = True
    watcher._ring["MidnightBacksideMint"].silence_minutes = 55.0
    await watcher.enroll_candidate(midnight_blowoff, age_minutes=480.0, now_ts=t0 + 200.0)
    assert watcher._ring["MidnightBacksideMint"].armed_at_ts == 0.0
    assert store.is_rejected("MidnightBacksideMint", t0 + 200.0) is True

    midnight_backside_94s = replace(
        midnight_blowoff,
        mcap=6374.0,
        usd_price=0.000006374,
        vol_5m=1399.0,
        buy_vol_5m=1127.0,
        sell_vol_5m=272.0,
        price_change_5m=46.4,
        price_change_1h=92.2,
    )

    async def fake_mints_midnight(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"MidnightBacksideMint": midnight_backside_94s}

    jup.get_by_mints = fake_mints_midnight  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 294.0)  # +94s (< 30m cooldown) -> blocked!
    assert watcher._ring["MidnightBacksideMint"].armed_at_ts == 0.0

    # After 30m+1s (t0 + 2001s), if a genuine second revival occurs, the cooldown has expired cleanly:
    await watcher.poll_once(now_ts=t0 + 2005.0)
    assert watcher._ring["MidnightBacksideMint"].armed_at_ts == t0 + 2005.0

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_coiled_candidate_flag_never_locks_out_sub25k_revival_lane(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    cfg = ScannerConfig(
        db_path=tmp_path / "coiled_revival_fallthrough.sqlite",
        revival_mode=True,
        coiled_mode=True,
        stealth_mode=True,
        sniper_mode=True,
        sniper_confirm_hold_seconds=45.0,
        avoid_meteora=False,
    )
    store = StateStore(cfg.db_path)
    await store.open()

    gate = AsyncRateGate(4, 20.0)
    jup = JupiterClient(SecretStr(""), gate)
    gov = BirdeyeCuGovernor(
        store,
        daily_total_cap=cfg.birdeye_daily_cu_budget,
        screener_cap=cfg.birdeye_screener_daily_cu,
        turbo_cap=cfg.birdeye_turbo_daily_cu,
        txs_cap=cfg.birdeye_txs_daily_cu,
    )
    be = BirdeyeClient(SecretStr("test-be-key"), gate, gov)
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)

    dispatched: list[tuple[str, str]] = []
    t0 = 1_803_000_000.0

    async def on_alert(
        wc: WatchedCandidate, _s: TokenSnapshot, bd: RevivalScoreBreakdown
    ) -> bool:
        dispatched.append((wc.mint, bd.label))
        return True

    # Swap tape proves 3h pre-wakeup silence + 8 fresh wakeup buyers in the past 2m (span < 12m, so NOT coiled!)
    async def fake_swaps(
        mint: str, limit: int = 30, offset: int = 0
    ) -> tuple[list[SwapEvent], bool]:
        swaps = [
            SwapEvent(f"w_{i}", t0 + 110.0 + i * 5.0, 160.0, "buy", f"Buyer_{i}", 0.0000095)
            for i in range(8)
        ] + [
            SwapEvent("old_1", t0 - 3 * 3600.0, 200.0, "buy", "OldBuyer", 0.0000050)
        ]
        return swaps, True

    be.get_recent_swaps = fake_swaps  # type: ignore[method-assign]
    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=on_alert)

    # 1) Multi-wave older OG ($5,800 MCap, 3d old, had $1,500 24h vol yesterday, $0 prior 55m vol)
    #    enrolled on an $80 scout poke -> latches `silence_verified=True` (55m >= 45m) at 0 txs CUs!
    scout = TokenSnapshot(
        mint="MultiWaveScoutRevival",
        symbol="MWAVE",
        name="Multi Wave Revival",
        mcap=5800.0,
        liquidity=4400.0,
        usd_price=0.0000058,
        created_at_ts=t0 - 3 * 86400.0,
        launchpad="pump.fun",
        holder_count=95,
        top_holders_pct=24.0,
        vol_5m=80.0,
        buy_vol_5m=80.0,
        vol_1h=80.0,
        vol_24h=1580.0,
    )
    await watcher.enroll_candidate(scout, age_minutes=4320.0, now_ts=t0)
    assert watcher._ring["MultiWaveScoutRevival"].silence_verified is True

    # 2) Even if a sub-$20k candidate was marked `coiled_candidate=True` with `silence_verified=False`
    #    (the exact state of 145 watched rows on Nov 19!) and wakes up as a single-candle revival
    #    (+58% 5m, rejected by Coiled `uncoiled_curve_extension` / `<12m` span), it MUST fall through
    #    to `_evaluate_revival_lane`, arm, and dispatch as `HIGH CONVICTION REVIVAL`!
    hijacked_init = replace(
        scout,
        mint="HijackedRevivalMint",
        symbol="REVIVE",
        vol_5m=120.0,
        buy_vol_5m=120.0,
        vol_1h=980.0,
        buy_vol_1h=820.0,
        sell_vol_1h=160.0,
        num_organic_buyers_1h=6,
        price_change_1h=12.0,
    )
    await watcher.enroll_candidate(
        hijacked_init, age_minutes=4320.0, is_coiled_candidate=True, now_ts=t0 + 10.0
    )
    wc_hj = watcher._ring["HijackedRevivalMint"]
    assert wc_hj.coiled_candidate is True
    assert wc_hj.silence_verified is False

    # Breakout candle (+58% 5m, $1,280 buy5m / $180 sell5m, prior_55m=$620 > $500 so Coiled runs first & rejects +58% curve)
    revival_breakout = replace(
        hijacked_init,
        mcap=9160.0,
        usd_price=0.00000916,
        liquidity=5600.0,
        vol_5m=1460.0,
        buy_vol_5m=1280.0,
        sell_vol_5m=180.0,
        vol_1h=2080.0,
        buy_vol_1h=1800.0,
        sell_vol_1h=280.0,
        num_organic_buyers_5m=8,
        num_organic_buyers_1h=12,
        price_change_5m=58.0,
        price_change_1h=68.0,
    )

    async def fake_mints_hj(_m: list[str]) -> dict[str, TokenSnapshot]:
        return {"HijackedRevivalMint": revival_breakout}

    jup.get_by_mints = fake_mints_hj  # type: ignore[method-assign]
    await watcher.poll_once(now_ts=t0 + 120.0)
    assert wc_hj.silence_verified is True
    assert wc_hj.armed_at_ts == t0 + 120.0
    assert wc_hj.armed_lane != "coiled_breakout"

    await watcher.poll_once(now_ts=t0 + 168.0)
    assert dispatched == [("HijackedRevivalMint", "HIGH CONVICTION REVIVAL")]

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()
