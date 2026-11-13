from __future__ import annotations

from pathlib import Path
from pydantic import SecretStr
import pytest

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.models import TokenSnapshot, WatchedCandidate
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.scoring.revival_score import RevivalScoreBreakdown
from src.state import StateStore
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_sniper_mode_filters_noise_logs_shadow_counterfactuals_and_confirms_runners(
    tmp_path: Path,
) -> None:
    db_file = tmp_path / "sniper.sqlite"
    cfg = ScannerConfig(db_path=db_file)  # Default: sniper_mode=True!
    assert cfg.sniper_mode is True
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
        # a) Late chased $13.5k MCap organic pump (> $9.5k ceiling)
        (
            TokenSnapshot(
                mint="LateChaseMint",
                symbol="LATE",
                name="Late Chase",
                mcap=13500.0,
                liquidity=6000.0,
                usd_price=0.0000135,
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
        # b) Parabolic +205% 1-candle bundler blowoff (HOPE / OZZY pattern)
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
                price_change_5m=205.0,
            ),
            False,
            None,
        ),
        # c) Abandoned 15-holder non-catalyst curve (MCRIB / Megacum / README pattern)
        (
            TokenSnapshot(
                mint="LowHolderMint",
                symbol="DEAD",
                name="Low Holder Curve",
                mcap=4600.0,
                liquidity=3500.0,
                usd_price=0.0000046,
                created_at_ts=t0 - 4 * 86400.0,
                launchpad="pump.fun",
                holder_count=15,
                vol_5m=1400.0,
                buy_vol_5m=1150.0,
                sell_vol_5m=250.0,
                num_organic_buyers_5m=6,
                price_change_5m=34.0,
            ),
            False,
            None,
        ),
        # d) Weak $320 5m poke (TAXICAT / Sasha pattern)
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
                vol_5m=950.0,
                buy_vol_5m=800.0,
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
        mcap=5800.0,
        liquidity=4500.0,
        usd_price=0.0000058,
        created_at_ts=t0 - 8 * 86400.0,
        launchpad="pump.fun",
        holder_count=190,
        vol_5m=1600.0,
        buy_vol_5m=1350.0,
        sell_vol_5m=250.0,
        num_organic_buyers_5m=7,
        price_change_5m=42.0,
    )
    await watcher.enroll_candidate(
        spoof_arm, age_minutes=11520.0, source_tag="screener", now_ts=t0 + 10.0
    )
    assert dispatched_mints == []  # Armed in Hot Tier, NOT yet dispatched!

    # --- 3) Genuine A+ Organic Runner ($Rex / :p profile: 433 holders, $1,950 vol, holds & builds!) ---
    rex_arm = TokenSnapshot(
        mint="RexSniperWinner",
        symbol="Rex",
        name="Rex",
        mcap=6800.0,
        liquidity=5200.0,
        usd_price=0.0000068,
        created_at_ts=t0 - 3 * 86400.0,
        launchpad="pump.fun",
        holder_count=433,
        vol_5m=1950.0,
        buy_vol_5m=1620.0,
        sell_vol_5m=330.0,
        num_organic_buyers_5m=8,
        price_change_5m=58.0,
    )
    await watcher.enroll_candidate(
        rex_arm, age_minutes=4320.0, source_tag="screener", now_ts=t0 + 10.0
    )
    assert dispatched_mints == []  # Armed at t0+10, awaiting 15s hold confirmation!

    # 16 seconds later (t0 + 26.0): SpoofBundleMint dumped to $4,300 (-26%), while Rex built to $7,450!
    spoof_dumped = TokenSnapshot(
        mint="SpoofBundleMint",
        symbol="SPOOF",
        name="10s Bundle",
        mcap=4300.0,
        liquidity=3600.0,
        usd_price=0.0000043,
        created_at_ts=t0 - 8 * 86400.0,
        launchpad="pump.fun",
        holder_count=185,
        vol_5m=2200.0,
        buy_vol_5m=1400.0,
        sell_vol_5m=800.0,
        num_organic_buyers_5m=7,
        price_change_5m=15.0,
    )
    rex_confirmed = TokenSnapshot(
        mint="RexSniperWinner",
        symbol="Rex",
        name="Rex",
        mcap=7450.0,
        liquidity=5600.0,
        usd_price=0.00000745,
        created_at_ts=t0 - 3 * 86400.0,
        launchpad="pump.fun",
        holder_count=440,
        vol_5m=2350.0,
        buy_vol_5m=1980.0,
        sell_vol_5m=370.0,
        num_organic_buyers_5m=9,
        price_change_5m=68.0,
    )

    async def fake_get_by_mints(_mints: list[str]) -> dict[str, TokenSnapshot]:
        return {
            "SpoofBundleMint": spoof_dumped,
            "RexSniperWinner": rex_confirmed,
        }

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]
    fired = await watcher.poll_once(now_ts=t0 + 26.0)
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
    assert shadow_reasons["LowHolderMint"] == "low_holder_breadth"
    assert shadow_reasons["WeakFlowMint"] == "insufficient_buy_vol"
    assert shadow_reasons["DeepOgMint"] == "og_rank_too_deep"
    assert shadow_reasons["SpoofBundleMint"] == "failed_hold_confirmation"

    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()
