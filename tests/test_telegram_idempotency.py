from __future__ import annotations

from pathlib import Path
import httpx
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
from src.telegram import TelegramNotifier
from src.watcher import RevivalWatcher


@pytest.mark.asyncio
async def test_read_timeout_never_retries_post_send_message_and_locks_cooldown(
    tmp_path: Path,
) -> None:
    """
    Exact regression test for the 2026-11-20 $RIP (4GVb5dyYwsHxVqtW42EVFP6MbVg1FXctq4n9BymXpump)
    triple-alert bug:
      - Telegram Bot API accepted POST /sendMessage and published to the channel, then stalled
        past read timeout (`httpx.ReadTimeout`).
      - Previously, `_post_message` retried 3 times (`attempt 1/3..3/3`), posting 3 duplicate
        messages AND returning `False`, which released `alert_locks` and skipped `alert_call_log`!
      - Now, `_post_message` sends AT MOST 1 HTTP POST per channel on `ReadTimeout`, marks the
        slot delivered (`True`), persists `alert_locks` + `alert_call_log`, and blocks any
        duplicate send within the dedup window.
    """
    cfg = ScannerConfig(
        db_path=tmp_path / "rip_dedup.sqlite",
        revival_mode=True,
        sniper_confirm_hold_seconds=0.0,
        avoid_meteora=False,
    )
    store = StateStore(cfg.db_path)
    await store.open()

    post_counts_by_chat: dict[str, int] = {}

    def tg_handler(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content.decode("utf-8"))
        chat_id = str(body["chat_id"])
        post_counts_by_chat[chat_id] = post_counts_by_chat.get(chat_id, 0) + 1
        # Simulate Telegram publishing the message on the server, then stalling on the HTTP response:
        raise httpx.ReadTimeout("Telegram response timed out after server accepted POST", request=request)

    tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
    notifier = TelegramNotifier(
        bot_token=SecretStr("fake_bot_token"),
        chat_id="-1001111111111",
        summary_chat_id="-1002222222222",
        http_client=tg_http,
    )

    gate = AsyncRateGate(4, 50.0)
    jup = JupiterClient(SecretStr(""), gate)
    be = BirdeyeClient(SecretStr(""), gate, BirdeyeCuGovernor(store))
    rpc = SolanaRpcFallback(SecretStr(""), gate)
    cat = CatalystDetector(cfg, store)
    watcher = RevivalWatcher(cfg, store, jup, be, rpc, cat, on_alert=notifier.send_revival_alert)

    t0 = 1_795_185_000.0
    mint = "4GVb5dyYwsHxVqtW42EVFP6MbVg1FXctq4n9BymXpump"
    rip_snap = TokenSnapshot(
        mint=mint,
        symbol="RIP",
        name="RIP JASON AND LUCIA",
        mcap=9_200.0,
        liquidity=5_800.0,
        usd_price=0.0000092,
        created_at_ts=t0 - 3_150 * 60.0,
        launchpad="pump.fun",
        holder_count=95,
        vol_5m=1_450.0,
        buy_vol_5m=1_250.0,
        sell_vol_5m=200.0,
        vol_1h=1_450.0,
        vol_24h=1_450.0,
        num_buys_5m=12,
        num_sells_5m=2,
        num_traders_5m=9,
        num_organic_buyers_5m=7,
        num_net_buyers_5m=7,
        price_change_5m=48.0,
        price_change_1h=48.0,
        top_holders_pct=22.0,
    )

    await watcher.enroll_candidate(rip_snap, age_minutes=3150.0, now_ts=t0)

    # 1) Exactly 1 POST to main and 1 POST to summary (NEVER 3x!)
    assert post_counts_by_chat == {
        "-1001111111111": 1,
        "-1002222222222": 1,
    }
    # 2) Cooldown slot stays LOCKED and alert_call_log records dispatched=1!
    assert store.is_on_cooldown(mint, now_ts=t0 + 3.0) is True

    async def fake_get_by_mints(_mints: list[str]) -> dict[str, TokenSnapshot]:
        return {mint: rip_snap}

    jup.get_by_mints = fake_get_by_mints  # type: ignore[method-assign]
    assert await watcher.poll_once(now_ts=t0 + 3.0) == 0
    assert post_counts_by_chat == {
        "-1001111111111": 1,
        "-1002222222222": 1,
    }

    assert store._db is not None
    async with store._db.execute(
        "SELECT COUNT(*) FROM alert_call_log WHERE mint = ? AND dispatched = 1",
        (mint,),
    ) as cur:
        row = await cur.fetchone()
        assert row is not None and int(row[0]) == 1

    await tg_http.aclose()
    await jup.close()
    await be.close()
    await rpc.close()
    await store.close()


@pytest.mark.asyncio
async def test_preconnect_error_retries_safely_and_in_memory_dedup_blocks_duplicate_calls() -> None:
    attempts = 0

    def tg_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("DNS / TCP handshake failed before transmit", request=request)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 101}})

    tg_http = httpx.AsyncClient(transport=httpx.MockTransport(tg_handler))
    notifier = TelegramNotifier(
        bot_token=SecretStr("fake_bot_token"),
        chat_id="-1001111111111",
        summary_chat_id="",
        http_client=tg_http,
    )

    wc = WatchedCandidate(
        mint="ConnectRetryMint1111111111111111111111111111",
        symbol="RETRY",
        name="Preconnect Retry",
        age_minutes=240.0,
        enrolled_at=1000.0,
        expires_at=9000.0,
        entry_mcap=5000.0,
        silence_minutes=120.0,
    )
    snap = TokenSnapshot(
        mint=wc.mint,
        symbol="RETRY",
        name="Preconnect Retry",
        mcap=7500.0,
        liquidity=4500.0,
        usd_price=0.0000075,
        buy_vol_5m=1100.0,
        sell_vol_5m=150.0,
        num_organic_buyers_5m=6,
        price_change_5m=35.0,
    )
    bd = RevivalScoreBreakdown(
        dormancy_pts=20.0,
        buyers_pts=18.0,
        skew_pts=10.0,
        catalyst_pts=0.0,
        total_score=73.0,
        label="HIGH CONVICTION REVIVAL",
    )

    # First dispatch: attempt 1 fails pre-connect -> attempt 2 succeeds (2 total requests, 1 delivered post)
    assert await notifier.send_revival_alert(wc, snap, bd) is True
    assert attempts == 2

    # Second accidental call for the same (mint, label) within 600s -> 0 additional HTTP requests!
    assert await notifier.send_revival_alert(wc, snap, bd) is True
    assert attempts == 2

    await tg_http.aclose()
