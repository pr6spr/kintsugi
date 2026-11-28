from __future__ import annotations

import json
from typing import Any
import httpx
from pydantic import SecretStr
import pytest

from src.models import TokenSnapshot, WatchedCandidate
from src.scoring.revival_score import compute_revival_score
from src.telegram import (
    TelegramNotifier,
    build_alert_html,
    build_summary_brief_html,
    hopper_inline_links_html,
    hopper_reply_markup,
)


@pytest.mark.asyncio
async def test_venerable_and_efcc_dual_channel_dispatch_and_gmgn_only_link() -> None:
    mint = "6zuDiAw3NviBwcLZfTztHJgtCmeNWfyFxYVoXtNYpump"
    wc = WatchedCandidate(
        mint=mint,
        symbol="SI",
        name="Stable Inu",
        age_minutes=2800.0,
        enrolled_at=1_763_000_000.0,
        expires_at=1_763_172_800.0,
        entry_mcap=2400.0,
        silence_minutes=600.0,
        catalyst_echo=True,
        matched_keyword="stable",
        catalyst_mint_count=5,
        og_rank=1,
    )
    snap = TokenSnapshot(
        mint=mint,
        symbol="SI",
        name="Stable Inu",
        mcap=5400.0,
        liquidity=4800.0,
        usd_price=0.0000054,
        buy_vol_5m=520.0,
        sell_vol_5m=30.0,
        num_organic_buyers_5m=6,
        price_change_5m=125.0,
    )
    score = compute_revival_score(
        silence_minutes=600.0,
        organic_buyers_5m=6,
        buy_skew_5m=snap.buy_skew_5m,
        catalyst_echo=True,
    )

    alert_html = build_alert_html(wc, snap, score)
    assert f'<a href="https://gmgn.ai/sol/token/{mint}">GMGN</a>' in alert_html
    for removed_domain in ("dexscreener.com", "axiom.trade", "bullx.io", "photon-sol", "pump.fun"):
        assert removed_domain not in alert_html

    brief_html = build_summary_brief_html(wc, snap, score)
    assert brief_html == (
        f"<b>🏺 KINTSUGI · [{score.label}] $SI</b> (Stable Inu)\n"
        f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> Dormant OG · OG #1\n"
        f"\n"
        f"<code>{mint}</code>"
    )
    assert "GMGN" not in brief_html
    assert "MCap:" not in brief_html

    markup = hopper_reply_markup(mint, "iradei_bot")
    assert markup == {
        "inline_keyboard": [
            [
                {"text": "⚡ Open in Raijin", "url": f"https://t.me/iradei_bot?start=sc_{mint}"},
                {"text": "⚡ $50", "url": f"https://t.me/iradei_bot?start=scb_50_{mint}"},
                {"text": "⚡ 1%", "url": f"https://t.me/iradei_bot?start=scp_1_{mint}"},
            ]
        ]
    }

    sent_payloads: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent_payloads.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 101}})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    notifier = TelegramNotifier(
        bot_token=SecretStr("dummy_bot_token"),
        chat_id="-1001111111",
        summary_chat_id="-1002222222",
        hopper_bot_username="iradei_bot",
        http_client=client,
    )
    assert notifier.summary_enabled is True

    ok = await notifier.send_revival_alert(wc, snap, score)
    assert ok is True
    assert len(sent_payloads) == 2

    # 1) Full HTML card to Venerable main alert chat + Hopper button (with GMGN-only token link)
    assert sent_payloads[0]["chat_id"] == "-1001111111"
    assert sent_payloads[0]["parse_mode"] == "HTML"
    assert "<b>🏺 KINTSUGI · [" in sent_payloads[0]["text"]
    assert f'<a href="https://gmgn.ai/sol/token/{mint}">GMGN</a>' in sent_payloads[0]["text"]
    assert sent_payloads[0]["reply_markup"] == markup

    # 2) Concise brief HTML card (Header + Score/Type + CA, no inline_keyboard so linked
    #    channel posts auto-forward into EFCC discussion group and trigger Rickbot & TokenScan)
    assert sent_payloads[1]["chat_id"] == "-1002222222"
    assert sent_payloads[1]["parse_mode"] == "HTML"
    assert sent_payloads[1]["text"] == brief_html
    assert "reply_markup" not in sent_payloads[1]

    await client.aclose()


@pytest.mark.asyncio
async def test_loopback_prewarm_fires_concurrently_and_rejects_external_hosts() -> None:
    mint = "6zuDiAw3NviBwcLZfTztHJgtCmeNWfyFxYVoXtNYpump"
    wc = WatchedCandidate(
        mint=mint,
        symbol="SI",
        name="Stable Inu",
        age_minutes=2800.0,
        enrolled_at=1_763_000_000.0,
        expires_at=1_763_172_800.0,
        entry_mcap=2400.0,
        silence_minutes=600.0,
    )
    snap = TokenSnapshot(
        mint=mint,
        symbol="SI",
        name="Stable Inu",
        mcap=5400.0,
        liquidity=4800.0,
        usd_price=0.0000054,
        buy_vol_5m=520.0,
        sell_vol_5m=30.0,
        num_organic_buyers_5m=6,
        price_change_5m=125.0,
    )
    score = compute_revival_score(
        silence_minutes=600.0,
        organic_buyers_5m=6,
        buy_skew_5m=snap.buy_skew_5m,
        catalyst_echo=False,
    )

    seen_requests: list[tuple[str, str | None, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_requests.append((str(request.url), request.headers.get("authorization"), body))
        if request.url.host == "127.0.0.1":
            return httpx.Response(202, json={"ok": True})
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 202}})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    notifier = TelegramNotifier(
        bot_token=SecretStr("dummy_bot_token"),
        chat_id="-1001111111",
        hopper_bot_username="iradei_bot",
        prewarm_url="http://127.0.0.1:43119/v1/prewarm",
        prewarm_token=SecretStr("local-secret"),
        http_client=client,
    )
    assert await notifier.send_revival_alert(wc, snap, score) is True
    prewarm_hits = [r for r in seen_requests if "127.0.0.1:43119/v1/prewarm" in r[0]]
    assert len(prewarm_hits) == 1
    assert prewarm_hits[0][1] == "Bearer local-secret"
    assert prewarm_hits[0][2] == {
        "chain": "solana",
        "mint": mint,
        "symbol": "SI",
        "mcap_usd": 5400.0,
        "liquidity_usd": 4800.0,
        "price_usd": 0.0000054,
        "mint_clean": True,
        "sybil_passed": True,
        "engine_tags": ["KINTSUGI", score.label],
    }

    # Non-loopback prewarm URL is strictly refused
    ext = TelegramNotifier(
        bot_token=SecretStr("dummy_bot_token"),
        chat_id="-1001111111",
        prewarm_url="https://evil.example.com/v1/prewarm",
        http_client=client,
    )
    assert ext._prewarm_url == ""
    await client.aclose()


@pytest.mark.asyncio
async def test_venerable_channel_bridge_triggers_tokenscan_with_single_rich_card_and_fallback() -> None:
    mint = "6zuDiAw3NviBwcLZfTztHJgtCmeNWfyFxYVoXtNYpump"
    wc = WatchedCandidate(
        mint=mint,
        symbol="SI",
        name="Stable Inu",
        age_minutes=2800.0,
        enrolled_at=1_763_000_000.0,
        expires_at=1_763_172_800.0,
        entry_mcap=2400.0,
        silence_minutes=600.0,
    )
    snap = TokenSnapshot(
        mint=mint,
        symbol="SI",
        name="Stable Inu",
        mcap=5400.0,
        liquidity=4800.0,
        usd_price=0.0000054,
        buy_vol_5m=520.0,
        sell_vol_5m=30.0,
        num_organic_buyers_5m=6,
        price_change_5m=125.0,
    )
    score = compute_revival_score(
        silence_minutes=600.0,
        organic_buyers_5m=6,
        buy_skew_5m=snap.buy_skew_5m,
        catalyst_echo=False,
    )

    sent_payloads: list[dict[str, Any]] = []
    fail_bridge = False

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        sent_payloads.append(body)
        if fail_bridge and body["chat_id"] == "-1009999999":
            return httpx.Response(403, json={"ok": False, "description": "Forbidden"})
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 303}})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    notifier = TelegramNotifier(
        bot_token=SecretStr("dummy_bot_token"),
        chat_id="-1001111111",
        bridge_chat_id="-1009999999",
        summary_chat_id="-1009999999",
        hopper_bot_username="iradei_bot",
        http_client=client,
    )
    assert notifier.bridge_enabled is True
    # Guard against duplicate posting when summary_chat_id equals bridge_chat_id
    assert notifier.summary_enabled is False

    # 1) Revival alert posts ONCE to Kintsugi Feed bridge (reply_markup omitted so Telegram
    #    auto-forwards into VENERABLE! and triggers TokenScan) with HTML Raijin links embedded.
    assert await notifier.send_revival_alert(wc, snap, score) is True
    assert len(sent_payloads) == 1
    assert sent_payloads[0]["chat_id"] == "-1009999999"
    assert "reply_markup" not in sent_payloads[0]
    assert f"<code>{mint}</code>" in sent_payloads[0]["text"]
    assert hopper_inline_links_html(mint, "iradei_bot") in sent_payloads[0]["text"]
    assert f'<a href="https://gmgn.ai/sol/token/{mint}">GMGN</a>' in sent_payloads[0]["text"]

    # 2) Instant [NEW PUMP VERIFIED] alert also routes via Kintsugi Feed bridge (reply_markup=None)
    sent_payloads.clear()
    assert await notifier.send_pump_verified_info(
        snap=snap,
        verified_at_ts=1_763_000_100.0,
        pump_ath_mcap=120_000.0,
        age_minutes=2800.0,
        now_ts=1_763_000_112.0,
    ) is True
    assert len(sent_payloads) == 1
    assert sent_payloads[0]["chat_id"] == "-1009999999"
    assert "reply_markup" not in sent_payloads[0]
    assert "[NEW PUMP VERIFIED]" in sent_payloads[0]["text"]
    assert f"<code>{mint}</code>" in sent_payloads[0]["text"]
    assert f'<a href="https://pump.fun/coin/{mint}">Pump.fun</a>' in sent_payloads[0]["text"]
    assert hopper_inline_links_html(mint, "iradei_bot") in sent_payloads[0]["text"]

    # 3) Resilience fallback: if the bridge channel returns 403, fall back cleanly to direct main chat
    sent_payloads.clear()
    fail_bridge = True
    wc2 = WatchedCandidate(
        mint="FallbackMint11111111111111111111111111111111",
        symbol="FBK",
        name="Fallback Token",
        age_minutes=400.0,
        enrolled_at=1_763_000_000.0,
        expires_at=1_763_172_800.0,
        entry_mcap=3000.0,
        silence_minutes=180.0,
    )
    snap2 = TokenSnapshot(
        mint=wc2.mint,
        symbol="FBK",
        name="Fallback Token",
        mcap=6000.0,
        liquidity=5000.0,
        usd_price=0.000006,
        buy_vol_5m=950.0,
        sell_vol_5m=40.0,
        num_organic_buyers_5m=7,
        price_change_5m=45.0,
    )
    assert await notifier.send_revival_alert(wc2, snap2, score) is True
    assert [p["chat_id"] for p in sent_payloads] == ["-1009999999", "-1001111111"]
    assert sent_payloads[1]["reply_markup"] == hopper_reply_markup(wc2.mint, "iradei_bot")

    await client.aclose()
