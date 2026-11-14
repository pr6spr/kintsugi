from __future__ import annotations

import json
from typing import Any
import httpx
from pydantic import SecretStr
import pytest

from src.models import TokenSnapshot, WatchedCandidate
from src.scoring.revival_score import compute_revival_score
from src.telegram import TelegramNotifier, build_lattice_brief, hopper_reply_markup


@pytest.mark.asyncio
async def test_lattice_brief_format_and_dual_channel_hopper_button() -> None:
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

    brief = build_lattice_brief(wc, snap, score)
    lines = brief.split("\n")
    assert len(lines) == 4
    assert lines[0] == "Stable Inu · CATALYST"
    assert lines[1] == "SI"
    assert lines[2] == mint
    assert lines[3] == f"{score.total_score:.1f}"

    markup = hopper_reply_markup(mint, "iradei_bot")
    assert markup == {
        "inline_keyboard": [
            [{"text": "⚡ Open in Hopper", "url": f"https://t.me/iradei_bot?start=sc_{mint}"}]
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

    ok = await notifier.send_revival_alert(wc, snap, score)
    assert ok is True
    assert len(sent_payloads) == 2

    # 1) Full HTML card to main alert chat + Hopper button (with Kintsugi header)
    assert sent_payloads[0]["chat_id"] == "-1001111111"
    assert sent_payloads[0]["parse_mode"] == "HTML"
    assert "<b>🏺 KINTSUGI · [" in sent_payloads[0]["text"]
    assert sent_payloads[0]["reply_markup"] == markup

    # 2) Exact 4-line Lattice brief to Lattice summary channel + Hopper button
    assert sent_payloads[1]["chat_id"] == "-1002222222"
    assert "parse_mode" not in sent_payloads[1]
    assert sent_payloads[1]["text"] == brief
    assert sent_payloads[1]["reply_markup"] == markup

    await client.aclose()
