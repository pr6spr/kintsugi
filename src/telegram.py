from __future__ import annotations

import asyncio
import html
import logging
from typing import Any
import httpx
from pydantic import SecretStr

from src.models import TokenSnapshot, WatchedCandidate
from src.scoring.revival_score import RevivalScoreBreakdown

logger = logging.getLogger(__name__)


def format_duration_minutes(minutes: float) -> str:
    if minutes >= 1440.0 * 365:
        return f"{minutes / (1440.0 * 365):.1f}y"
    if minutes >= 1440.0:
        return f"{minutes / 1440.0:.1f}d"
    if minutes >= 60.0:
        hrs = int(minutes // 60)
        rem = int(minutes % 60)
        return f"{hrs}h {rem}m" if rem else f"{hrs}h"
    return f"{int(round(minutes))}m"


def hopper_deep_link(mint: str, bot_username: str = "iradei_bot") -> str | None:
    clean = (bot_username or "").strip().lstrip("@")
    addr = (mint or "").strip()
    if not clean or not addr:
        return None
    return f"https://t.me/{clean}?start=sc_{addr}"


def hopper_reply_markup(
    mint: str, bot_username: str = "iradei_bot"
) -> dict[str, Any] | None:
    url = hopper_deep_link(mint, bot_username)
    if url is None:
        return None
    return {"inline_keyboard": [[{"text": "⚡ Open in Raijin", "url": url}]]}


def build_alert_html(
    wc: WatchedCandidate,
    snap: TokenSnapshot,
    score: RevivalScoreBreakdown,
) -> str:
    sym = html.escape(snap.symbol or wc.symbol or "UNKNOWN")
    name = html.escape(snap.name or wc.name or "")
    mint = html.escape(wc.mint)

    age_str = format_duration_minutes(wc.age_minutes)
    flatline_str = format_duration_minutes(wc.silence_minutes)
    age_cohort = "Same-Day Lore" if wc.age_minutes < 1440.0 else "Dormant OG"
    if wc.og_rank is not None:
        age_cohort = f"{age_cohort} · OG #{wc.og_rank}"

    buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
    skew_pct = snap.buy_skew_5m * 100.0

    lines = [
        f"<b>🏺 KINTSUGI · [{html.escape(score.label)}] ${sym}</b> ({name})",
        f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> {age_cohort}",
        "",
        f"<b>MCap:</b> ${snap.mcap:,.0f} <i>(entry watch: ${wc.entry_mcap:,.0f})</i>",
        f"<b>Age:</b> {age_str} | <b>Prior Flatline:</b> {flatline_str}",
        (
            f"<b>5m Flow:</b> ${snap.buy_vol_5m:,.0f} buy / ${snap.sell_vol_5m:,.0f} sell "
            f"({skew_pct:.0f}% buy) | <b>Buyers:</b> {buyers} | <b>5m:</b> {snap.price_change_5m:+.1f}%"
        ),
        (
            f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
            f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}"
            + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
        ),
    ]

    if wc.catalyst_echo and wc.matched_keyword:
        kw_esc = html.escape(wc.matched_keyword.upper())
        if wc.catalyst_mint_count > 0:
            detail = f"{wc.catalyst_mint_count} new slops deployed in 90s"
        else:
            detail = "Breakout runner OG callback"
        lines.append(
            f"<b>Catalyst Echo:</b> Keyword <code>{kw_esc}</code> ({detail})"
        )

    lines.extend(
        [
            "",
            f"<code>{mint}</code>",
            f'<a href="https://gmgn.ai/sol/token/{mint}">GMGN</a>',
        ]
    )
    return "\n".join(lines)


def build_summary_brief_html(
    wc: WatchedCandidate,
    snap: TokenSnapshot,
    score: RevivalScoreBreakdown,
) -> str:
    sym = html.escape(snap.symbol or wc.symbol or "UNKNOWN")
    name = html.escape(snap.name or wc.name or "")
    mint = html.escape(wc.mint)

    age_cohort = "Same-Day Lore" if wc.age_minutes < 1440.0 else "Dormant OG"
    if wc.og_rank is not None:
        age_cohort = f"{age_cohort} · OG #{wc.og_rank}"

    header = f"<b>🏺 KINTSUGI · [{html.escape(score.label)}] ${sym}</b>"
    if name:
        header = f"{header} ({name})"

    return "\n".join(
        [
            header,
            f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> {age_cohort}",
            "",
            f"<code>{mint}</code>",
        ]
    )


class TelegramNotifier:
    def __init__(
        self,
        bot_token: SecretStr,
        chat_id: str,
        summary_chat_id: str = "",
        hopper_bot_username: str = "iradei_bot",
        dry_run: bool = False,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._token = bot_token
        self._chat_id = chat_id.strip()
        self._summary_chat_id = summary_chat_id.strip()
        self._hopper_bot = hopper_bot_username.strip().lstrip("@")
        self._dry_run = dry_run
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=10.0)

    @property
    def summary_enabled(self) -> bool:
        return bool(self._summary_chat_id and self._summary_chat_id != self._chat_id)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def _post_message(
        self,
        chat_id: str,
        text: str,
        parse_mode: str | None = None,
        reply_markup: dict[str, Any] | None = None,
    ) -> bool:
        token_val = self._token.get_secret_value()
        url = f"https://api.telegram.org/bot{token_val}/sendMessage"
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "link_preview_options": {"is_disabled": True},
        }
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if reply_markup:
            payload["reply_markup"] = reply_markup

        for attempt in range(3):
            try:
                resp = await self._client.post(url, json=payload)
                if resp.status_code == 200:
                    return True
                if resp.status_code == 429:
                    retry_after = 2.0
                    try:
                        retry_after = float(
                            ((resp.json() or {}).get("parameters") or {}).get("retry_after", 2.0)
                        )
                    except Exception:
                        pass
                    await asyncio.sleep(min(10.0, retry_after))
                    continue
                logger.error("Telegram HTTP %d while sending alert", resp.status_code)
                return False
            except httpx.HTTPError as exc:
                logger.warning(
                    "Telegram send error (attempt %d/3): %s",
                    attempt + 1,
                    type(exc).__name__,
                )
                await asyncio.sleep(1.5 * (attempt + 1))

        return False

    async def send_revival_alert(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        score: RevivalScoreBreakdown,
    ) -> bool:
        msg_html = build_alert_html(wc, snap, score)
        markup = hopper_reply_markup(wc.mint, self._hopper_bot)

        if self._dry_run:
            logger.info(
                "[DRY-RUN ALERT] %s (%s) | MC=$%.0f | Score=%.1f | Flatline=%s",
                snap.symbol,
                wc.mint,
                snap.mcap,
                score.total_score,
                format_duration_minutes(wc.silence_minutes),
            )
            return True

        token_val = self._token.get_secret_value()
        if not token_val or (not self._chat_id and not self._summary_chat_id):
            logger.warning("Telegram credentials missing; logging alert locally only")
            logger.info("ALERT: %s (%s) MC=$%.0f Score=%.1f", snap.symbol, wc.mint, snap.mcap, score.total_score)
            return True

        main_ok = False
        if self._chat_id:
            main_ok = await self._post_message(
                chat_id=self._chat_id,
                text=msg_html,
                parse_mode="HTML",
                reply_markup=markup,
            )

        summary_ok = False
        if self._summary_chat_id and self._summary_chat_id != self._chat_id:
            brief_html = build_summary_brief_html(wc, snap, score)
            # Omit inline_keyboard on summary channel posts so Telegram's native
            # linked-channel -> discussion-group bridge auto-forwards every post
            # into the group as a non-bot message (triggering Rickbot & TokenScan).
            summary_ok = await self._post_message(
                chat_id=self._summary_chat_id,
                text=brief_html,
                parse_mode="HTML",
                reply_markup=None,
            )

        if main_ok or summary_ok:
            logger.info(
                "DISPATCHED ALERT: %s (%s) | MC=$%.0f | Score=%.1f | main=%s | summary=%s",
                snap.symbol,
                wc.mint[:8],
                snap.mcap,
                score.total_score,
                main_ok,
                summary_ok if self.summary_enabled else "off",
            )

        return main_ok or summary_ok
