from __future__ import annotations

import asyncio
import html
import logging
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
        f"<b>[{html.escape(score.label)}] ${sym}</b> ({name})",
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
            (
                f'<a href="https://dexscreener.com/solana/{mint}">DexScreener</a> | '
                f'<a href="https://axiom.trade/t/{mint}">Axiom</a> | '
                f'<a href="https://neo.bullx.io/terminal?chainId=1399811149&address={mint}">BullX</a> | '
                f'<a href="https://photon-sol.tinyastro.io/en/lp/{mint}">Photon</a> | '
                f'<a href="https://pump.fun/coin/{mint}">Pump</a>'
            ),
        ]
    )
    return "\n".join(lines)


class TelegramNotifier:
    def __init__(
        self,
        bot_token: SecretStr,
        chat_id: str,
        dry_run: bool = False,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._token = bot_token
        self._chat_id = chat_id.strip()
        self._dry_run = dry_run
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=10.0)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def send_revival_alert(
        self,
        wc: WatchedCandidate,
        snap: TokenSnapshot,
        score: RevivalScoreBreakdown,
    ) -> bool:
        msg_html = build_alert_html(wc, snap, score)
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
        if not token_val or not self._chat_id:
            logger.warning("Telegram credentials missing; logging alert locally only")
            logger.info("ALERT: %s (%s) MC=$%.0f Score=%.1f", snap.symbol, wc.mint, snap.mcap, score.total_score)
            return True

        url = f"https://api.telegram.org/bot{token_val}/sendMessage"
        payload = {
            "chat_id": self._chat_id,
            "text": msg_html,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }

        for attempt in range(3):
            try:
                resp = await self._client.post(url, json=payload)
                if resp.status_code == 200:
                    logger.info(
                        "DISPATCHED ALERT: %s (%s) | MC=$%.0f | Score=%.1f",
                        snap.symbol,
                        wc.mint[:8],
                        snap.mcap,
                        score.total_score,
                    )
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
                await asyncio.sleep(1.0 * (attempt + 1))

        return False
