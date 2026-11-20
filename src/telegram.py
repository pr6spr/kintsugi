from __future__ import annotations

import asyncio
import html
import logging
import time
from typing import Any
from urllib.parse import urlparse
import httpx
from pydantic import SecretStr

from src.models import TokenSnapshot, WatchedCandidate
from src.scoring.coiled_score import compute_pre_pop_55m_change_pct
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


def hopper_deep_link(
    mint: str,
    bot_username: str = "iradei_bot",
    prefix: str = "sc_",
) -> str | None:
    clean = (bot_username or "").strip().lstrip("@")
    addr = (mint or "").strip()
    if not clean or not addr:
        return None
    payload = f"{prefix}{addr}"
    if len(payload) > 64:
        return None
    return f"https://t.me/{clean}?start={payload}"


def hopper_reply_markup(
    mint: str, bot_username: str = "iradei_bot"
) -> dict[str, Any] | None:
    open_url = hopper_deep_link(mint, bot_username, prefix="sc_")
    if open_url is None:
        return None
    row: list[dict[str, str]] = [{"text": "⚡ Open in Raijin", "url": open_url}]
    usd50_url = hopper_deep_link(mint, bot_username, prefix="scb_50_")
    if usd50_url is not None:
        row.append({"text": "⚡ $50", "url": usd50_url})
    pct1_url = hopper_deep_link(mint, bot_username, prefix="scp_1_")
    if pct1_url is not None:
        row.append({"text": "⚡ 1%", "url": pct1_url})
    return {"inline_keyboard": [row]}


def build_alert_html(
    wc: WatchedCandidate,
    snap: TokenSnapshot,
    score: RevivalScoreBreakdown,
) -> str:
    sym = html.escape(snap.symbol or wc.symbol or "UNKNOWN")
    name = html.escape(snap.name or wc.name or "")
    mint = html.escape(wc.mint)

    age_str = format_duration_minutes(wc.age_minutes)
    skew_pct = snap.buy_skew_5m * 100.0

    if score.label == "STEALTH ACCUMULATION":
        cohort = "Graduated Floor" if snap.is_graduated_amm else "Curve Base"
        buyers_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        abs_pct = (max(0.0, snap.net_buy_1h) / max(1.0, snap.mcap)) * 100.0
        ret_pct = (
            wc.accum_retention_ratio
            if wc.accum_retention_ratio > 0.0
            else snap.buy_skew_1h
        ) * 100.0
        buckets = max(3, wc.stealth_active_buckets)
        holder_delta = (
            max(0, snap.holder_count - wc.initial_holders)
            if wc.initial_holders > 0
            else 0
        )
        holder_delta_str = f" (+{holder_delta})" if holder_delta > 0 else ""
        lines = [
            f"<b>🧲 KINTSUGI · [STEALTH ACCUMULATION] ${sym}</b> ({name})",
            f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> {cohort} · {age_str}",
            "",
            (
                f"<b>MCap:</b> ${snap.mcap:,.0f} "
                f"<i>(floor box: ${wc.entry_mcap:,.0f} · Liq: ${snap.liquidity:,.0f})</i>"
            ),
            (
                f"<b>1h Absorption:</b> +${max(0.0, snap.net_buy_1h):,.0f} net "
                f"({abs_pct:.1f}% MCap · {snap.buy_skew_1h * 100.0:.0f}% buy) | "
                f"<b>1h Buyers:</b> {buyers_1h}"
            ),
            (
                f"<b>Tape Cadence:</b> {ret_pct:.0f}% retained across {buckets}x 5m buckets | "
                f"<b>1h:</b> {snap.price_change_1h:+.1f}% | <b>5m:</b> {snap.price_change_5m:+.1f}%"
            ),
            (
                f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
                f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}{holder_delta_str}"
                + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
            ),
            "",
            f"<code>{mint}</code>",
            f'<a href="https://gmgn.ai/sol/token/{mint}">GMGN</a>',
        ]
        return "\n".join(lines)

    if score.label == "COILED BREAKOUT":
        cohort = "Graduated Floor" if snap.is_graduated_amm else "Curve Base"
        pre_pop_55m = compute_pre_pop_55m_change_pct(
            snap.price_change_1h, snap.price_change_5m
        )
        buyers_1h = max(
            snap.num_organic_buyers_1h, snap.num_net_buyers_1h, wc.accum_tape_wallets
        )
        buyers_5m = max(
            snap.num_organic_buyers_5m, wc.tape_unique_buyers, snap.num_net_buyers_5m
        )
        holder_delta = (
            max(0, snap.holder_count - wc.initial_holders)
            if wc.initial_holders > 0
            else 0
        )
        holder_delta_str = f" (+{holder_delta})" if holder_delta > 0 else ""
        stealth_floor_str = (
            f" · 🧲 stealth floor: ${wc.stealth_alerted_mcap:,.0f}"
            if wc.stealth_alerted_mcap > 0.0
            else ""
        )
        lines = [
            f"<b>🏺 KINTSUGI · [COILED BREAKOUT] ${sym}</b> ({name})",
            f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> {cohort} · {age_str}",
            "",
            (
                f"<b>MCap:</b> ${snap.mcap:,.0f} "
                f"<i>(box base: ${wc.entry_mcap:,.0f}{stealth_floor_str} · Liq: ${snap.liquidity:,.0f})</i>"
            ),
            (
                f"<b>1h Absorption:</b> +${max(0.0, snap.net_buy_1h):,.0f} net "
                f"({snap.buy_skew_1h * 100.0:.0f}% buy) | <b>1h Buyers:</b> {buyers_1h} | "
                f"<b>Pre-Pop 55m:</b> {pre_pop_55m:+.1f}%"
            ),
            (
                f"<b>5m Breakout:</b> ${snap.buy_vol_5m:,.0f} buy / ${snap.sell_vol_5m:,.0f} sell "
                f"({skew_pct:.0f}% buy) | <b>Buyers:</b> {buyers_5m} | <b>5m:</b> {snap.price_change_5m:+.1f}%"
            ),
            (
                f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
                f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}{holder_delta_str}"
                + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
            ),
            "",
            f"<code>{mint}</code>",
            f'<a href="https://gmgn.ai/sol/token/{mint}">GMGN</a>',
        ]
        return "\n".join(lines)

    flatline_str = format_duration_minutes(wc.silence_minutes)
    age_cohort = "Same-Day Lore" if wc.age_minutes < 1440.0 else "Dormant OG"
    if wc.og_rank is not None:
        age_cohort = f"{age_cohort} · OG #{wc.og_rank}"

    buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)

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

    if score.label in ("COILED BREAKOUT", "STEALTH ACCUMULATION"):
        age_cohort = "Graduated Floor" if snap.is_graduated_amm else "Curve Base"
    else:
        age_cohort = "Same-Day Lore" if wc.age_minutes < 1440.0 else "Dormant OG"
        if wc.og_rank is not None:
            age_cohort = f"{age_cohort} · OG #{wc.og_rank}"

    icon = "🧲" if score.label == "STEALTH ACCUMULATION" else "🏺"
    header = f"<b>{icon} KINTSUGI · [{html.escape(score.label)}] ${sym}</b>"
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
    SEND_TIMEOUT = httpx.Timeout(connect=6.0, read=25.0, write=10.0, pool=6.0)
    DEDUP_TTL_SECONDS = 600.0

    def __init__(
        self,
        bot_token: SecretStr,
        chat_id: str,
        summary_chat_id: str = "",
        hopper_bot_username: str = "iradei_bot",
        prewarm_url: str = "",
        prewarm_token: SecretStr | None = None,
        dry_run: bool = False,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._token = bot_token
        self._chat_id = chat_id.strip()
        self._summary_chat_id = summary_chat_id.strip()
        self._hopper_bot = hopper_bot_username.strip().lstrip("@")
        self._prewarm_url = self._validated_loopback_url(prewarm_url)
        self._prewarm_token = prewarm_token or SecretStr("")
        self._dry_run = dry_run
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=self.SEND_TIMEOUT,
            limits=httpx.Limits(max_connections=6, max_keepalive_connections=4),
        )
        self._sent_dedup: dict[tuple[str, str], float] = {}

    @staticmethod
    def _validated_loopback_url(raw: str) -> str:
        clean = (raw or "").strip()
        if not clean:
            return ""
        try:
            parsed = urlparse(clean)
        except Exception:
            return ""
        if parsed.scheme != "http" or parsed.hostname not in ("127.0.0.1", "localhost", "::1"):
            logger.warning("Ignoring non-loopback Raijin prewarm URL")
            return ""
        return clean

    async def _prewarm_raijin(self, mint: str) -> None:
        if not self._prewarm_url or self._dry_run:
            return
        headers = {"content-type": "application/json"}
        secret = self._prewarm_token.get_secret_value().strip()
        if secret:
            headers["authorization"] = f"Bearer {secret}"
        try:
            await self._client.post(
                self._prewarm_url,
                json={"chain": "solana", "mint": mint},
                headers=headers,
                timeout=1.5,
            )
        except Exception:
            # Never block or fail scanner alerts when Raijin is restarting or offline.
            return

    @property
    def summary_enabled(self) -> bool:
        return bool(self._summary_chat_id and self._summary_chat_id != self._chat_id)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _prune_dedup(self, now_ts: float) -> None:
        if len(self._sent_dedup) > 1000:
            self._sent_dedup = {
                k: exp for k, exp in self._sent_dedup.items() if exp > now_ts
            }

    async def _post_message(
        self,
        chat_id: str,
        text: str,
        parse_mode: str | None = None,
        reply_markup: dict[str, Any] | None = None,
        dedup_key: str | None = None,
    ) -> bool:
        now = time.monotonic()
        self._prune_dedup(now)
        if dedup_key:
            dkey = (chat_id, dedup_key)
            exp = self._sent_dedup.get(dkey, 0.0)
            if now < exp:
                logger.warning(
                    "Suppressed duplicate Telegram send within %.0fs for key=%s",
                    self.DEDUP_TTL_SECONDS,
                    dedup_key,
                )
                return True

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
                resp = await self._client.post(
                    url, json=payload, timeout=self.SEND_TIMEOUT
                )
                if resp.status_code == 200:
                    if dedup_key:
                        self._sent_dedup[(chat_id, dedup_key)] = (
                            time.monotonic() + self.DEDUP_TTL_SECONDS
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
                if resp.status_code in (502, 503, 504) and attempt < 2:
                    logger.warning(
                        "Telegram HTTP %d gateway error (attempt %d/3); retrying",
                        resp.status_code,
                        attempt + 1,
                    )
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                logger.error("Telegram HTTP %d while sending alert", resp.status_code)
                return False
            except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
                # Request never reached Telegram's server -> safe to retry without duplicate posts!
                logger.warning(
                    "Telegram connect error before transmit (attempt %d/3): %s",
                    attempt + 1,
                    type(exc).__name__,
                )
                if attempt < 2:
                    await asyncio.sleep(1.5 * (attempt + 1))
            except (
                httpx.ReadTimeout,
                httpx.WriteTimeout,
                httpx.RemoteProtocolError,
            ) as exc:
                # CRITICAL: HTTP POST /sendMessage is NOT idempotent! Once the request has been
                # written to the socket, Telegram almost always delivers the post even if the 200 OK
                # response times out coming back. Retrying here caused 3x duplicate channel posts!
                if dedup_key:
                    self._sent_dedup[(chat_id, dedup_key)] = (
                        time.monotonic() + self.DEDUP_TTL_SECONDS
                    )
                logger.warning(
                    "Telegram %s after POST transmit; NOT retrying to prevent duplicate channel post (marking delivered)",
                    type(exc).__name__,
                )
                return True
            except httpx.HTTPError as exc:
                logger.warning(
                    "Telegram HTTP transport error: %s",
                    type(exc).__name__,
                )
                return False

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

        dedup_key = f"{score.label}:{wc.mint}"
        prewarm_task: asyncio.Task[None] | None = None
        if self._prewarm_url:
            prewarm_task = asyncio.create_task(self._prewarm_raijin(wc.mint))

        async def _send_main() -> bool:
            if not self._chat_id:
                return False
            return await self._post_message(
                chat_id=self._chat_id,
                text=msg_html,
                parse_mode="HTML",
                reply_markup=markup,
                dedup_key=dedup_key,
            )

        async def _send_summary() -> bool:
            if not (self._summary_chat_id and self._summary_chat_id != self._chat_id):
                return False
            brief_html = build_summary_brief_html(wc, snap, score)
            # Omit inline_keyboard on summary channel posts so Telegram's native
            # linked-channel -> discussion-group bridge auto-forwards every post
            # into the group as a non-bot message (triggering Rickbot & TokenScan).
            return await self._post_message(
                chat_id=self._summary_chat_id,
                text=brief_html,
                parse_mode="HTML",
                reply_markup=None,
                dedup_key=dedup_key,
            )

        main_ok, summary_ok = await asyncio.gather(_send_main(), _send_summary())

        if prewarm_task is not None:
            await prewarm_task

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
