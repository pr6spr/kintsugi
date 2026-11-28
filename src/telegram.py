from __future__ import annotations

import asyncio
import html
import logging
import time
from typing import Any
from urllib.parse import urlparse
import httpx
from pydantic import SecretStr

from src.clients.wallet_tracker import TrackedClusterPresence, TrackedWalletChecker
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


def format_verified_recency(verified_at_ts: float, now_ts: float | None = None) -> str:
    if verified_at_ts <= 0.0:
        return "verified"
    now = now_ts if now_ts is not None else time.time()
    delta = max(0.0, now - verified_at_ts)
    if delta < 90.0:
        return f"{int(round(delta))}s ago"
    return f"{format_duration_minutes(delta / 60.0)} ago"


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


def _hopper_prefixes_for_chain(chain: str) -> tuple[str, str, str]:
    c = (chain or "solana").strip().lower()
    if c == "robinhood":
        return ("scr_", "scbr_50_", "scpr_1_")
    return ("sc_", "scb_50_", "scp_1_")


def hopper_inline_links_html(
    mint: str,
    bot_username: str = "iradei_bot",
    chain: str = "solana",
    include_quick_buy: bool = True,
) -> str:
    p_open, p_usd, p_pct = _hopper_prefixes_for_chain(chain)
    open_url = hopper_deep_link(mint, bot_username, prefix=p_open)
    if open_url is None:
        return ""
    parts = [f'<a href="{html.escape(open_url, quote=True)}">⚡ Open in Raijin</a>']
    if include_quick_buy:
        usd50_url = hopper_deep_link(mint, bot_username, prefix=p_usd)
        if usd50_url is not None:
            parts.append(f'<a href="{html.escape(usd50_url, quote=True)}">⚡ $50</a>')
        pct1_url = hopper_deep_link(mint, bot_username, prefix=p_pct)
        if pct1_url is not None:
            parts.append(f'<a href="{html.escape(pct1_url, quote=True)}">⚡ 1%</a>')
    return " · ".join(parts)


def _format_footer_links(
    mint_escaped: str,
    raw_mint: str,
    include_pump_fun: bool = False,
    hopper_bot: str = "",
    chain: str = "solana",
    include_quick_buy: bool = True,
) -> str:
    c = (chain or "solana").strip().lower()
    if c == "robinhood":
        links = [f'<a href="https://dexscreener.com/robinhood/{mint_escaped}">DexScreener</a>']
    else:
        links = [f'<a href="https://gmgn.ai/sol/token/{mint_escaped}">GMGN</a>']
        if include_pump_fun:
            links.append(f'<a href="https://pump.fun/coin/{mint_escaped}">Pump.fun</a>')
    if hopper_bot:
        raijin_html = hopper_inline_links_html(
            raw_mint, hopper_bot, chain=c, include_quick_buy=include_quick_buy
        )
        if raijin_html:
            links.append(raijin_html)
    return " · ".join(links)


def build_pump_verified_info_html(
    snap: TokenSnapshot,
    verified_at_ts: float,
    pump_ath_mcap: float,
    age_minutes: float,
    now_ts: float | None = None,
    cluster_html: str | None = None,
    hopper_bot: str = "",
) -> str:
    sym = html.escape(snap.symbol or "UNKNOWN")
    name = html.escape(snap.name or "")
    mint = html.escape(snap.mint)
    age_str = format_duration_minutes(age_minutes)
    recency = format_verified_recency(verified_at_ts, now_ts)
    ath_part = f"Pump ATH: ${pump_ath_mcap:,.0f} · " if pump_ath_mcap > 0.0 else ""
    buyers_5m = max(snap.num_organic_buyers_5m, snap.num_net_buyers_5m)
    skew_str = (
        f" ({snap.buy_skew_5m * 100.0:.0f}% buy)"
        if (snap.buy_vol_5m + snap.sell_vol_5m) > 0.0
        else ""
    )
    header = f"<b>✅ KINTSUGI · [NEW PUMP VERIFIED] ${sym}</b>"
    if name:
        header = f"{header} ({name})"
    lines = [
        header,
        f"<b>Status:</b> Fresh Checkmark Detected ({recency})",
    ]
    if cluster_html:
        lines.append(cluster_html)
    lines.extend(
        [
            "",
            f"<b>MCap:</b> ${snap.mcap:,.0f} <i>({ath_part}Liq: ${snap.liquidity:,.0f})</i>",
            (
                f"<b>Age:</b> {age_str} | "
                f"<b>5m Flow:</b> ${snap.buy_vol_5m:,.0f} buy / ${snap.sell_vol_5m:,.0f} sell{skew_str} | "
                f"<b>Buyers:</b> {buyers_5m}"
            ),
            (
                f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
                f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}"
                + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
            ),
            "",
            f"<code>{mint}</code>",
            _format_footer_links(
                mint, snap.mint, include_pump_fun=True, hopper_bot=hopper_bot
            ),
        ]
    )
    return "\n".join(lines)


def build_pump_verified_info_brief_html(
    snap: TokenSnapshot,
    verified_at_ts: float,
    pump_ath_mcap: float,
    now_ts: float | None = None,
    cluster_html: str | None = None,
) -> str:
    sym = html.escape(snap.symbol or "UNKNOWN")
    name = html.escape(snap.name or "")
    mint = html.escape(snap.mint)
    recency = format_verified_recency(verified_at_ts, now_ts)
    ath_part = f" | <b>ATH:</b> ${pump_ath_mcap:,.0f}" if pump_ath_mcap > 0.0 else ""
    header = f"<b>✅ KINTSUGI · [NEW PUMP VERIFIED] ${sym}</b>"
    if name:
        header = f"{header} ({name})"
    lines = [
        header,
        f"<b>Info:</b> Raw Checkmark ({recency}) | <b>MCap:</b> ${snap.mcap:,.0f}{ath_part}",
    ]
    if cluster_html:
        lines.append(cluster_html)
    lines.extend(["", f"<code>{mint}</code>"])
    return "\n".join(lines)


def hopper_reply_markup(
    mint: str,
    bot_username: str = "iradei_bot",
    chain: str = "solana",
    include_quick_buy: bool = True,
) -> dict[str, Any] | None:
    p_open, p_usd, p_pct = _hopper_prefixes_for_chain(chain)
    open_url = hopper_deep_link(mint, bot_username, prefix=p_open)
    if open_url is None:
        return None
    row: list[dict[str, str]] = [{"text": "⚡ Open in Raijin", "url": open_url}]
    if include_quick_buy:
        usd50_url = hopper_deep_link(mint, bot_username, prefix=p_usd)
        if usd50_url is not None:
            row.append({"text": "⚡ $50", "url": usd50_url})
        pct1_url = hopper_deep_link(mint, bot_username, prefix=p_pct)
        if pct1_url is not None:
            row.append({"text": "⚡ 1%", "url": pct1_url})
    return {"inline_keyboard": [row]}


def _with_cluster_banner(lines: list[str], cluster_html: str | None) -> str:
    if cluster_html:
        out = list(lines[:2]) + [cluster_html] + list(lines[2:])
        return "\n".join(out)
    return "\n".join(lines)


def _format_alpha_wallet_line(
    label: str, summaries: list[str]
) -> str | None:
    """
    Renders per-wallet win-rate summary chips into one compact HTML line, wrapping
    each truncated wallet tag (`ACT2..TwBb`) in `<code>` while keeping all stats
    HTML-escaped and safe against scanner bot false triggers.
    """
    chips: list[str] = []
    for raw in summaries or []:
        text = (raw or "").strip()
        if not text:
            continue
        if text.startswith("+") and text.endswith("more"):
            chips.append(f"<i>({html.escape(text)})</i>")
            continue
        if " " in text:
            head, rest = text.split(" ", 1)
            chips.append(f"<code>{html.escape(head)}</code> {html.escape(rest)}")
        else:
            chips.append(f"<code>{html.escape(text)}</code>")
    if not chips:
        return None
    return f"<b>{html.escape(label)}:</b> {' · '.join(chips)}"


def build_alpha_convergence_html(
    wc: WatchedCandidate,
    snap: TokenSnapshot,
    score: RevivalScoreBreakdown,
    cluster_html: str | None = None,
    hopper_bot: str = "",
) -> str:
    sym = html.escape(snap.symbol or wc.symbol or "UNKNOWN")
    name = html.escape(snap.name or wc.name or "")
    mint = html.escape(wc.mint)
    age_str = format_duration_minutes(wc.age_minutes)
    alpha_cnt = max(2, int(wc.alpha_wallet_hits or 0))
    sol_part = (
        f" · {wc.alpha_sol_spent:.2f} SOL spent" if wc.alpha_sol_spent > 0.0 else ""
    )
    header = f"<b>🧠 KINTSUGI · [ALPHA CONVERGENCE] ${sym}</b>"
    if name:
        header = f"{header} ({name})"
    lines = [
        header,
        f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Alpha:</b> {alpha_cnt} Wallets{sol_part} · {age_str}",
    ]
    wallet_wr_line = _format_alpha_wallet_line("Wallets", wc.alpha_wallet_summaries)
    if wallet_wr_line:
        lines.append(wallet_wr_line)
    lines.extend(
        [
            "",
            f"<b>MCap:</b> ${snap.mcap:,.0f} <i>(Liq: ${snap.liquidity:,.0f})</i>",
            (
                f"<b>5m Flow:</b> ${snap.buy_vol_5m:,.0f} buy / ${snap.sell_vol_5m:,.0f} sell "
                f"({snap.buy_skew_5m * 100.0:.0f}% buy) | <b>5m:</b> {snap.price_change_5m:+.1f}%"
            ),
            (
                f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
                f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}"
                + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
            ),
            "",
            f"<code>{mint}</code>",
            _format_footer_links(mint, wc.mint, hopper_bot=hopper_bot),
        ]
    )
    return _with_cluster_banner(lines, cluster_html)


def build_dump_warning_html(
    mint: str,
    symbol: str,
    dumped_wallets: int,
    total_wallets: int,
    combined_drop_pct: float,
    call_mcap_usd: float,
    now_mcap_usd: float = 0.0,
    elapsed_sec: float = 0.0,
    setup_type: str = "",
    truncate_ca: bool = False,
    hopper_bot: str = "",
) -> str:
    sym = html.escape(symbol or (mint[:6] if mint else "UNKNOWN"))
    mint_escaped = html.escape(mint)
    ca_display = (
        f"{mint[:6]}...{mint[-4:]}"
        if (truncate_ca and len(mint) >= 12)
        else mint
    )
    if call_mcap_usd > 0.0 and now_mcap_usd > 0.0:
        x_now = now_mcap_usd / call_mcap_usd
        mcap_line = (
            f"<b>MCap:</b> ${call_mcap_usd:,.0f} → ${now_mcap_usd:,.0f} ({x_now:.2f}x)"
        )
    elif call_mcap_usd > 0.0:
        mcap_line = f"<b>Call MCap:</b> ${call_mcap_usd:,.0f}"
    else:
        mcap_line = "<b>MCap:</b> unavailable"

    meta_parts: list[str] = []
    if elapsed_sec > 0.0:
        elapsed_str = (
            f"{int(round(elapsed_sec))}s"
            if elapsed_sec < 90.0
            else format_duration_minutes(elapsed_sec / 60.0)
        )
        meta_parts.append(f"<b>Elapsed:</b> {elapsed_str} post-call")
    if setup_type:
        meta_parts.append(f"<b>Lane:</b> {html.escape(setup_type)}")

    lines = [
        f"<b>🚨 KINTSUGI · [DUMP WARNING] ${sym}</b>",
        (
            f"<b>Ignition Exit:</b> {dumped_wallets}/{total_wallets} wallets dumped "
            f"({combined_drop_pct:.0f}% ignition holdings unloaded)"
        ),
        "",
        mcap_line,
    ]
    if meta_parts:
        lines.append(" | ".join(meta_parts))
    lines.extend(
        [
            "",
            f"<code>{html.escape(ca_display)}</code>",
            _format_footer_links(
                mint_escaped,
                mint,
                hopper_bot=hopper_bot,
                include_quick_buy=False,
            ),
        ]
    )
    return "\n".join(lines)


def build_alert_html(
    wc: WatchedCandidate,
    snap: TokenSnapshot,
    score: RevivalScoreBreakdown,
    cluster_html: str | None = None,
    hopper_bot: str = "",
    evm_audit_html: str | None = None,
) -> str:
    if score.label == "ALPHA CONVERGENCE":
        return build_alpha_convergence_html(
            wc,
            snap,
            score,
            cluster_html=cluster_html,
            hopper_bot=hopper_bot,
        )

    sym = html.escape(snap.symbol or wc.symbol or "UNKNOWN")
    name = html.escape(snap.name or wc.name or "")
    mint = html.escape(wc.mint)
    chain = (wc.chain or "solana").strip().lower()
    is_hood = chain == "robinhood"
    brand_icon = "🪶" if is_hood else "🏺"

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
        ]
        stealth_alpha_line = _format_alpha_wallet_line(
            "Alpha Wallets", wc.alpha_wallet_summaries
        )
        if stealth_alpha_line:
            lines.append(stealth_alpha_line)
        lines.extend(
            [
                "",
                f"<code>{mint}</code>",
                _format_footer_links(mint, wc.mint, hopper_bot=hopper_bot),
            ]
        )
        return _with_cluster_banner(lines, cluster_html)

    if score.label == "PUMP VERIFIED":
        now_t = time.time()
        is_fresh = (
            wc.pump_verified_at_ts > 0.0 and (now_t - wc.pump_verified_at_ts) <= 3600.0
        )
        ver_tag = (
            f"Fresh Checkmark ({format_verified_recency(wc.pump_verified_at_ts, now_t)})"
            if is_fresh
            else "Verified Sleeper"
        )
        ath_part = (
            f" · Pump ATH: ${wc.pump_ath_mcap:,.0f}" if wc.pump_ath_mcap > 0.0 else ""
        )
        buyers_5m = max(
            snap.num_organic_buyers_5m, wc.tape_unique_buyers, snap.num_net_buyers_5m
        )
        lines = [
            f"<b>✅ KINTSUGI · [PUMP VERIFIED] ${sym}</b> ({name})",
            f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> {ver_tag} · {age_str}",
            "",
            (
                f"<b>MCap:</b> ${snap.mcap:,.0f} "
                f"<i>(watch base: ${wc.entry_mcap:,.0f}{ath_part} · Liq: ${snap.liquidity:,.0f})</i>"
            ),
            (
                f"<b>5m Flow:</b> ${snap.buy_vol_5m:,.0f} buy / ${snap.sell_vol_5m:,.0f} sell "
                f"({skew_pct:.0f}% buy) | <b>Buyers:</b> {buyers_5m} | <b>5m:</b> {snap.price_change_5m:+.1f}%"
            ),
            (
                f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
                f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}"
                + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
            ),
            "",
            f"<code>{mint}</code>",
            _format_footer_links(
                mint, wc.mint, include_pump_fun=True, hopper_bot=hopper_bot
            ),
        ]
        return _with_cluster_banner(lines, cluster_html)

    if score.label in ("COILED BREAKOUT", "HOOD COILED"):
        cohort = (
            f"Robinhood L2 ({wc.quote_symbol or 'AMM'})"
            if is_hood
            else ("Graduated Floor" if snap.is_graduated_amm else "Curve Base")
        )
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
        audit_line = evm_audit_html or (
            f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
            f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}{holder_delta_str}"
            + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
        )
        lines = [
            f"<b>{brand_icon} KINTSUGI · [{html.escape(score.label)}] ${sym}</b> ({name})",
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
            audit_line,
        ]
        coiled_badges: list[str] = []
        if wc.alpha_wallet_hits > 0:
            coiled_badges.append(f"🧠 {wc.alpha_wallet_hits} Alpha Wallet(s)")
        if wc.paid_cto_fresh:
            coiled_badges.append("🏛️ Fresh Paid CTO")
        if coiled_badges:
            lines.append(f"<b>Edge Signals:</b> {' · '.join(coiled_badges)}")
        coiled_alpha_line = _format_alpha_wallet_line(
            "Alpha Wallets", wc.alpha_wallet_summaries
        )
        if coiled_alpha_line:
            lines.append(coiled_alpha_line)
        lines.extend(
            [
                "",
                f"<code>{mint}</code>",
                _format_footer_links(mint, wc.mint, hopper_bot=hopper_bot, chain=chain),
            ]
        )
        return _with_cluster_banner(lines, cluster_html)

    flatline_str = format_duration_minutes(wc.silence_minutes)
    age_cohort = "Same-Day Lore" if wc.age_minutes < 1440.0 else "Dormant OG"
    if is_hood:
        age_cohort = f"Robinhood {age_cohort}"
    elif wc.og_rank is not None:
        age_cohort = f"{age_cohort} · OG #{wc.og_rank}"

    buyers = max(snap.num_organic_buyers_5m, wc.tape_unique_buyers)
    mcap_line = (
        f"<b>MCap:</b> ${snap.mcap:,.0f} <i>(entry watch: ${wc.entry_mcap:,.0f} · Liq: ${snap.liquidity:,.0f})</i>"
        if is_hood
        else f"<b>MCap:</b> ${snap.mcap:,.0f} <i>(entry watch: ${wc.entry_mcap:,.0f})</i>"
    )
    revival_audit = evm_audit_html or (
        f"<b>Audit:</b> Dev {snap.dev_balance_pct:.1f}% | "
        f"TopHolders {snap.top_holders_pct:.1f}% | Holders {snap.holder_count}"
        + (f" | DevMints {snap.dev_mints}" if snap.dev_mints > 0 else "")
    )

    lines = [
        f"<b>{brand_icon} KINTSUGI · [{html.escape(score.label)}] ${sym}</b> ({name})",
        f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> {age_cohort}",
        "",
        mcap_line,
        f"<b>Age:</b> {age_str} | <b>Prior Flatline:</b> {flatline_str}",
        (
            f"<b>5m Flow:</b> ${snap.buy_vol_5m:,.0f} buy / ${snap.sell_vol_5m:,.0f} sell "
            f"({skew_pct:.0f}% buy) | <b>Buyers:</b> {buyers} | <b>5m:</b> {snap.price_change_5m:+.1f}%"
        ),
        revival_audit,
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

    badges: list[str] = []
    if wc.alpha_wallet_hits > 0:
        badges.append(f"🧠 {wc.alpha_wallet_hits} Alpha Wallet(s)")
    if wc.paid_cto_fresh:
        badges.append("🏛️ Fresh Paid CTO")
    if badges:
        lines.append(f"<b>Edge Signals:</b> {' · '.join(badges)}")
    revival_alpha_line = _format_alpha_wallet_line(
        "Alpha Wallets", wc.alpha_wallet_summaries
    )
    if revival_alpha_line:
        lines.append(revival_alpha_line)

    lines.extend(
        [
            "",
            f"<code>{mint}</code>",
            _format_footer_links(mint, wc.mint, hopper_bot=hopper_bot, chain=chain),
        ]
    )
    return _with_cluster_banner(lines, cluster_html)


def build_summary_brief_html(
    wc: WatchedCandidate,
    snap: TokenSnapshot,
    score: RevivalScoreBreakdown,
    cluster_html: str | None = None,
) -> str:
    sym = html.escape(snap.symbol or wc.symbol or "UNKNOWN")
    name = html.escape(snap.name or wc.name or "")
    mint = html.escape(wc.mint)

    if score.label == "ALPHA CONVERGENCE":
        alpha_cnt = max(2, int(wc.alpha_wallet_hits or 0))
        age_cohort = f"{alpha_cnt} Alpha Wallets · {format_duration_minutes(wc.age_minutes)}"
    elif score.label == "PUMP VERIFIED":
        now_t = time.time()
        is_fresh = (
            wc.pump_verified_at_ts > 0.0 and (now_t - wc.pump_verified_at_ts) <= 3600.0
        )
        age_cohort = (
            f"Fresh Checkmark ({format_verified_recency(wc.pump_verified_at_ts, now_t)})"
            if is_fresh
            else f"Verified Sleeper · {format_duration_minutes(wc.age_minutes)}"
        )
    elif score.label in ("COILED BREAKOUT", "STEALTH ACCUMULATION"):
        age_cohort = "Graduated Floor" if snap.is_graduated_amm else "Curve Base"
    else:
        age_cohort = "Same-Day Lore" if wc.age_minutes < 1440.0 else "Dormant OG"
        if wc.og_rank is not None:
            age_cohort = f"{age_cohort} · OG #{wc.og_rank}"

    if score.label == "ALPHA CONVERGENCE":
        icon = "🧠"
    elif score.label == "PUMP VERIFIED":
        icon = "✅"
    elif score.label == "STEALTH ACCUMULATION":
        icon = "🧲"
    else:
        icon = "🏺"
    header = f"<b>{icon} KINTSUGI · [{html.escape(score.label)}] ${sym}</b>"
    if name:
        header = f"{header} ({name})"

    lines = [
        header,
        f"<b>Score:</b> {score.total_score:.0f}/100 | <b>Type:</b> {age_cohort}",
        "",
        f"<code>{mint}</code>",
    ]
    return _with_cluster_banner(lines, cluster_html)


class TelegramNotifier:
    SEND_TIMEOUT = httpx.Timeout(connect=6.0, read=25.0, write=10.0, pool=6.0)
    DEDUP_TTL_SECONDS = 600.0

    def __init__(
        self,
        bot_token: SecretStr,
        chat_id: str,
        summary_chat_id: str = "",
        bridge_chat_id: str = "",
        alpha_bridge_chat_id: str = "",
        hopper_bot_username: str = "iradei_bot",
        prewarm_url: str = "",
        prewarm_token: SecretStr | None = None,
        prewarm_enriched: bool = False,
        dry_run: bool = False,
        http_client: httpx.AsyncClient | None = None,
        wallet_tracker: TrackedWalletChecker | None = None,
    ) -> None:
        self._token = bot_token
        self._chat_id = chat_id.strip()
        self._bridge_chat_id = bridge_chat_id.strip()
        self._alpha_bridge_chat_id = alpha_bridge_chat_id.strip()
        self._summary_chat_id = summary_chat_id.strip()
        self._hopper_bot = hopper_bot_username.strip().lstrip("@")
        self._prewarm_url = self._validated_loopback_url(prewarm_url)
        self._prewarm_token = prewarm_token or SecretStr("")
        self._prewarm_enriched = bool(prewarm_enriched)
        self._dry_run = dry_run
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=self.SEND_TIMEOUT,
            limits=httpx.Limits(max_connections=6, max_keepalive_connections=4),
        )
        self._wallet_tracker = wallet_tracker
        self._sent_dedup: dict[tuple[str, str], float] = {}

    async def _resolve_cluster_banners(
        self, mint: str, snap: TokenSnapshot
    ) -> tuple[str | None, str | None]:
        if self._wallet_tracker is None:
            return None, None
        try:
            presence: TrackedClusterPresence = await self._wallet_tracker.check_mint(
                mint, snap
            )
            if not presence.is_present:
                return None, None
            return (
                presence.format_telegram_html(brief=False),
                presence.format_telegram_html(brief=True),
            )
        except Exception as exc:
            logger.debug("Wallet tracker check failed safely: %s", type(exc).__name__)
            return None, None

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

    async def _prewarm_raijin(
        self,
        mint: str,
        *,
        chain: str = "solana",
        symbol: str = "",
        mcap_usd: float = 0.0,
        liquidity_usd: float = 0.0,
        price_usd: float = 0.0,
        mint_clean: bool = True,
        sybil_passed: bool = True,
        engine_tags: list[str] | None = None,
        ignition_wallets: list[str] | None = None,
        alpha_wallet_hits: int = 0,
        setup_type: str = "revival",
        quality_score: float = 0.0,
        extension_risk: float = 0.0,
        suggested_size_mult: float = 1.0,
        pool_address: str = "",
    ) -> None:
        if not self._prewarm_url or self._dry_run:
            return
        headers = {"content-type": "application/json"}
        secret = self._prewarm_token.get_secret_value().strip()
        if secret:
            headers["authorization"] = f"Bearer {secret}"
        payload: dict[str, Any] = {
            "chain": (chain or "solana").strip().lower(),
            "mint": mint,
            "symbol": symbol.strip(),
            "mcap_usd": max(0.0, float(mcap_usd or 0.0)),
            "liquidity_usd": max(0.0, float(liquidity_usd or 0.0)),
            "price_usd": max(0.0, float(price_usd or 0.0)),
            "mint_clean": bool(mint_clean),
            "sybil_passed": bool(sybil_passed),
            "engine_tags": engine_tags or ["KINTSUGI"],
        }
        if self._prewarm_enriched:
            clean_wallets = [w.strip() for w in (ignition_wallets or []) if w and w.strip()][:5]
            if clean_wallets:
                payload["ignition_wallets"] = clean_wallets
            if alpha_wallet_hits > 0:
                payload["alpha_wallet_hits"] = int(alpha_wallet_hits)
            if setup_type:
                payload["setup_type"] = setup_type.strip().lower()
            if quality_score > 0.0:
                payload["quality_score"] = round(float(quality_score), 2)
            if extension_risk > 0.0:
                payload["extension_risk"] = round(float(extension_risk), 2)
            if suggested_size_mult > 0.0:
                payload["suggested_size_mult"] = round(float(suggested_size_mult), 3)
            clean_pool = (pool_address or "").strip()
            if clean_pool:
                payload["pool_address"] = clean_pool
        try:
            await self._client.post(
                self._prewarm_url,
                json=payload,
                headers=headers,
                timeout=1.5,
            )
        except Exception:
            # Never block or fail scanner alerts when Raijin is restarting or offline.
            return

    @property
    def bridge_enabled(self) -> bool:
        return bool(self._bridge_chat_id and self._bridge_chat_id != self._chat_id)

    @property
    def alpha_bridge_enabled(self) -> bool:
        return bool(self._alpha_bridge_chat_id)

    @property
    def summary_enabled(self) -> bool:
        return bool(
            self._summary_chat_id
            and self._summary_chat_id not in (self._chat_id, self._bridge_chat_id)
        )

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
        evm_audit_html: str | None = None,
    ) -> bool:
        chain = (wc.chain or "solana").strip().lower()
        cluster_full, cluster_brief = (
            await self._resolve_cluster_banners(wc.mint, snap)
            if chain == "solana"
            else (None, None)
        )
        msg_html = build_alert_html(
            wc,
            snap,
            score,
            cluster_html=cluster_full,
            evm_audit_html=evm_audit_html,
        )
        markup = hopper_reply_markup(wc.mint, self._hopper_bot, chain=chain)

        if self._dry_run:
            logger.info(
                "[DRY-RUN ALERT] [%s] %s (%s) | MC=$%.0f | Score=%.1f | Flatline=%s",
                chain,
                snap.symbol,
                wc.mint,
                snap.mcap,
                score.total_score,
                format_duration_minutes(wc.silence_minutes),
            )
            return True

        token_val = self._token.get_secret_value()
        if not token_val or (
            not self._chat_id
            and not self._bridge_chat_id
            and not self._alpha_bridge_chat_id
            and not self._summary_chat_id
        ):
            logger.warning("Telegram credentials missing; logging alert locally only")
            logger.info("ALERT: %s (%s) MC=$%.0f Score=%.1f", snap.symbol, wc.mint, snap.mcap, score.total_score)
            return True

        is_alpha_alert = "alpha" in (score.label or "").lower()
        route_to_alpha_bridge = is_alpha_alert and self.alpha_bridge_enabled

        dedup_key = f"{chain}:{score.label}:{wc.mint}"
        prewarm_task: asyncio.Task[None] | None = None
        if self._prewarm_url:
            mint_clean_flag = (
                ("Active ⚠️" not in evm_audit_html)
                if (chain != "solana" and evm_audit_html)
                else bool(snap.mint_authority_disabled and snap.freeze_authority_disabled)
            )
            setup_label_low = (score.label or "").lower()
            inferred_setup = (
                "alpha_convergence"
                if "alpha" in setup_label_low
                else (
                    "coiled_breakout"
                    if "coiled" in setup_label_low
                    else ("stealth_accum" if "stealth" in setup_label_low else "revival")
                )
            )
            suggested_mult = (
                0.4
                if inferred_setup in ("coiled_breakout", "alpha_convergence")
                else (1.0 if snap.mcap <= 9000.0 else (0.5 if snap.mcap <= 14500.0 else 0.35))
            )
            pool_addr = wc.pool_address or snap.graduated_pool or snap.first_pool_id or ""
            qual_val = getattr(score, "quality_score", 0.0) or score.total_score
            ext_val = getattr(score, "extension_risk", 0.0)
            prewarm_task = asyncio.create_task(
                self._prewarm_raijin(
                    wc.mint,
                    chain=chain,
                    symbol=snap.symbol or wc.symbol or "",
                    mcap_usd=snap.mcap,
                    liquidity_usd=snap.liquidity,
                    price_usd=snap.usd_price,
                    mint_clean=mint_clean_flag,
                    sybil_passed=cluster_full is None,
                    engine_tags=["KINTSUGI", score.label],
                    ignition_wallets=list(wc.ignition_wallets) if wc.ignition_wallets else None,
                    alpha_wallet_hits=wc.alpha_wallet_hits,
                    setup_type=inferred_setup,
                    quality_score=qual_val,
                    extension_risk=ext_val,
                    suggested_size_mult=suggested_mult,
                    pool_address=pool_addr,
                )
            )

        async def _send_main() -> bool:
            if route_to_alpha_bridge:
                alpha_html = build_alert_html(
                    wc,
                    snap,
                    score,
                    cluster_html=cluster_full,
                    hopper_bot=self._hopper_bot,
                    evm_audit_html=evm_audit_html,
                )
                # Dedicated Alpha Convergence channel bridge (Kintsugi Alpha Feed -> Kintsugi Alpha):
                # omit inline_keyboard so Telegram auto-forwards as a non-bot post (triggering RickBot)
                # and never fall back to the main VENERABLE! channel/group.
                return await self._post_message(
                    chat_id=self._alpha_bridge_chat_id,
                    text=alpha_html,
                    parse_mode="HTML",
                    reply_markup=None,
                    dedup_key=dedup_key,
                )
            if self.bridge_enabled:
                bridged_html = build_alert_html(
                    wc,
                    snap,
                    score,
                    cluster_html=cluster_full,
                    hopper_bot=self._hopper_bot,
                    evm_audit_html=evm_audit_html,
                )
                # Route the full alert card via the linked broadcast channel with
                # reply_markup=None so Telegram auto-forwards a single non-bot message
                # into the discussion supergroup (VENERABLE!) and triggers TokenScan.
                bridge_ok = await self._post_message(
                    chat_id=self._bridge_chat_id,
                    text=bridged_html,
                    parse_mode="HTML",
                    reply_markup=None,
                    dedup_key=dedup_key,
                )
                if bridge_ok or not self._chat_id:
                    return bridge_ok
                logger.warning(
                    "Channel bridge delivery failed for %s; falling back to direct main chat",
                    wc.mint,
                )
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
            if route_to_alpha_bridge or not self.summary_enabled:
                return False
            brief_html = build_summary_brief_html(
                wc, snap, score, cluster_html=cluster_brief
            )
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
                wc.mint,
                snap.mcap,
                score.total_score,
                main_ok,
                summary_ok if self.summary_enabled else "off",
            )

        return main_ok or summary_ok

    async def send_pump_verified_info(
        self,
        snap: TokenSnapshot,
        verified_at_ts: float,
        pump_ath_mcap: float,
        age_minutes: float,
        now_ts: float | None = None,
    ) -> bool:
        """
        Dispatches Stage 1 raw Pump.fun checkmark info card (`[NEW PUMP VERIFIED]`).
        Isolated from `alert_call_log` so Kintsugi Paper never auto-buys 0-buyer info pings.
        """
        cluster_full, cluster_brief = await self._resolve_cluster_banners(snap.mint, snap)
        msg_html = build_pump_verified_info_html(
            snap=snap,
            verified_at_ts=verified_at_ts,
            pump_ath_mcap=pump_ath_mcap,
            age_minutes=age_minutes,
            now_ts=now_ts,
            cluster_html=cluster_full,
        )
        markup = hopper_reply_markup(snap.mint, self._hopper_bot)

        if self._dry_run:
            logger.info(
                "[DRY-RUN VERIFIED INFO] %s (%s) | MC=$%.0f | ATH=$%.0f",
                snap.symbol,
                snap.mint,
                snap.mcap,
                pump_ath_mcap,
            )
            return True

        token_val = self._token.get_secret_value()
        if not token_val or (
            not self._chat_id and not self._bridge_chat_id and not self._summary_chat_id
        ):
            logger.info(
                "VERIFIED INFO (local): %s (%s) MC=$%.0f",
                snap.symbol,
                snap.mint,
                snap.mcap,
            )
            return True

        dedup_key = f"NEW_PUMP_VERIFIED:{snap.mint}"
        prewarm_task: asyncio.Task[None] | None = None
        if self._prewarm_url:
            prewarm_task = asyncio.create_task(
                self._prewarm_raijin(
                    snap.mint,
                    symbol=snap.symbol or "",
                    mcap_usd=snap.mcap,
                    liquidity_usd=snap.liquidity,
                    price_usd=snap.usd_price,
                    mint_clean=bool(
                        snap.mint_authority_disabled and snap.freeze_authority_disabled
                    ),
                    sybil_passed=cluster_full is None,
                    engine_tags=["KINTSUGI", "NEW PUMP VERIFIED"],
                )
            )

        async def _send_main() -> bool:
            if self.bridge_enabled:
                bridged_html = build_pump_verified_info_html(
                    snap=snap,
                    verified_at_ts=verified_at_ts,
                    pump_ath_mcap=pump_ath_mcap,
                    age_minutes=age_minutes,
                    now_ts=now_ts,
                    cluster_html=cluster_full,
                    hopper_bot=self._hopper_bot,
                )
                bridge_ok = await self._post_message(
                    chat_id=self._bridge_chat_id,
                    text=bridged_html,
                    parse_mode="HTML",
                    reply_markup=None,
                    dedup_key=dedup_key,
                )
                if bridge_ok or not self._chat_id:
                    return bridge_ok
                logger.warning(
                    "Channel bridge delivery failed for verified %s; falling back to direct main chat",
                    snap.mint,
                )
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
            if not self.summary_enabled:
                return False
            brief_html = build_pump_verified_info_brief_html(
                snap=snap,
                verified_at_ts=verified_at_ts,
                pump_ath_mcap=pump_ath_mcap,
                now_ts=now_ts,
                cluster_html=cluster_brief,
            )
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
                "DISPATCHED VERIFIED INFO: %s (%s) | MC=$%.0f | ATH=$%.0f | main=%s | summary=%s",
                snap.symbol,
                snap.mint,
                snap.mcap,
                pump_ath_mcap,
                main_ok,
                summary_ok if self.summary_enabled else "off",
            )
        return main_ok or summary_ok

    async def send_dump_warning(
        self,
        mint: str,
        symbol: str,
        dumped_wallets: int,
        total_wallets: int,
        combined_drop_pct: float,
        call_mcap_usd: float,
        now_mcap_usd: float = 0.0,
        elapsed_sec: float = 0.0,
        setup_type: str = "",
    ) -> bool:
        """
        Dispatches a one-shot post-call `🚨 KINTSUGI · [DUMP WARNING]` alert.
        When routed via the `Kintsugi Feed → VENERABLE!` channel bridge, uses a
        truncated CA (`mint[:6]...mint[-4:]`) in visible text so TokenScan isn't
        re-triggered, while keeping clickable GMGN + Raijin links intact.
        """
        if self._dry_run:
            logger.info(
                "[DRY-RUN DUMP WARNING] %s (%s) | dumped=%d/%d (%.0f%%) | call_mc=$%.0f -> now_mc=$%.0f",
                symbol,
                mint,
                dumped_wallets,
                total_wallets,
                combined_drop_pct,
                call_mcap_usd,
                now_mcap_usd,
            )
            return True

        token_val = self._token.get_secret_value()
        if not token_val or (
            not self._bridge_chat_id and not self._alpha_bridge_chat_id and not self._chat_id
        ):
            logger.info(
                "DUMP WARNING (local): %s (%s) | dumped=%d/%d (%.0f%%) | call_mc=$%.0f -> now_mc=$%.0f",
                symbol,
                mint,
                dumped_wallets,
                total_wallets,
                combined_drop_pct,
                call_mcap_usd,
                now_mcap_usd,
            )
            return True

        dedup_key = f"DUMP_WARNING:{mint}"
        is_alpha_dump = (setup_type or "").strip().lower() == "alpha_convergence"
        if is_alpha_dump and self.alpha_bridge_enabled:
            alpha_dump_html = build_dump_warning_html(
                mint=mint,
                symbol=symbol,
                dumped_wallets=dumped_wallets,
                total_wallets=total_wallets,
                combined_drop_pct=combined_drop_pct,
                call_mcap_usd=call_mcap_usd,
                now_mcap_usd=now_mcap_usd,
                elapsed_sec=elapsed_sec,
                setup_type=setup_type,
                truncate_ca=True,
                hopper_bot=self._hopper_bot,
            )
            ok = await self._post_message(
                chat_id=self._alpha_bridge_chat_id,
                text=alpha_dump_html,
                parse_mode="HTML",
                reply_markup=None,
                dedup_key=dedup_key,
            )
            if ok:
                logger.info(
                    "DISPATCHED DUMP WARNING (alpha bridge): %s (%s) | dumped=%d/%d (%.0f%%) | call_mc=$%.0f -> now_mc=$%.0f",
                    symbol,
                    mint,
                    dumped_wallets,
                    total_wallets,
                    combined_drop_pct,
                    call_mcap_usd,
                    now_mcap_usd,
                )
            return ok

        ok = False
        if self.bridge_enabled:
            bridged_html = build_dump_warning_html(
                mint=mint,
                symbol=symbol,
                dumped_wallets=dumped_wallets,
                total_wallets=total_wallets,
                combined_drop_pct=combined_drop_pct,
                call_mcap_usd=call_mcap_usd,
                now_mcap_usd=now_mcap_usd,
                elapsed_sec=elapsed_sec,
                setup_type=setup_type,
                truncate_ca=True,
                hopper_bot=self._hopper_bot,
            )
            ok = await self._post_message(
                chat_id=self._bridge_chat_id,
                text=bridged_html,
                parse_mode="HTML",
                reply_markup=None,
                dedup_key=dedup_key,
            )
            if not ok and self._chat_id:
                logger.warning(
                    "Channel bridge delivery failed for dump warning %s; falling back to direct chat",
                    mint,
                )

        if not ok and self._chat_id:
            direct_html = build_dump_warning_html(
                mint=mint,
                symbol=symbol,
                dumped_wallets=dumped_wallets,
                total_wallets=total_wallets,
                combined_drop_pct=combined_drop_pct,
                call_mcap_usd=call_mcap_usd,
                now_mcap_usd=now_mcap_usd,
                elapsed_sec=elapsed_sec,
                setup_type=setup_type,
                truncate_ca=False,
                hopper_bot="",
            )
            markup = hopper_reply_markup(
                mint, self._hopper_bot, chain="solana", include_quick_buy=False
            )
            ok = await self._post_message(
                chat_id=self._chat_id,
                text=direct_html,
                parse_mode="HTML",
                reply_markup=markup,
                dedup_key=dedup_key,
            )

        if ok:
            logger.info(
                "DISPATCHED DUMP WARNING: %s (%s) | dumped=%d/%d (%.0f%%) | call_mc=$%.0f -> now_mc=$%.0f",
                symbol,
                mint,
                dumped_wallets,
                total_wallets,
                combined_drop_pct,
                call_mcap_usd,
                now_mcap_usd,
            )
        return ok
