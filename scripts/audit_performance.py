#!/usr/bin/env python3
"""Production-safe, concurrency-gated performance & near-miss auditor for Kintsugi.

Security & Operational Guarantees:
- Opens SQLite strictly read-only (`mode=ro`) to avoid contending with the live daemon.
- Never prints, logs, or serializes API keys, RPC URLs, bot tokens, or `.env` values.
- Gates all network requests via `AsyncRateGate` (`JupiterClient` 0-CU batch pre-screen +
  selective capped `1m` Birdeye OHLCV fetches + `0-CU` DexScreener/GeckoTerminal fallback).
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3
from statistics import median
import subprocess
import sys
import time
from typing import Any
from zoneinfo import ZoneInfo

SCANNER_DIR = Path("/data/home/pro/kintsugi")
RELEASE_CURRENT = Path("/data/home/pro/kintsugi-release/current")
if str(SCANNER_DIR) not in sys.path:
    sys.path.insert(0, str(SCANNER_DIR))

import httpx  # noqa: E402
from src.clients.jupiter import JupiterClient  # noqa: E402
from src.config import ScannerConfig  # noqa: E402
from src.rate_limit import AsyncRateGate  # noqa: E402

TZ_LOCAL = ZoneInfo("Europe/Istanbul")
RE_ARMED = re.compile(
    r"^(\S+)\s+.*ARMED (SNIPER|STEALTH|VERIFIED) (.+?) \(([A-Za-z0-9]{8,48})\) \| mc=\$(\d+) \| score=([\d.]+)"
)
RE_SCORE_VER = re.compile(r'(?:SCORE_VERSION|score_version)\s*=\s*"([^"]+)"')


def fmt_local(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=TZ_LOCAL).strftime("%Y-%m-%d %H:%M:%S")


def fmt_hm(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=TZ_LOCAL).strftime("%H:%M:%S")


def detect_code_score_version() -> str:
    watcher_py = SCANNER_DIR / "src" / "watcher.py"
    if watcher_py.is_file():
        matches = RE_SCORE_VER.findall(watcher_py.read_text(encoding="utf-8"))
        non_legacy = [m for m in matches if m != "v2"]
        if non_legacy:
            return non_legacy[-1]
    return "v5.2"


def check_service_health(health_port: int) -> dict[str, Any]:
    active_state = "unknown"
    try:
        out = subprocess.run(
            ["systemctl", "--user", "is-active", "kintsugi.service"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        active_state = (out.stdout or out.stderr).strip() or "unknown"
    except Exception as exc:
        active_state = f"err:{type(exc).__name__}"

    release_name = "unknown"
    if RELEASE_CURRENT.exists():
        try:
            release_name = RELEASE_CURRENT.resolve().name
        except Exception:
            release_name = "unresolved"

    ready_code = 0
    try:
        with httpx.Client(timeout=3.0) as client:
            resp = client.get(f"http://127.0.0.1:{health_port}/ready")
            ready_code = resp.status_code
    except Exception:
        ready_code = 0

    return {
        "systemd_state": active_state,
        "release": release_name,
        "ready_http_status": ready_code,
    }


def get_service_start_epoch() -> float | None:
    try:
        out = subprocess.run(
            [
                "systemctl",
                "--user",
                "show",
                "kintsugi.service",
                "-p",
                "ActiveEnterTimestamp",
                "--value",
            ],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        val = (out.stdout or "").strip()
        if not val or val.lower() == "n/a":
            return None
        epoch_out = subprocess.run(
            ["date", "-d", val, "+%s"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if epoch_out.returncode == 0 and epoch_out.stdout.strip():
            return float(epoch_out.stdout.strip())
    except Exception:
        return None
    return None


def parse_armed_events(since_ts: float) -> list[dict[str, Any]]:
    since_str = datetime.fromtimestamp(since_ts, tz=TZ_LOCAL).strftime("%Y-%m-%d %H:%M:%S")
    try:
        j_out = subprocess.check_output(
            [
                "journalctl",
                "--user",
                "-u",
                "kintsugi.service",
                "-u",
                "solana-catalyst-scanner.service",
                "--since",
                since_str,
                "--no-pager",
                "-o",
                "short-iso",
            ],
            text=True,
            timeout=15,
        )
    except Exception:
        return []

    events: list[dict[str, Any]] = []
    for line in j_out.splitlines():
        m = RE_ARMED.search(line)
        if not m:
            continue
        iso_ts, kind_s, sym, pref, mc_s, sc_s = m.groups()
        try:
            arm_epoch = datetime.fromisoformat(iso_ts).timestamp()
        except Exception:
            arm_epoch = since_ts
        events.append(
            {
                "iso_ts": iso_ts,
                "armed_at": arm_epoch,
                "arm_kind": (
                    "stealth"
                    if kind_s == "STEALTH"
                    else ("verified" if kind_s == "VERIFIED" else "sniper")
                ),
                "symbol": sym,
                "prefix": pref[:8],
                "mint_hint": pref if len(pref) > 8 else "",
                "armed_mc": int(mc_s),
                "score": float(sc_s),
            }
        )
    return events


def _summarize_candle_series(
    use_candles: list[dict[str, float | int]],
    start_ts: float,
    scan_mcap: float,
    supply_est: float,
) -> dict[str, Any]:
    if not use_candles:
        return {"candles": 0}

    max_h = 0.0
    max_h_ts = 0
    max_close = 0.0
    min_low_before_peak = float("inf")
    min_low_any = float("inf")
    c_5m = None
    c_15m = None
    c_30m = None

    for c in use_candles:
        t = int(c.get("unixTime", 0))
        h = float(c.get("h") or 0.0)
        cl = float(c.get("c") or 0.0)
        lo = float(c.get("l") or 0.0)
        if h > max_h:
            max_h = h
            max_h_ts = t
        if cl > max_close:
            max_close = cl
        if 0 < lo < min_low_any:
            min_low_any = lo
        if t >= int(start_ts + 300) and c_5m is None:
            c_5m = cl
        if t >= int(start_ts + 900) and c_15m is None:
            c_15m = cl
        if t >= int(start_ts + 1800) and c_30m is None:
            c_30m = cl

    for c in use_candles:
        t = int(c.get("unixTime", 0))
        lo = float(c.get("l") or 0.0)
        if t <= max_h_ts and 0 < lo < min_low_before_peak:
            min_low_before_peak = lo

    peak_mcap = max_h * supply_est
    peak_close_mcap = max_close * supply_est
    open_first = float(use_candles[0].get("o") or 0.0)
    window_open_mcap = (open_first * supply_est) if open_first > 0 else scan_mcap
    dd_before_peak_mc = (
        (min_low_before_peak * supply_est)
        if min_low_before_peak < float("inf")
        else scan_mcap
    )
    min_any_mc = (min_low_any * supply_est) if min_low_any < float("inf") else scan_mcap

    return {
        "candles": len(use_candles),
        "window_open_mcap": window_open_mcap,
        "peak_mcap": peak_mcap,
        "peak_x": peak_mcap / max(1.0, scan_mcap),
        "peak_close_mcap": peak_close_mcap,
        "peak_close_x": peak_close_mcap / max(1.0, scan_mcap),
        "peak_time": fmt_hm(max_h_ts) if max_h_ts else "-",
        "mins_to_peak": round((max_h_ts - start_ts) / 60.0, 1) if max_h_ts else 0.0,
        "dd_before_peak_x": dd_before_peak_mc / max(1.0, scan_mcap),
        "min_any_x": min_any_mc / max(1.0, scan_mcap),
        "x_5m": (c_5m * supply_est / max(1.0, scan_mcap)) if c_5m is not None else None,
        "x_15m": (c_15m * supply_est / max(1.0, scan_mcap)) if c_15m is not None else None,
        "x_30m": (c_30m * supply_est / max(1.0, scan_mcap)) if c_30m is not None else None,
    }


async def fetch_dex_gecko_fallback(
    client: httpx.AsyncClient,
    dex_gate: AsyncRateGate,
    mint: str,
    start_ts: float,
    scan_price: float,
    scan_mcap: float,
    now_ts: float,
    chain: str = "solana",
) -> dict[str, Any]:
    """Zero-CU fallback via DexScreener highest-liquidity pool + GeckoTerminal OHLCV."""
    chain_clean = (chain or "solana").strip().lower()
    supply_est = (
        (scan_mcap / scan_price)
        if (scan_price and scan_price > 0)
        else 1_000_000_000.0
    )
    pair_addr = ""
    dex_now_mcap = 0.0
    async with dex_gate.acquire():
        try:
            dx_resp = await client.get(
                f"https://api.dexscreener.com/latest/dex/tokens/{mint}"
            )
            if dx_resp.status_code == 200:
                pairs = [
                    p
                    for p in ((dx_resp.json() or {}).get("pairs") or [])
                    if p.get("chainId") == chain_clean
                ]
                pairs.sort(
                    key=lambda p: float((p.get("liquidity") or {}).get("usd") or 0.0),
                    reverse=True,
                )
                if pairs:
                    top = pairs[0]
                    liq_usd = float((top.get("liquidity") or {}).get("usd") or 0.0)
                    if liq_usd >= 500.0:
                        pair_addr = str(top.get("pairAddress") or "")
                        dex_now_mcap = float(
                            top.get("marketCap") or top.get("fdv") or 0.0
                        )
        except Exception:
            pass

    if not pair_addr:
        return {"dex_now_mcap": dex_now_mcap} if dex_now_mcap > 0 else {}

    agg = 1 if (now_ts - start_ts) <= 14400.0 else 5
    async with dex_gate.acquire():
        try:
            gt_resp = await client.get(
                f"https://api.geckoterminal.com/api/v2/networks/{chain_clean}/pools/{pair_addr}/ohlcv/minute",
                params={"aggregate": agg, "limit": 300, "currency": "usd"},
            )
            if gt_resp.status_code != 200:
                return {"dex_now_mcap": dex_now_mcap}
            raw_list = (
                (((gt_resp.json() or {}).get("data") or {}).get("attributes") or {})
                .get("ohlcv_list")
                or []
            )
        except Exception:
            return {"dex_now_mcap": dex_now_mcap}

    # GeckoTerminal returns newest-first: [unix_ts, o, h, l, c, vol]
    norm: list[dict[str, float | int]] = []
    slop = 59 if agg == 1 else 299
    for row in reversed(raw_list):
        if len(row) >= 5 and int(row[0]) >= int(start_ts) - slop:
            norm.append(
                {
                    "unixTime": int(row[0]),
                    "o": float(row[1] or 0.0),
                    "h": float(row[2] or 0.0),
                    "l": float(row[3] or 0.0),
                    "c": float(row[4] or 0.0),
                }
            )
    strict = [c for c in norm if int(c["unixTime"]) >= int(start_ts)]
    res = _summarize_candle_series(
        strict if strict else norm, start_ts, scan_mcap, supply_est
    )
    res["dex_now_mcap"] = dex_now_mcap
    return res


async def fetch_ohlcv_stats(
    client: httpx.AsyncClient,
    gate: AsyncRateGate,
    api_key: str,
    mint: str,
    start_ts: float,
    scan_price: float,
    scan_mcap: float,
    now_ts: float,
) -> dict[str, Any]:
    if not api_key:
        return {}
    supply_est = (
        (scan_mcap / scan_price)
        if (scan_price and scan_price > 0)
        else 1_000_000_000.0
    )
    params = {
        "address": mint,
        "type": "1m",
        "time_from": int(start_ts - 60),
        "time_to": int(now_ts + 60),
    }
    headers = {
        "X-API-KEY": api_key,
        "x-chain": "solana",
        "Accept": "application/json",
    }
    async with gate.acquire():
        try:
            resp = await client.get(
                "https://public-api.birdeye.so/defi/ohlcv",
                params=params,
                headers=headers,
            )
            if resp.status_code != 200:
                return {"err": f"http_{resp.status_code}"}
            items = ((resp.json() or {}).get("data") or {}).get("items") or []
        except Exception as exc:
            return {"err": type(exc).__name__}

    inc_candles = [c for c in items if int(c.get("unixTime", 0)) >= int(start_ts) - 59]
    strict_post = [c for c in items if int(c.get("unixTime", 0)) >= int(start_ts)]
    use_candles = strict_post if strict_post else inc_candles
    return _summarize_candle_series(use_candles, start_ts, scan_mcap, supply_est)


def compute_cu_summary(
    conn: sqlite3.Connection, cfg: ScannerConfig, now_ts: float
) -> dict[str, Any]:
    utc_dt = datetime.fromtimestamp(now_ts, tz=timezone.utc)
    today_str = utc_dt.strftime("%Y-%m-%d")
    day_elapsed_frac = max(
        0.02,
        (utc_dt.hour * 3600 + utc_dt.minute * 60 + utc_dt.second) / 86400.0,
    )
    rows = conn.execute(
        "SELECT bucket, used_cu FROM cu_ledger WHERE utc_date = ?", (today_str,)
    ).fetchall()
    used_map = {r["bucket"]: int(r["used_cu"]) for r in rows}
    caps = {
        "screener": cfg.birdeye_screener_daily_cu,
        "turbo": cfg.birdeye_turbo_daily_cu,
        "txs": cfg.birdeye_txs_daily_cu,
    }
    buckets: dict[str, Any] = {}
    total_used = 0
    for b_name, cap in caps.items():
        used = used_map.get(b_name, 0)
        total_used += used
        proj = round(used / day_elapsed_frac)
        buckets[b_name] = {
            "used": used,
            "cap": cap,
            "pct": round(100.0 * used / max(1, cap), 1),
            "projected_eod_pct": round(100.0 * proj / max(1, cap), 1),
        }
    for extra_b, val in used_map.items():
        if extra_b not in caps:
            total_used += val
            buckets[extra_b] = {"used": val, "cap": 0, "pct": 0.0, "projected_eod_pct": 0.0}

    total_cap = cfg.birdeye_daily_cu_budget
    return {
        "utc_date": today_str,
        "utc_day_elapsed_pct": round(day_elapsed_frac * 100.0, 1),
        "total_used": total_used,
        "total_cap": total_cap,
        "total_pct": round(100.0 * total_used / max(1, total_cap), 1),
        "projected_total_eod_pct": round(
            100.0 * (total_used / day_elapsed_frac) / max(1, total_cap), 1
        ),
        "buckets": buckets,
    }


async def run_audit(args: argparse.Namespace) -> dict[str, Any]:
    cfg = ScannerConfig.from_env(SCANNER_DIR / ".env")
    db_path = SCANNER_DIR / "data" / "kintsugi.sqlite"
    if cfg.db_path.is_file():
        db_path = cfg.db_path
    now_ts = time.time()

    service_health = check_service_health(cfg.health_port)
    svc_start = get_service_start_epoch()

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    target_version = args.version
    if target_version == "latest":
        latest_row = conn.execute(
            "SELECT score_version FROM alert_call_log ORDER BY id DESC LIMIT 1"
        ).fetchone()
        code_ver = detect_code_score_version()
        if svc_start is not None:
            post_start_row = conn.execute(
                "SELECT score_version FROM alert_call_log WHERE alerted_at >= ? ORDER BY id DESC LIMIT 1",
                (svc_start - 5.0,),
            ).fetchone()
            target_version = post_start_row["score_version"] if post_start_row else code_ver
        else:
            target_version = latest_row["score_version"] if latest_row else code_ver

    params: list[Any] = []
    clauses: list[str] = []
    if target_version != "all":
        clauses.append("score_version = ?")
        params.append(target_version)
    if args.since_hours is not None and args.since_hours > 0:
        cutoff_ts = now_ts - args.since_hours * 3600.0
        clauses.append("alerted_at >= ?")
        params.append(cutoff_ts)
    where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""

    call_rows = [
        dict(r)
        for r in conn.execute(
            f"SELECT * FROM alert_call_log {where_sql} ORDER BY id ASC", params
        ).fetchall()
    ]
    version_start_ts: float | None = None
    if target_version != "all":
        ver_first = conn.execute(
            "SELECT MIN(alerted_at) AS first_ts FROM alert_call_log WHERE score_version = ?",
            (target_version,),
        ).fetchone()
        if ver_first and ver_first["first_ts"] is not None:
            version_start_ts = float(ver_first["first_ts"])
    prior_dispatched_mints = {
        r["mint"]
        for r in conn.execute(
            "SELECT DISTINCT mint FROM alert_call_log WHERE dispatched = 1"
        ).fetchall()
    }
    watched_rows = [
        dict(r) for r in conn.execute("SELECT * FROM watched_candidates").fetchall()
    ]
    cu_summary = compute_cu_summary(conn, cfg, now_ts)
    conn.close()

    if args.since_hours is not None and args.since_hours > 0:
        window_start_ts = now_ts - args.since_hours * 3600.0
        if target_version != "all" and version_start_ts is not None:
            ver_anchor = min(version_start_ts, svc_start) if svc_start else version_start_ts
            window_start_ts = max(window_start_ts, ver_anchor)
    elif call_rows:
        first_row_ts = float(call_rows[0]["alerted_at"])
        window_start_ts = min(first_row_ts, svc_start) if svc_start else first_row_ts
    elif svc_start is not None:
        window_start_ts = svc_start
    else:
        window_start_ts = now_ts - 6 * 3600.0

    window_hours = max(0.05, (now_ts - window_start_ts) / 3600.0)
    armed_events = parse_armed_events(window_start_ts)

    # Map 8-char prefix -> full mint across call_rows & watched_rows
    prefix_to_mint: dict[str, str] = {}
    for r in call_rows:
        prefix_to_mint[r["mint"][:8]] = r["mint"]
    for w in watched_rows:
        prefix_to_mint.setdefault(w["mint"][:8], w["mint"])

    all_mints = sorted(
        {r["mint"] for r in call_rows}
        | {w["mint"] for w in watched_rows}
        | {
            e["mint_hint"] or prefix_to_mint[e["prefix"]]
            for e in armed_events
            if e.get("mint_hint") or e["prefix"] in prefix_to_mint
        }
    )

    jup_gate = AsyncRateGate(max_concurrency=3, max_rps=5.0)
    be_gate = AsyncRateGate(max_concurrency=2, max_rps=3.5)
    dex_gate = AsyncRateGate(max_concurrency=2, max_rps=1.5)
    be_key = cfg.birdeye_api_key.get_secret_value()
    ohlcv_budget = max(0, int(args.max_ohlcv))
    ohlcv_used = 0
    dex_fallback_used = 0
    ohlcv_cache: dict[tuple[str, int], dict[str, Any]] = {}

    async with httpx.AsyncClient(timeout=15.0) as http_client:
        jup = JupiterClient(
            api_key=cfg.jupiter_api_key,
            rate_gate=jup_gate,
            http_client=http_client,
        )
        sol_mints = [m for m in all_mints if not m.lower().startswith("0x")]
        snaps = await jup.get_by_mints(sol_mints) if sol_mints else {}

        async def get_ohlcv_cached(
            mint: str,
            start_ts: float,
            scan_px: float,
            scan_mc: float,
            force: bool = False,
            chain: str = "solana",
        ) -> dict[str, Any]:
            nonlocal ohlcv_used, dex_fallback_used
            bucket_key = (mint, int(start_ts // 60))
            if bucket_key in ohlcv_cache:
                return ohlcv_cache[bucket_key]
            chain_norm = "robinhood" if mint.lower().startswith("0x") else (chain or "solana")
            if chain_norm != "solana":
                dex_fallback_used += 1
                res = await fetch_dex_gecko_fallback(
                    http_client,
                    dex_gate,
                    mint,
                    start_ts,
                    scan_px,
                    scan_mc,
                    now_ts,
                    chain=chain_norm,
                )
                ohlcv_cache[bucket_key] = res
                return res
            if not force and ohlcv_used >= ohlcv_budget:
                return {"skipped": "ohlcv_budget"}
            ohlcv_used += 1
            res = await fetch_ohlcv_stats(
                http_client, be_gate, be_key, mint, start_ts, scan_px, scan_mc, now_ts
            )
            snap_cur = snaps.get(mint)
            is_grad = bool(snap_cur.graduated_pool) if snap_cur else False
            need_dex = bool(res.get("err")) or not res.get("candles") or is_grad
            if need_dex and (force or is_grad or dex_fallback_used < 25):
                dex_fallback_used += 1
                fb = await fetch_dex_gecko_fallback(
                    http_client, dex_gate, mint, start_ts, scan_px, scan_mc, now_ts
                )
                if fb:
                    if not res.get("candles"):
                        res = fb
                    else:
                        if float(fb.get("peak_mcap") or 0.0) > float(res.get("peak_mcap") or 0.0):
                            res["peak_mcap"] = fb["peak_mcap"]
                            res["peak_x"] = fb["peak_x"]
                            res["peak_time"] = fb.get("peak_time", res.get("peak_time"))
                            res["mins_to_peak"] = fb.get("mins_to_peak", res.get("mins_to_peak"))
                        if float(fb.get("peak_close_mcap") or 0.0) > float(res.get("peak_close_mcap") or 0.0):
                            res["peak_close_mcap"] = fb["peak_close_mcap"]
                            res["peak_close_x"] = fb["peak_close_x"]
                        if fb.get("dex_now_mcap"):
                            res["dex_now_mcap"] = fb["dex_now_mcap"]
            ohlcv_cache[bucket_key] = res
            return res

        live_rows = [r for r in call_rows if int(r["dispatched"]) == 1]
        supp_rows = [r for r in call_rows if int(r["dispatched"]) == 0]

        live_results: list[dict[str, Any]] = []
        for r in live_rows:
            mint = r["mint"]
            snap_now = snaps.get(mint)
            now_mc = snap_now.mcap if snap_now else 0.0
            scan_mc = float(r["mcap_usd"] or 1.0)
            scan_px = float(r["usd_price"] or 0.0)
            if scan_px <= 0.0 and snap_now and snap_now.mcap > 0 and snap_now.usd_price > 0:
                scan_px = scan_mc / (snap_now.mcap / snap_now.usd_price)

            ohlcv = await get_ohlcv_cached(
                mint, float(r["alerted_at"]), scan_px, scan_mc, force=True
            )
            now_mc = max(now_mc, float(ohlcv.get("dex_now_mcap") or 0.0))
            peak_mc = max(scan_mc, now_mc, float(ohlcv.get("peak_mcap") or 0.0))
            peak_close_mc = max(scan_mc, now_mc, float(ohlcv.get("peak_close_mcap") or 0.0))
            live_results.append(
                {
                    "id": r["id"],
                    "time": fmt_hm(float(r["alerted_at"])),
                    "symbol": r["symbol"],
                    "mint": mint,
                    "setup_type": str(r.get("setup_type") or "revival"),
                    "cat": r["matched_keyword"] if r["catalyst_echo"] else "",
                    "score": round(float(r["total_score"]), 1),
                    "scan_mc": round(scan_mc),
                    "buy5m": round(float(r["buy_vol_5m"] or 0)),
                    "net5m": round(float(r["net_buy_5m"] or 0)),
                    "skew": round(float(r["buy_skew_5m"] or 0) * 100, 1),
                    "buyers": int(r["effective_buyers_5m"] or 0),
                    "chg5m": round(float(r["price_change_5m"] or 0), 1),
                    "chg1h": round(float(r["price_change_1h"] or 0), 1),
                    "holders": int(r["holder_count"] or 0),
                    "top10": round(float(r["top_holders_pct"] or 0), 1),
                    "peak_mc": round(peak_mc),
                    "peak_x": round(peak_mc / max(1.0, scan_mc), 2),
                    "peak_close_x": round(peak_close_mc / max(1.0, scan_mc), 2),
                    "dd_before_peak_x": (
                        round(ohlcv["dd_before_peak_x"], 2)
                        if ohlcv.get("dd_before_peak_x") is not None
                        else None
                    ),
                    "x_5m": round(ohlcv["x_5m"], 2) if ohlcv.get("x_5m") is not None else None,
                    "x_15m": round(ohlcv["x_15m"], 2) if ohlcv.get("x_15m") is not None else None,
                    "x_30m": round(ohlcv["x_30m"], 2) if ohlcv.get("x_30m") is not None else None,
                    "mins_to_peak": ohlcv.get("mins_to_peak"),
                    "now_mc": round(now_mc),
                    "now_x": round(now_mc / max(1.0, scan_mc), 2),
                    "graduated": bool(snap_now.graduated_pool) if snap_now else False,
                }
            )

        # Deduplicate suppressed rows per mint (keep earliest high-score / meaningful attempt)
        reason_event_counts = Counter(r["suppressed_reason"] or "unknown" for r in supp_rows)
        reason_mint_sets: dict[str, set[str]] = {}
        best_supp_by_mint: dict[str, dict[str, Any]] = {}
        for r in supp_rows:
            rsn = r["suppressed_reason"] or "unknown"
            reason_mint_sets.setdefault(rsn, set()).add(r["mint"])
            prev = best_supp_by_mint.get(r["mint"])
            if prev is None or float(r["total_score"]) > float(prev["total_score"]):
                best_supp_by_mint[r["mint"]] = r

        live_mint_set = {r["mint"] for r in live_rows}
        suppressed_missed_runners: list[dict[str, Any]] = []
        suppressed_near_misses: list[dict[str, Any]] = []

        # Sort candidate suppressed mints by current mcap / vol_6h so OHLCV budget goes to real movers first
        supp_candidates = sorted(
            [r for m, r in best_supp_by_mint.items() if m not in live_mint_set],
            key=lambda r: (
                (snaps[r["mint"]].mcap if r["mint"] in snaps else 0.0),
                (snaps[r["mint"]].vol_6h if r["mint"] in snaps else 0.0),
            ),
            reverse=True,
        )

        for r in supp_candidates:
            mint = r["mint"]
            snap_now = snaps.get(mint)
            now_mc = snap_now.mcap if snap_now else 0.0
            scan_mc = float(r["mcap_usd"] or 1.0)
            scan_px = float(r["usd_price"] or 0.0)
            if scan_px <= 0.0 and snap_now and snap_now.mcap > 0 and snap_now.usd_price > 0:
                scan_px = scan_mc / (snap_now.mcap / snap_now.usd_price)

            expanded = snap_now is not None and (
                now_mc >= scan_mc * 1.35
                or now_mc >= 12000.0
                or snap_now.vol_6h >= 3500.0
                or bool(snap_now.graduated_pool)
            )
            ohlcv = (
                await get_ohlcv_cached(mint, float(r["alerted_at"]), scan_px, scan_mc)
                if expanded
                else {}
            )
            peak_mc = max(scan_mc, now_mc, float(ohlcv.get("peak_mcap") or 0.0))
            peak_x = round(peak_mc / max(1.0, scan_mc), 2)
            peak_close_mc = max(scan_mc, now_mc, float(ohlcv.get("peak_close_mcap") or 0.0))
            rec = {
                "time": fmt_hm(float(r["alerted_at"])),
                "symbol": r["symbol"],
                "mint": mint,
                "setup_type": str(r.get("setup_type") or "revival"),
                "reason": r["suppressed_reason"],
                "cat": r["matched_keyword"] if r["catalyst_echo"] else "",
                "score": round(float(r["total_score"]), 1),
                "scan_mc": round(scan_mc),
                "buy5m": round(float(r["buy_vol_5m"] or 0)),
                "net5m": round(float(r["net_buy_5m"] or 0)),
                "skew": round(float(r["buy_skew_5m"] or 0) * 100, 1),
                "buyers": int(r["effective_buyers_5m"] or 0),
                "chg5m": round(float(r["price_change_5m"] or 0), 1),
                "chg1h": round(float(r["price_change_1h"] or 0), 1),
                "holders": int(r["holder_count"] or 0),
                "top10": round(float(r["top_holders_pct"] or 0), 1),
                "peak_mc": round(peak_mc),
                "peak_x": peak_x,
                "peak_close_x": round(peak_close_mc / max(1.0, scan_mc), 2),
                "now_mc": round(now_mc),
                "graduated": bool(snap_now.graduated_pool) if snap_now else False,
            }
            if peak_x >= 2.0 and peak_mc >= 15000.0:
                suppressed_missed_runners.append(rec)
            elif float(r["total_score"]) >= 64.0 or peak_x >= 1.5:
                suppressed_near_misses.append(rec)

        suppressed_missed_runners.sort(key=lambda x: x["peak_x"], reverse=True)
        suppressed_near_misses.sort(key=lambda x: (x["peak_x"], x["score"]), reverse=True)

        # Evaluate ARMED SNIPER journal events
        live_by_mint = {c["mint"]: c for c in live_results}
        armed_audit: list[dict[str, Any]] = []
        for ev in armed_events:
            pref = ev["prefix"]
            mint = ev.get("mint_hint") or prefix_to_mint.get(pref, "")
            snap_now = snaps.get(mint) if mint else None
            now_mc = snap_now.mcap if snap_now else 0.0
            armed_mc = float(ev["armed_mc"] or 1.0)
            fired = mint in live_mint_set
            hold_window = (
                200.0
                if ev.get("arm_kind") == "stealth"
                else (45.0 if ev.get("arm_kind") == "verified" else 65.0)
            )
            holding_now = (not fired) and (now_ts - float(ev["armed_at"]) < hold_window)

            peak_mc = max(armed_mc, now_mc)
            if fired and mint in live_by_mint:
                peak_mc = max(peak_mc, float(live_by_mint[mint]["peak_mc"]))
            elif mint and not fired and snap_now and (
                now_mc >= armed_mc * 1.35 or snap_now.vol_6h >= 3500.0 or bool(snap_now.graduated_pool)
            ):
                supply = (
                    (snap_now.mcap / snap_now.usd_price)
                    if (snap_now.mcap > 0 and snap_now.usd_price > 0)
                    else 1_000_000_000.0
                )
                arm_px = armed_mc / supply
                ohlcv = await get_ohlcv_cached(mint, float(ev["armed_at"]), arm_px, armed_mc)
                peak_mc = max(peak_mc, float(ohlcv.get("peak_mcap") or 0.0))

            peak_vs_arm_x = round(peak_mc / max(1.0, armed_mc), 2)
            post_arm_supps = [
                r
                for r in supp_rows
                if r["mint"] == mint and float(r["alerted_at"]) >= float(ev["armed_at"]) - 2.0
            ]
            drop_reason = (
                post_arm_supps[0]["suppressed_reason"]
                if (post_arm_supps and not fired)
                else ("confirm_hold_drop" if not fired else None)
            )
            if fired:
                outcome = "FIRED_LIVE"
            elif holding_now:
                outcome = "HOLDING_NOW"
            elif peak_vs_arm_x >= 2.0 and peak_mc >= 15000.0:
                outcome = "DROPPED_MISSED_RUNNER"
            else:
                outcome = "DROPPED_SAVED"

            armed_audit.append(
                {
                    "time": fmt_hm(float(ev["armed_at"])),
                    "symbol": ev["symbol"],
                    "prefix": pref,
                    "mint": mint,
                    "armed_mc": round(armed_mc),
                    "score": ev["score"],
                    "outcome": outcome,
                    "drop_reason": drop_reason,
                    "peak_mc": round(peak_mc),
                    "peak_vs_arm_x": peak_vs_arm_x,
                    "now_mc": round(now_mc),
                }
            )

        # Unlogged watchlist movers that expanded INSIDE this audit window
        logged_mints = {r["mint"] for r in call_rows} | prior_dispatched_mints
        unlogged_movers: list[dict[str, Any]] = []
        for w in watched_rows:
            m = w["mint"]
            if m in logged_mints or w["symbol"] == "UNKNOWN":
                continue
            s = snaps.get(m)
            if not s:
                continue
            entry_mc = float(w["entry_mcap"] or 1.0)
            if (
                (s.mcap >= 10000.0 and s.mcap >= entry_mc * 1.5)
                or s.vol_6h >= 5000.0
                or bool(s.graduated_pool)
            ):
                start_check = max(window_start_ts, float(w["enrolled_at"]))
                supply = (
                    (s.mcap / s.usd_price)
                    if (s.mcap > 0 and s.usd_price > 0)
                    else 1_000_000_000.0
                )
                base_px = entry_mc / supply
                ohlcv = await get_ohlcv_cached(m, start_check, base_px, entry_mc)
                win_open_mc = float(ohlcv.get("window_open_mcap") or max(entry_mc, s.mcap))
                win_peak_mc = float(ohlcv.get("peak_mcap") or 0.0)
                is_coiled_watch = bool(w.get("coiled_candidate")) or bool(s.graduated_pool)
                max_open_mc = 250000.0 if is_coiled_watch else 25000.0
                if win_open_mc > max_open_mc:
                    # Already above lane range before this audit window started
                    continue
                peak_mc = max(s.mcap if win_peak_mc > 0 else 0.0, win_peak_mc)
                win_x = round(peak_mc / max(1.0, win_open_mc), 2)
                if peak_mc >= 14000.0 and win_x >= 1.8:
                    unlogged_movers.append(
                        {
                            "symbol": w["symbol"],
                            "mint": m,
                            "enrolled_time": fmt_hm(float(w["enrolled_at"])),
                            "source_tag": w["source_tag"],
                            "cat": w["matched_keyword"] if w["catalyst_echo"] else "",
                            "silence_verified": int(w["silence_verified"] or 0),
                            "entry_mc": round(entry_mc),
                            "window_open_mc": round(win_open_mc),
                            "peak_mc": round(peak_mc),
                            "window_x": win_x,
                            "now_mc": round(s.mcap),
                            "vol_5m": round(s.vol_5m),
                            "vol_6h": round(s.vol_6h),
                            "holders": s.holder_count,
                            "graduated": bool(s.graduated_pool),
                        }
                    )
        unlogged_movers.sort(key=lambda x: x["peak_mc"], reverse=True)

    # Compute live summary statistics & diagnostic flags
    n_live = len(live_results)
    peak_xs = [x["peak_x"] for x in live_results]
    close_xs = [x["peak_close_x"] for x in live_results]
    live_stats = {
        "count": n_live,
        "calls_per_hour": round(n_live / window_hours, 2),
        "hit_1_3x_pct": round(100.0 * sum(1 for v in peak_xs if v >= 1.3) / n_live, 1) if n_live else 0.0,
        "hit_1_5x_pct": round(100.0 * sum(1 for v in peak_xs if v >= 1.5) / n_live, 1) if n_live else 0.0,
        "hit_2_0x_pct": round(100.0 * sum(1 for v in peak_xs if v >= 2.0) / n_live, 1) if n_live else 0.0,
        "hit_3_0x_pct": round(100.0 * sum(1 for v in peak_xs if v >= 3.0) / n_live, 1) if n_live else 0.0,
        "instant_fade_pct": round(100.0 * sum(1 for v in close_xs if v < 1.15) / n_live, 1) if n_live else 0.0,
        "median_peak_x": round(median(peak_xs), 2) if n_live else 0.0,
        "median_close_x": round(median(close_xs), 2) if n_live else 0.0,
        "max_peak_x": max(peak_xs) if n_live else 0.0,
    }

    flags: list[str] = []
    if service_health["systemd_state"] != "active" or service_health["ready_http_status"] != 200:
        flags.append(
            f"SERVICE_DEGRADED: systemd={service_health['systemd_state']}, /ready={service_health['ready_http_status']}"
        )
    if n_live < args.min_sample:
        flags.append(
            f"INSUFFICIENT_SAMPLE_HOLD_STEADY: {n_live}/{args.min_sample} live calls recorded for {target_version}; avoid overfitting entry gates until N >= {args.min_sample} unless an obvious bug/block is observed."
        )
    else:
        if live_stats["hit_1_5x_pct"] < 35.0:
            flags.append(
                f"HIGH_STALL_RATE: Only {live_stats['hit_1_5x_pct']}% of live calls reached 1.5x (median peak {live_stats['median_peak_x']}x)."
            )
        if live_stats["instant_fade_pct"] > 50.0:
            flags.append(
                f"HIGH_INSTANT_FADE: {live_stats['instant_fade_pct']}% of live calls failed to close a 1m candle >= 1.15x."
            )

    fn_by_gate = Counter(r["reason"] for r in suppressed_missed_runners)
    for gate_name, cnt in fn_by_gate.items():
        if cnt >= 2:
            flags.append(
                f"FALSE_NEGATIVE_CLUSTER: Gate `{gate_name}` blocked {cnt} distinct >=2.0x ($15k+) runners."
            )

    for b_name, b_info in cu_summary["buckets"].items():
        if b_info["cap"] > 0 and b_info["projected_eod_pct"] > 105.0 and cu_summary["utc_day_elapsed_pct"] >= 15.0:
            flags.append(
                f"CU_BURN_HOT: Bucket `{b_name}` is at {b_info['pct']}% ({b_info['used']}/{b_info['cap']}) with {cu_summary['utc_day_elapsed_pct']}% of UTC day elapsed (proj {b_info['projected_eod_pct']}%)."
            )

    gate_breakdown = [
        {
            "reason": rsn,
            "unique_mints": len(reason_mint_sets.get(rsn, set())),
            "events": cnt,
        }
        for rsn, cnt in reason_event_counts.most_common()
    ]

    armed_counts = Counter(a["outcome"] for a in armed_audit)

    return {
        "generated_at_local": fmt_local(now_ts),
        "timezone": "Europe/Istanbul",
        "score_version": target_version,
        "window_start_local": fmt_local(window_start_ts),
        "window_hours": round(window_hours, 2),
        "min_sample_required": args.min_sample,
        "sample_status": "SUFFICIENT" if n_live >= args.min_sample else "INSUFFICIENT_SAMPLE_HOLD_STEADY",
        "service_health": service_health,
        "cu_summary": cu_summary,
        "audit_network_usage": {
            "mints_batch_checked_jupiter_0cu": len(all_mints),
            "birdeye_ohlcv_requests": ohlcv_used,
            "active_watchlist_size": len(watched_rows),
        },
        "diagnostic_flags": flags,
        "live_stats": live_stats,
        "live_calls": live_results,
        "armed_summary": dict(armed_counts),
        "armed_events": armed_audit,
        "suppressed_gate_breakdown": gate_breakdown,
        "suppressed_missed_runners": suppressed_missed_runners[:15],
        "suppressed_near_misses": suppressed_near_misses[:12],
        "unlogged_watchlist_movers": unlogged_movers[:12],
    }


def render_markdown(report: dict[str, Any]) -> str:
    lines: list[str] = []
    sh = report["service_health"]
    cu = report["cu_summary"]
    ls = report["live_stats"]
    net = report["audit_network_usage"]

    lines.append(
        f"# Kintsugi Audit — `{report['score_version']}` ({report['generated_at_local']} {report['timezone']})"
    )
    lines.append(
        f"- **Window**: `{report['window_start_local']}` -> now (`{report['window_hours']}h`) | "
        f"**Daemon**: `{sh['systemd_state']}` (`{sh['release']}`, `/ready={sh['ready_http_status']}`) | "
        f"**Active Watchlist**: `{net['active_watchlist_size']}` (`{net['birdeye_ohlcv_requests']}` OHLCV checks)"
    )
    b_parts = [
        f"`{k}` `{v['used']:,}/{v['cap']:,}` (`{v['pct']}%`, proj `{v['projected_eod_pct']}%`)"
        for k, v in cu["buckets"].items()
        if v["cap"] > 0
    ]
    lines.append(
        f"- **Birdeye CU (`{cu['utc_date']}`, `{cu['utc_day_elapsed_pct']}%` UTC day elapsed)**: "
        f"Total `{cu['total_used']:,}/{cu['total_cap']:,}` (`{cu['total_pct']}%`) — " + ", ".join(b_parts)
    )
    lines.append(f"- **Sample Status**: `{report['sample_status']}` (`N={ls['count']}`, threshold `{report['min_sample_required']}`)")
    lines.append("")

    if report["diagnostic_flags"]:
        lines.append("## Diagnostic Flags")
        for fl in report["diagnostic_flags"]:
            lines.append(f"- {fl}")
        lines.append("")

    lines.append("## 1. Live Calls Performance")
    if ls["count"] == 0:
        lines.append("_No live calls dispatched in this window yet._")
    else:
        lines.append(
            f"- **Calls**: `{ls['count']}` (`{ls['calls_per_hour']}/hr`) | "
            f"**>=1.3x**: `{ls['hit_1_3x_pct']}%` | **>=1.5x**: `{ls['hit_1_5x_pct']}%` | "
            f"**>=2.0x**: `{ls['hit_2_0x_pct']}%` | **>=3.0x**: `{ls['hit_3_0x_pct']}%` | "
            f"**Median Peak**: `{ls['median_peak_x']}x` (1m close `{ls['median_close_x']}x`) | "
            f"**Instant Fade (<1.15x close)**: `{ls['instant_fade_pct']}%`"
        )
        lines.append("")
        lines.append("| Time | Symbol | Lane | Mint | Score | Scan MC | Buy5m / Net5m | Skew / Buyers | 5m / 1h % | Peak MC (`PeakX` / `CloseX`) | DD Pre-Peak | Now MC (`NowX`) |")
        lines.append("| :--- | :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | :--- | ---: | :--- |")
        for c in report["live_calls"]:
            dd = f"{c['dd_before_peak_x']}x" if c["dd_before_peak_x"] is not None else "-"
            lane_tag = (
                "alpha"
                if c.get("setup_type") == "alpha_convergence"
                else (
                    "stealth"
                    if c.get("setup_type") == "stealth_accum"
                    else (
                        "coiled"
                        if c.get("setup_type") == "coiled_breakout"
                        else ("cat" if c.get("cat") else "revival")
                    )
                )
            )
            lines.append(
                f"| `{c['time']}` | `{c['symbol']}` | `{lane_tag}` | `{c['mint']}` | `{c['score']}` | "
                f"`${c['scan_mc']:,}` | `${c['buy5m']:,}` / `${c['net5m']:,}` | `{c['skew']}%` / `{c['buyers']}` | "
                f"`{c['chg5m']}%` / `{c['chg1h']}%` | `${c['peak_mc']:,}` (`{c['peak_x']}x` / `{c['peak_close_x']}x`) | "
                f"`{dd}` | `${c['now_mc']:,}` (`{c['now_x']}x`) |"
            )
    lines.append("")

    lines.append("## 2. Hold & Pre-Fire Tape (`ARMED SNIPER` / `ARMED STEALTH`)")
    if not report["armed_events"]:
        lines.append("_No `ARMED SNIPER` / `ARMED STEALTH` events in journal for this window._")
    else:
        summary_bits = ", ".join(f"`{k}={v}`" for k, v in report["armed_summary"].items())
        lines.append(f"- **Outcomes**: {summary_bits}")
        for a in report["armed_events"][-15:]:
            rsn_txt = f" ({a['drop_reason']})" if a["drop_reason"] else ""
            lines.append(
                f"  - `{a['time']}` `{a['symbol']}` (`{a['prefix']}`) armed `${a['armed_mc']:,}` (score `{a['score']}`) "
                f"-> `{a['outcome']}`{rsn_txt} | peak `${a['peak_mc']:,}` (`{a['peak_vs_arm_x']}x`), now `${a['now_mc']:,}`"
            )
    lines.append("")

    lines.append("## 3. Suppressed Setups & Missed Runners (`>=2.0x` & `>=$15k`)")
    if report["suppressed_gate_breakdown"]:
        top_gates = ", ".join(
            f"`{g['reason']}` (`{g['unique_mints']}` mints / `{g['events']}`x)"
            for g in report["suppressed_gate_breakdown"][:8]
        )
        lines.append(f"- **Gate Breakdown**: {top_gates}")
    else:
        lines.append("- **Gate Breakdown**: _None recorded._")

    if report["suppressed_missed_runners"]:
        lines.append("")
        lines.append("### Missed Runners Blocked by Gates")
        lines.append("| Time | Symbol | Mint | Blocked By | Score | Scan MC | Buy5m / Skew / Buyers | 5m / 1h % | Peak MC (`PeakX`) | Now MC |")
        lines.append("| :--- | :--- | :--- | :--- | ---: | ---: | :--- | :--- | :--- | ---: |")
        for m in report["suppressed_missed_runners"]:
            lines.append(
                f"| `{m['time']}` | `{m['symbol']}` | `{m['mint']}` | `{m['reason']}` | `{m['score']}` | "
                f"`${m['scan_mc']:,}` | `${m['buy5m']:,}` / `{m['skew']}%` / `{m['buyers']}` | "
                f"`{m['chg5m']}%` / `{m['chg1h']}%` | `${m['peak_mc']:,}` (`{m['peak_x']}x`) | `${m['now_mc']:,}` |"
            )
    else:
        lines.append("- **Missed Runners (`>=2.0x` & `>=$15k`)**: `0`")
    lines.append("")

    lines.append("## 4. Unlogged Watchlist Movers (`>=$14k` & `>=1.8x` In-Window)")
    if not report["unlogged_watchlist_movers"]:
        lines.append("_None._")
    else:
        for u in report["unlogged_watchlist_movers"]:
            lines.append(
                f"- `{u['symbol']}` (`{u['mint']}`) | enrolled `{u['enrolled_time']}` (`{u['source_tag']}`, sil_ok=`{u['silence_verified']}`) | "
                f"win_open `${u['window_open_mc']:,}` -> peak `${u['peak_mc']:,}` (`{u['window_x']}x`), now `${u['now_mc']:,}`"
            )

    gate_ev = report.get("gate_ev_summary")
    if gate_ev is not None:
        lines.append("")
        lines.append("## 5. Counterfactual Gate EV (Backfilled `alert_call_log` Peaks)")
        if not gate_ev:
            lines.append("_No backfilled suppressed outcomes recorded yet (`peak_1h_x` / `peak_6h_x`)._")
        else:
            lines.append("| Suppressed Reason | N | Saved Losses (<1.3x) | Neutral (1.3x-2.0x) | Missed 2x+ Runners | Gate Precision (Saved %) | Missed Runner Rate |")
            lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
            for g in gate_ev:
                lines.append(
                    f"| `{g['reason']}` | `{g['total']}` | `{g['saved_losses']}` | `{g['neutral']}` | "
                    f"`{g['missed_2x']}` | `{g['precision_saved_pct']:.1f}%` | `{g['missed_2x_pct']:.1f}%` |"
                )

    return "\n".join(lines)


def compute_gate_ev_summary(
    db_path: Path, version: str | None = None, since_ts: float | None = None
) -> list[dict[str, Any]]:
    if not db_path.is_file():
        return []
    uri = f"file:{db_path.resolve()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    try:
        cur = conn.cursor()
        cols = {str(r[1]) for r in cur.execute("PRAGMA table_info(alert_call_log)").fetchall()}
        if "peak_6h_x" not in cols and "peak_1h_x" not in cols:
            return []
        clauses = ["dispatched = 0", "suppressed_reason != ''"]
        params: list[Any] = []
        if "chain" in cols:
            clauses.append("COALESCE(chain, 'solana') = 'solana'")
        if version and version != "all":
            clauses.append("score_version = ?")
            params.append(version)
        if since_ts is not None:
            clauses.append("alerted_at >= ?")
            params.append(since_ts)
        peak_expr = "COALESCE(peak_6h_x, peak_1h_x, peak_15m_x)" if "peak_6h_x" in cols else "peak_1h_x"
        clauses.append(f"{peak_expr} IS NOT NULL")
        rows = cur.execute(
            f"""
            SELECT suppressed_reason, {peak_expr} AS peak_x
            FROM alert_call_log
            WHERE {' AND '.join(clauses)}
            """,
            params,
        ).fetchall()
    finally:
        conn.close()

    by_reason: dict[str, list[float]] = {}
    for reason, peak_x in rows:
        if peak_x is None:
            continue
        by_reason.setdefault(str(reason), []).append(float(peak_x))

    out: list[dict[str, Any]] = []
    for reason, peaks in sorted(by_reason.items(), key=lambda kv: len(kv[1]), reverse=True):
        n = len(peaks)
        saved = sum(1 for p in peaks if p < 1.3)
        missed = sum(1 for p in peaks if p >= 2.0)
        neutral = n - saved - missed
        out.append(
            {
                "reason": reason,
                "total": n,
                "saved_losses": saved,
                "neutral": neutral,
                "missed_2x": missed,
                "precision_saved_pct": round((saved / n) * 100.0, 1) if n > 0 else 0.0,
                "missed_2x_pct": round((missed / n) * 100.0, 1) if n > 0 else 0.0,
            }
        )
    return out


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run read-only live call, near-miss, and Birdeye CU audit for Kintsugi."
    )
    parser.add_argument(
        "--version",
        default="latest",
        help="Target score_version in alert_call_log (default: latest active version).",
    )
    parser.add_argument(
        "--since-hours",
        type=float,
        default=None,
        help="Optional lookback window in hours (e.g. 24). Defaults to full window of target version.",
    )
    parser.add_argument(
        "--min-sample",
        type=int,
        default=8,
        help="Minimum live calls required before recommending gate tuning (default: 8).",
    )
    parser.add_argument(
        "--max-ohlcv",
        type=int,
        default=60,
        help="Maximum Birdeye 1m OHLCV requests for non-live movers per run (default: 60).",
    )
    parser.add_argument(
        "--gate-ev",
        action="store_true",
        help="Include Counterfactual Gate EV table from backfilled alert_call_log peaks.",
    )
    parser.add_argument(
        "--json-out",
        default=None,
        help="Optional file path to write structured JSON audit output.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    report = asyncio.run(run_audit(args))
    if args.gate_ev:
        cfg = ScannerConfig.from_env(SCANNER_DIR / ".env")
        db_path = SCANNER_DIR / "data" / "kintsugi.sqlite"
        if cfg.db_path.is_file():
            db_path = cfg.db_path
        since_ts = (time.time() - args.since_hours * 3600.0) if args.since_hours else None
        report["gate_ev_summary"] = compute_gate_ev_summary(
            db_path, version=report.get("score_version"), since_ts=since_ts
        )
    if args.json_out:
        out_p = Path(args.json_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(render_markdown(report))


if __name__ == "__main__":
    main()
