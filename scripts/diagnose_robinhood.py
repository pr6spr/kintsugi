#!/usr/bin/env python3
"""
Read-only diagnostic for Kintsugi's Robinhood Chain (chainId = 4663) engine.
Inspects `robinhood_pools`, `robinhood_watched_candidates`, and `alert_call_log`
in `data/kintsugi.sqlite` (strictly read-only) and optionally runs a single
non-mutating sample pass against `RobinhoodRpcClient` to print a gate-drop funnel.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from pathlib import Path
import sqlite3
import sys
import time

import httpx

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.clients.robinhood_rpc import RobinhoodRpcClient  # noqa: E402
from src.config import ScannerConfig  # noqa: E402
from src.rate_limit import AsyncRateGate  # noqa: E402


def inspect_sqlite_readonly(db_path: Path) -> dict[str, object]:
    if not db_path.is_file():
        return {"error": f"Database not found: {db_path}"}

    uri = f"file:{db_path.resolve()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        cur = conn.cursor()
        tables = {
            r[0]
            for r in cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        summary: dict[str, object] = {"db_path": str(db_path)}

        if "robinhood_pools" in tables:
            summary["robinhood_pools_total"] = int(
                cur.execute("SELECT COUNT(*) FROM robinhood_pools").fetchone()[0]
            )
            dex_counts = {
                str(r[0] or "unknown"): int(r[1])
                for r in cur.execute(
                    "SELECT dex_id, COUNT(*) FROM robinhood_pools GROUP BY dex_id ORDER BY COUNT(*) DESC"
                ).fetchall()
            }
            summary["robinhood_pools_by_dex"] = dex_counts
        else:
            summary["robinhood_pools_total"] = 0

        now = time.time()
        watched_rows: list[dict[str, object]] = []
        if "robinhood_watched_candidates" in tables:
            summary["watched_total"] = int(
                cur.execute("SELECT COUNT(*) FROM robinhood_watched_candidates").fetchone()[0]
            )
            summary["watched_active"] = int(
                cur.execute(
                    "SELECT COUNT(*) FROM robinhood_watched_candidates WHERE expires_at > ?",
                    (now,),
                ).fetchone()[0]
            )
            summary["watched_silence_verified"] = int(
                cur.execute(
                    "SELECT COUNT(*) FROM robinhood_watched_candidates WHERE silence_verified = 1"
                ).fetchone()[0]
            )
            summary["watched_coiled"] = int(
                cur.execute(
                    "SELECT COUNT(*) FROM robinhood_watched_candidates WHERE coiled_candidate = 1"
                ).fetchone()[0]
            )
            for r in cur.execute(
                """
                SELECT mint, symbol, name, pool_address, dex_id, age_minutes,
                       entry_mcap, silence_minutes, tape_unique_buyers,
                       silence_verified, coiled_candidate, expires_at
                FROM robinhood_watched_candidates
                ORDER BY hot_until_ts DESC, enrolled_at DESC
                """
            ).fetchall():
                watched_rows.append(dict(r))
        summary["watched_rows"] = watched_rows

        if "alert_call_log" in tables:
            cols = {
                str(r[1])
                for r in cur.execute("PRAGMA table_info(alert_call_log)").fetchall()
            }
            if "chain" in cols:
                summary["alerts_dispatched"] = int(
                    cur.execute(
                        "SELECT COUNT(*) FROM alert_call_log WHERE chain = 'robinhood' AND dispatched = 1"
                    ).fetchone()[0]
                )
                summary["alerts_suppressed"] = int(
                    cur.execute(
                        "SELECT COUNT(*) FROM alert_call_log WHERE chain = 'robinhood' AND dispatched = 0"
                    ).fetchone()[0]
                )
                reasons = {
                    str(r[0] or "none"): int(r[1])
                    for r in cur.execute(
                        """
                        SELECT suppressed_reason, COUNT(*)
                        FROM alert_call_log
                        WHERE chain = 'robinhood' AND dispatched = 0
                        GROUP BY suppressed_reason
                        ORDER BY COUNT(*) DESC
                        """
                    ).fetchall()
                }
                summary["suppressed_reasons"] = reasons
            else:
                summary["alerts_dispatched"] = 0
                summary["alerts_suppressed"] = 0

        if "rejected_mints" in tables:
            rej_reasons = {
                str(r[0] or "unknown"): int(r[1])
                for r in cur.execute(
                    """
                    SELECT reason, COUNT(*)
                    FROM rejected_mints
                    WHERE mint LIKE 'robinhood:%'
                    GROUP BY reason
                    ORDER BY COUNT(*) DESC
                    """
                ).fetchall()
            }
            summary["rejected_mints_reasons"] = rej_reasons

        return summary
    finally:
        conn.close()


async def sample_live_funnel(
    cfg: ScannerConfig,
    watched_rows: list[dict[str, object]],
    sample_limit: int = 20,
) -> dict[str, object]:
    if not watched_rows or sample_limit <= 0:
        return {"sampled": 0, "funnel": {}}

    sample = watched_rows[:sample_limit]
    mints = [str(r["mint"]).lower() for r in sample if r.get("mint")]
    rpc_gate = AsyncRateGate(cfg.robinhood_rpc_concurrency, cfg.robinhood_rpc_max_rps)
    dex_gate = AsyncRateGate(2, 2.0)

    funnel: Counter[str] = Counter()
    top_vol: list[tuple[float, str, float, float, int]] = []
    now = time.time()

    async with httpx.AsyncClient(timeout=10.0) as http:
        rpc = RobinhoodRpcClient(
            rpc_url=cfg.robinhood_rpc_url,
            rpc_gate=rpc_gate,
            dex_gate=dex_gate,
            store=None,
            http_client=http,
        )
        snaps = await rpc.fetch_by_token_addresses(mints, now_ts=now)

    row_by_mint = {str(r["mint"]).lower(): r for r in sample}
    for mint in mints:
        row = row_by_mint[mint]
        snap = snaps.get(mint)
        if snap is None:
            funnel["no_live_snapshot"] += 1
            continue
        top_vol.append(
            (
                snap.buy_vol_5m,
                snap.symbol or str(row.get("symbol") or mint[:8]),
                snap.mcap,
                snap.liquidity,
                max(snap.num_organic_buyers_5m, int(row.get("tape_unique_buyers") or 0)),
            )
        )
        if snap.liquidity < cfg.robinhood_min_liquidity_usd:
            funnel["min_liquidity"] += 1
            continue
        if not (cfg.robinhood_min_mcap_usd <= snap.mcap <= cfg.robinhood_max_mcap_usd):
            funnel["mcap_out_of_bounds"] += 1
            continue
        age_m = snap.age_minutes(now) or float(row.get("age_minutes") or 0.0)
        if age_m < cfg.robinhood_min_token_age_minutes:
            funnel["min_age"] += 1
            continue
        if snap.buy_vol_5m < cfg.sniper_min_buy_vol_organic_usd:
            funnel["min_buy_vol_5m"] += 1
            continue
        net_5m = snap.buy_vol_5m - snap.sell_vol_5m
        if net_5m < cfg.sniper_min_net_inflow_organic_usd:
            funnel["min_net_inflow_5m"] += 1
            continue
        if not (
            cfg.sniper_min_price_change_5m_pct
            <= snap.price_change_5m
            <= cfg.sniper_max_price_change_5m_pct
        ):
            funnel["price_change_5m_bounds"] += 1
            continue
        if not bool(row.get("silence_verified")):
            funnel["silence_unverified"] += 1
            continue
        buyers = max(snap.num_organic_buyers_5m, int(row.get("tape_unique_buyers") or 0))
        if buyers < cfg.sniper_min_buyers_organic:
            funnel["buyers_5m"] += 1
            continue
        if snap.buy_skew_5m < cfg.sniper_min_buy_skew:
            funnel["buy_skew"] += 1
            continue
        funnel["passed_all_prefire_gates"] += 1

    top_vol.sort(key=lambda item: item[0], reverse=True)
    return {
        "sampled": len(mints),
        "resolved_snapshots": len(snaps),
        "funnel": dict(funnel.most_common()),
        "top_5_by_buy_vol_5m": [
            {
                "symbol": sym,
                "buy_vol_5m": round(bv, 2),
                "mcap_usd": round(mc, 2),
                "liq_usd": round(liq, 2),
                "buyers_5m": buyers,
            }
            for bv, sym, mc, liq, buyers in top_vol[:5]
        ],
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Read-only Robinhood Chain gate-funnel diagnostic"
    )
    parser.add_argument(
        "--db",
        default=str(PROJECT_ROOT / "data" / "kintsugi.sqlite"),
        help="Path to kintsugi.sqlite (opened read-only)",
    )
    parser.add_argument(
        "--live-sample",
        type=int,
        default=20,
        help="Number of watched candidates to probe live via RobinhoodRpcClient (0 = SQLite only)",
    )
    args = parser.parse_args()

    cfg = ScannerConfig(db_path=Path(args.db))
    summary = inspect_sqlite_readonly(Path(args.db))
    if "error" in summary:
        print(f"ERROR: {summary['error']}", file=sys.stderr)
        sys.exit(1)

    print("=== Robinhood Chain SQLite Inventory (Read-Only) ===")
    print(f"DB Path                  : {summary['db_path']}")
    print(f"Indexed Pools            : {summary.get('robinhood_pools_total', 0)}")
    print(f"Pools by DEX             : {summary.get('robinhood_pools_by_dex', {})}")
    print(
        f"Watched Candidates       : total={summary.get('watched_total', 0)}, "
        f"active={summary.get('watched_active', 0)}, "
        f"silence_verified={summary.get('watched_silence_verified', 0)}, "
        f"coiled={summary.get('watched_coiled', 0)}"
    )
    print(
        f"Alerts (alert_call_log)  : dispatched={summary.get('alerts_dispatched', 0)}, "
        f"suppressed={summary.get('alerts_suppressed', 0)}"
    )
    if summary.get("suppressed_reasons"):
        print(f"Suppressed Reasons       : {summary['suppressed_reasons']}")
    if summary.get("rejected_mints_reasons"):
        print(f"Rejected Mints Reasons   : {summary['rejected_mints_reasons']}")

    watched_rows = summary.get("watched_rows")
    if args.live_sample > 0 and isinstance(watched_rows, list) and watched_rows:
        print(f"\n=== Live Gate-Drop Funnel (Sample N={min(args.live_sample, len(watched_rows))}) ===")
        result = asyncio.run(
            sample_live_funnel(cfg, watched_rows, sample_limit=args.live_sample)
        )
        print(
            f"Resolved Snapshots       : {result['resolved_snapshots']}/{result['sampled']}"
        )
        for reason, count in result.get("funnel", {}).items():
            print(f"  - {reason:<28}: {count}")
        top5 = result.get("top_5_by_buy_vol_5m") or []
        if top5:
            print("\nTop 5 Sampled Candidates by 5m Buy Volume:")
            for item in top5:
                print(
                    f"  ${item['symbol']:<14} buy5m=${item['buy_vol_5m']:>8.2f} "
                    f"mc=${item['mcap_usd']:>9.2f} liq=${item['liq_usd']:>8.2f} buyers={item['buyers_5m']}"
                )


if __name__ == "__main__":
    main()
