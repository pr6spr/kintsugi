#!/usr/bin/env python3
"""
CLI to manage marked bundler / insider cluster wallets in Kintsugi's SQLite DB.

Examples:
  python scripts/mark_wallet.py list
  python scripts/mark_wallet.py add 5JKu... --cluster fsw_split --label "Split Hub" --main --mint FsWN... --reason "4-wallet transfer split"
  python scripts/mark_wallet.py remove 5JKu...
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.clients.wallet_tracker import (  # noqa: E402
    DEFAULT_TRACKED_CLUSTER,
    b58decode_checked32,
)
from src.state import StateStore  # noqa: E402


async def _run(args: argparse.Namespace) -> int:
    store = StateStore(args.db)
    await store.open()
    try:
        # Ensure defaults are always seeded
        await store.seed_tracked_wallets(
            [
                (
                    w.address,
                    w.cluster_id,
                    w.label,
                    w.is_main,
                    "",
                    "On-chain verified 7-wallet bundler cluster",
                )
                for w in DEFAULT_TRACKED_CLUSTER
            ]
        )

        if args.cmd == "add":
            if b58decode_checked32(args.address) is None:
                print(f"Error: invalid Solana base58 address: {args.address}", file=sys.stderr)
                return 1
            await store.upsert_tracked_wallet(
                address=args.address,
                label=args.label,
                cluster_id=args.cluster,
                is_main=args.main,
                source_mint=args.mint,
                reason=args.reason,
            )
            print(f"Marked {args.address} (cluster={args.cluster}, label={args.label}, main={args.main})")
            return 0

        if args.cmd == "remove":
            removed = await store.remove_tracked_wallet(args.address)
            print(f"{'Removed' if removed else 'Not found'}: {args.address}")
            return 0

        if args.cmd == "list":
            rows = await store.get_tracked_wallets()
            print(f"Tracked wallets in {args.db}: {len(rows)}")
            for r in rows:
                main_tag = " [MAIN]" if r["is_main"] else ""
                mint_tag = f" mint={r['source_mint'][:8]}.." if r["source_mint"] else ""
                reason_tag = f" — {r['reason']}" if r["reason"] else ""
                print(
                    f"  [{r['cluster_id']}] {r['label']}{main_tag}: {r['address']}{mint_tag}{reason_tag}"
                )
            return 0
    finally:
        await store.close()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Manage Kintsugi marked bundler wallets DB")
    parser.add_argument(
        "--db",
        default=str(ROOT / "data" / "kintsugi.sqlite"),
        help="Path to kintsugi.sqlite",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("list", help="List all marked wallets")

    p_add = sub.add_parser("add", help="Add or update a marked wallet")
    p_add.add_argument("address", help="Solana base58 wallet address")
    p_add.add_argument("--cluster", default="default", help="Cluster identifier")
    p_add.add_argument("--label", required=True, help="Human-readable label")
    p_add.add_argument("--main", action="store_true", help="Mark as main hub wallet for its cluster")
    p_add.add_argument("--mint", default="", help="Source mint where cluster was discovered")
    p_add.add_argument("--reason", default="", help="Evidence / reason for marking")

    p_rm = sub.add_parser("remove", help="Remove a marked wallet")
    p_rm.add_argument("address", help="Solana base58 wallet address")

    return asyncio.run(_run(parser.parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
