from __future__ import annotations

import asyncio
import logging
from typing import Any
import httpx
from pydantic import SecretStr

from src.models import SwapEvent
from src.rate_limit import AsyncRateGate

logger = logging.getLogger(__name__)

# Known retail Solana trading terminal fee recipients / router programs
# used to distinguish organic multi-terminal human buying from uniform raw sniper bots.
# Every entry below is a verified mainnet pubkey (Pump.fun protocol fee accounts excluded).
TERMINAL_ACCOUNT_MAP: dict[str, str] = {
    # Axiom router / execution programs
    "AxiomfHaWDemCFBLBayqnEnNwE6b7B2Qz3UmzMpgbMG6": "axiom",
    "AxiomxSitiyXyPjKgJ9XSrdhsydtZsskZTEDam3PxKcC": "axiom",
    # Photon fee vault & routing program
    "AVUCZyuT35YSuj4RH7fwiyPu82Djn2Hfg7y2ND2XcnZH": "photon",
    "BSfD6SHZigAfDWSjzD5Q41jw8LmKwtmjskPH9XW1mrRW": "photon",
    # Trojan fee vault & router
    "9yMwSPk9mrXSN7yDHUuZurAh1sjbJsfpUqjZ7SvVtdco": "trojan",
    "tro46jTMkb56A3wPepo5HT7JcvX9wFWvR8VaGZMBipq": "trojan",
    # BullX fee / router accounts
    "9RYJ3qr5eU5xAooqVcbmdeusjcXYJL5jheqqxuGGa3GV": "bullx",
    "F4hJ3Ee3c5UuaorKamf3NLMnffhDV3cZJm3bN83B8L1V": "bullx",
    # Bloom fee vault & router program
    "7HeD6sLLqAnKVRuSfc1Ko3BSPMNKWgGTiWLKXJF31vKM": "bloom",
    "b1oomGGqPKGD6errbyfbVMBuzSC8WtAAYo8MwNafWW1": "bloom",
    # GMGN fee / router account
    "BB5dnY55FXS1e1NXqZDwCzgdYJdMCj3B92PU6Q5Fb6DT": "gmgn",
    # Jupiter v6 Aggregator / Ultra
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4": "jupiter",
}

WSOL_MINT = "So11111111111111111111111111111111111111112"
QUOTE_MINTS: frozenset[str] = frozenset(
    {
        WSOL_MINT,
        "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
        "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
    }
)


def _parse_ui_token_amount(tok_amt: Any) -> float:
    if not isinstance(tok_amt, dict):
        return 0.0
    raw = tok_amt.get("uiAmount")
    if raw is not None:
        try:
            return float(raw)
        except (TypeError, ValueError):
            pass
    raw_str = tok_amt.get("uiAmountString")
    if raw_str is not None:
        try:
            return float(raw_str)
        except (TypeError, ValueError):
            pass
    raw_int = tok_amt.get("amount")
    decimals = tok_amt.get("decimals")
    if raw_int is not None and decimals is not None:
        try:
            return float(raw_int) / (10 ** int(decimals))
        except (TypeError, ValueError):
            pass
    return 0.0


class SolanaRpcFallback:
    """
    Lightweight Alchemy Solana JSON-RPC fallback used ONLY when:
    1) BIRDEYE_API_KEY is not yet configured (or daily CU cap hits 100%), OR
    2) Jupiter `firstPool.createdAt` is null on an ancient SPL token.
    Never logs the RPC URL (which contains the API key path).
    """

    def __init__(
        self,
        rpc_url: SecretStr,
        rate_gate: AsyncRateGate,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._rpc_url = rpc_url
        self._gate = rate_gate
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=10.0)

    @property
    def enabled(self) -> bool:
        val = self._rpc_url.get_secret_value()
        return bool(val and "your-key" not in val and "[REDACTED]" not in val)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def _rpc_call(self, method: str, params: list[Any]) -> Any:
        if not self.enabled:
            return None
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        }
        async with self._gate.acquire():
            try:
                resp = await self._client.post(
                    self._rpc_url.get_secret_value(),
                    json=payload,
                    headers={"Content-Type": "application/json"},
                )
                if resp.status_code == 429:
                    logger.warning("RPC 429 rate limit on %s", method)
                    return None
                resp.raise_for_status()
                body = resp.json()
                return body.get("result") if isinstance(body, dict) else None
            except (httpx.HTTPError, ValueError) as exc:
                logger.warning("RPC error on %s: %s", method, type(exc).__name__)
                return None

    async def resolve_pool_or_vault(
        self,
        mint: str,
        graduated_pool: str | None = None,
        first_pool_id: str | None = None,
    ) -> str | None:
        if graduated_pool and graduated_pool != mint:
            return graduated_pool
        if first_pool_id and first_pool_id != mint:
            return first_pool_id

        # Universal fallback: largest SPL token account for a sub-$22k token is its pool/curve vault
        res = await self._rpc_call("getTokenLargestAccounts", [mint])
        values = (res or {}).get("value") if isinstance(res, dict) else None
        if isinstance(values, list) and values:
            top = values[0]
            if isinstance(top, dict) and top.get("address"):
                return str(top["address"])
        return None

    async def get_recent_activity_swaps(
        self,
        mint: str,
        graduated_pool: str | None = None,
        first_pool_id: str | None = None,
        limit: int = 30,
    ) -> tuple[list[SwapEvent], bool]:
        """
        Fetches recent transaction timestamps touching the token's primary pool/vault.
        Since raw signatures don't carry USD values without heavy getTransaction calls,
        successful non-errored txs are assigned nominal meaningful USD ($10) so the
        flatline timestamp delta can still be verified accurately at 0 Birdeye CUs.
        """
        if not self.enabled:
            return [], False

        target = await self.resolve_pool_or_vault(mint, graduated_pool, first_pool_id)
        if not target:
            return [], False

        rows = await self._rpc_call(
            "getSignaturesForAddress", [target, {"limit": min(50, max(5, limit))}]
        )
        if not isinstance(rows, list):
            return [], False

        events: list[SwapEvent] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            if row.get("err") is not None:
                continue
            bt = row.get("blockTime")
            if bt is None:
                continue
            try:
                ts = float(bt)
            except (TypeError, ValueError):
                continue
            sig = str(row.get("signature") or "").strip()
            events.append(
                SwapEvent(
                    tx_hash=sig,
                    timestamp=ts,
                    volume_usd=10.0,  # Above $5 dust floor for timestamp gap calculation
                    side="unknown",
                    owner="",
                )
            )
        events.sort(key=lambda e: e.timestamp, reverse=True)
        return events, True

    async def get_wallets_sol_balances(
        self, addresses: list[str]
    ) -> dict[str, float]:
        """
        Fetches native SOL balances for up to 20 buyer wallets in a SINGLE
        `getMultipleAccounts` RPC call (~20 Alchemy CU total, gated by `self._gate`).
        """
        if not self.enabled or not addresses:
            return {}
        seen: set[str] = set()
        clean: list[str] = []
        for raw in addresses:
            addr = (raw or "").strip()
            if addr and addr not in seen:
                seen.add(addr)
                clean.append(addr)
                if len(clean) >= 20:
                    break
        if not clean:
            return {}

        res = await self._rpc_call(
            "getMultipleAccounts",
            [clean, {"encoding": "base64", "dataSlice": {"offset": 0, "length": 0}}],
        )
        values = (res or {}).get("value") if isinstance(res, dict) else None
        if not isinstance(values, list):
            return {}

        has_lamports_telemetry = any(
            isinstance(item, dict) and item.get("lamports") is not None
            for item in values
        )
        if not has_lamports_telemetry:
            return {}

        balances: dict[str, float] = {}
        for addr, item in zip(clean, values):
            if item is None:
                # Uninitialized / emptied 0-lamport account alongside valid account responses
                balances[addr] = 0.0
                continue
            if isinstance(item, dict) and item.get("lamports") is not None:
                lamports = item.get("lamports")
                try:
                    balances[addr] = max(0.0, float(lamports) / 1e9)
                except (TypeError, ValueError):
                    continue
        return balances

    async def get_wallet_funding_root(self, address: str) -> str:
        """
        Resolves the 1-hop SOL funder of `address` by inspecting its oldest
        visible signature (capped to 20 signatures) via `getTransaction`.
        Inspects both top-level and inner instructions (`meta.innerInstructions`)
        for explicit SOL funding transfers to `address`. Only falls back to
        `accountKeys[0]` when `len(sigs) < 20` (confirming we reached the
        wallet's creation transaction) so mature wallets never trigger
        false-positive Sybil clustering on unrelated fee-payers.
        Strictly gated by `self._gate`; invoked ONLY on pre-fire candidates.
        """
        clean = (address or "").strip()
        if not self.enabled or not clean:
            return ""
        sigs = await self._rpc_call(
            "getSignaturesForAddress", [clean, {"limit": 20}]
        )
        if not isinstance(sigs, list) or not sigs:
            return ""
        reached_wallet_origin = len(sigs) < 20
        oldest_sig = ""
        for row in reversed(sigs):
            if isinstance(row, dict) and row.get("err") is None and row.get("signature"):
                oldest_sig = str(row["signature"]).strip()
                break
        if not oldest_sig:
            return ""

        tx = await self._rpc_call(
            "getTransaction",
            [
                oldest_sig,
                {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0},
            ],
        )
        if not isinstance(tx, dict):
            return ""
        msg = (tx.get("transaction") or {}).get("message") or {}
        all_instructions: list[Any] = list(msg.get("instructions") or [])
        inner_groups = (tx.get("meta") or {}).get("innerInstructions") or []
        if isinstance(inner_groups, list):
            for grp in inner_groups:
                if isinstance(grp, dict) and isinstance(grp.get("instructions"), list):
                    all_instructions.extend(grp["instructions"])

        for ix in all_instructions:
            if not isinstance(ix, dict):
                continue
            parsed = ix.get("parsed")
            if isinstance(parsed, dict) and parsed.get("type") in (
                "transfer",
                "transferWithSeed",
                "createAccount",
                "createAccountWithSeed",
            ):
                info = parsed.get("info") or {}
                dst = str(info.get("destination") or info.get("newAccount") or "").strip()
                src = str(info.get("source") or "").strip()
                if dst == clean and src and src != clean:
                    return src

        if reached_wallet_origin:
            account_keys = msg.get("accountKeys") or []
            if account_keys:
                first = account_keys[0]
                payer = (
                    str(first.get("pubkey") or "").strip()
                    if isinstance(first, dict)
                    else str(first).strip()
                )
                if payer and payer != clean and payer not in TERMINAL_ACCOUNT_MAP:
                    return payer
        return ""

    async def classify_tx_terminals(
        self, signatures: list[str], max_txs: int = 5
    ) -> dict[str, int]:
        """
        Inspects up to `max_txs` ignition buy transactions via `getTransaction`
        and counts known retail trading terminals (Axiom, Photon, Trojan, BullX,
        Bloom, GMGN, Jupiter) vs. unidentified raw bots (`unknown`).
        """
        if not self.enabled or not signatures or max_txs <= 0:
            return {}
        counts: dict[str, int] = {}
        seen: set[str] = set()
        picked: list[str] = []
        for s in signatures:
            sig = (s or "").strip()
            if sig and sig not in seen:
                seen.add(sig)
                picked.append(sig)
                if len(picked) >= max_txs:
                    break

        for sig in picked:
            tx = await self._rpc_call(
                "getTransaction",
                [
                    sig,
                    {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0},
                ],
            )
            if not isinstance(tx, dict):
                continue
            msg = (tx.get("transaction") or {}).get("message") or {}
            raw_keys = msg.get("accountKeys") or []
            loaded = (tx.get("meta") or {}).get("loadedAddresses") or {}
            all_keys: list[str] = []
            for entry in raw_keys:
                if isinstance(entry, dict):
                    pk = str(entry.get("pubkey") or "").strip()
                else:
                    pk = str(entry).strip()
                if pk:
                    all_keys.append(pk)
            for group in ("writable", "readonly"):
                for pk in loaded.get(group) or []:
                    if pk:
                        all_keys.append(str(pk).strip())

            matched_terminal = "unknown"
            for pk in all_keys:
                term = TERMINAL_ACCOUNT_MAP.get(pk)
                if term:
                    matched_terminal = term
                    if term != "jupiter":
                        break
            counts[matched_terminal] = counts.get(matched_terminal, 0) + 1
        return counts

    async def parse_wallet_token_buys(
        self, signature: str, wallet: str, *, retry_delay_sec: float = 0.6
    ) -> list[tuple[str, float, float]]:
        """
        Inspects a confirmed transaction via `getTransaction(jsonParsed, commitment=confirmed)`
        and returns `[(mint, token_ui_delta, sol_spent)]` for every non-quote SPL/Token-2022
        mint whose balance owned by `wallet` increased. Computes `sol_spent` from combined
        native SOL + WSOL inventory delta so both direct-SOL and WSOL-ATA swaps work.
        Retries once briefly if RPC returns `null` due to WSS-to-HTTP indexing lag.
        Strictly gated by `self._gate`; never logs RPC URLs.
        """
        sig = (signature or "").strip()
        owner = (wallet or "").strip()
        if not self.enabled or not sig or not owner:
            return []

        tx_params = [
            sig,
            {
                "encoding": "jsonParsed",
                "maxSupportedTransactionVersion": 0,
                "commitment": "confirmed",
            },
        ]
        tx = await self._rpc_call("getTransaction", tx_params)
        if tx is None and retry_delay_sec > 0.0:
            await asyncio.sleep(retry_delay_sec)
            tx = await self._rpc_call("getTransaction", tx_params)
        if not isinstance(tx, dict):
            return []
        meta = tx.get("meta")
        if not isinstance(meta, dict) or meta.get("err") is not None:
            return []

        pre_by_mint: dict[str, float] = {}
        for entry in meta.get("preTokenBalances") or []:
            if not isinstance(entry, dict):
                continue
            if str(entry.get("owner") or "").strip() != owner:
                continue
            mint = str(entry.get("mint") or "").strip()
            if not mint:
                continue
            pre_by_mint[mint] = pre_by_mint.get(mint, 0.0) + _parse_ui_token_amount(
                entry.get("uiTokenAmount")
            )

        post_by_mint: dict[str, float] = {}
        for entry in meta.get("postTokenBalances") or []:
            if not isinstance(entry, dict):
                continue
            if str(entry.get("owner") or "").strip() != owner:
                continue
            mint = str(entry.get("mint") or "").strip()
            if not mint:
                continue
            post_by_mint[mint] = post_by_mint.get(mint, 0.0) + _parse_ui_token_amount(
                entry.get("uiTokenAmount")
            )

        bought: list[tuple[str, float]] = []
        for mint in sorted(set(pre_by_mint) | set(post_by_mint)):
            if mint in QUOTE_MINTS:
                continue
            delta = post_by_mint.get(mint, 0.0) - pre_by_mint.get(mint, 0.0)
            if delta > 0.0:
                bought.append((mint, delta))
        if not bought:
            return []

        msg = (tx.get("transaction") or {}).get("message") or {}
        raw_keys = msg.get("accountKeys") or []
        loaded = meta.get("loadedAddresses") or {}
        all_keys: list[str] = []
        for entry in raw_keys:
            pk = (
                str(entry.get("pubkey") or "").strip()
                if isinstance(entry, dict)
                else str(entry).strip()
            )
            all_keys.append(pk)
        for group in ("writable", "readonly"):
            for pk in loaded.get(group) or []:
                all_keys.append(str(pk).strip())

        pre_bals = meta.get("preBalances") or []
        post_bals = meta.get("postBalances") or []
        native_sol_delta = 0.0
        try:
            owner_idx = all_keys.index(owner)
        except ValueError:
            owner_idx = -1
        if 0 <= owner_idx < len(pre_bals) and owner_idx < len(post_bals):
            try:
                fee = float(meta.get("fee") or 0) if owner_idx == 0 else 0.0
                native_sol_delta = (
                    float(pre_bals[owner_idx]) - float(post_bals[owner_idx]) - fee
                ) / 1e9
            except (TypeError, ValueError):
                native_sol_delta = 0.0

        wsol_delta = pre_by_mint.get(WSOL_MINT, 0.0) - post_by_mint.get(WSOL_MINT, 0.0)
        total_sol_spent = max(0.0, native_sol_delta + wsol_delta)
        per_mint_sol = round(total_sol_spent / len(bought), 6)
        return [(mint, delta, per_mint_sol) for mint, delta in bought]

    async def get_token_balances_batch(
        self, ata_pubkeys: list[str]
    ) -> dict[str, float]:
        """
        Batches up to 100 SPL / Token-2022 ATA pubkeys per `getMultipleAccounts`
        RPC call (`encoding="jsonParsed"`) and returns `{ata: ui_amount}`.
        Closed/uninitialized ATAs returned as `null` in a valid RPC response map to `0.0`.
        Failed/timed-out chunks are omitted (never coerced to `0.0`) so transient RPC
        errors never trigger false dump warnings.
        """
        if not self.enabled or not ata_pubkeys:
            return {}
        seen: set[str] = set()
        clean: list[str] = []
        for raw in ata_pubkeys:
            addr = (raw or "").strip()
            if addr and addr not in seen:
                seen.add(addr)
                clean.append(addr)
        if not clean:
            return {}

        balances: dict[str, float] = {}
        chunk_size = 100
        for start in range(0, len(clean), chunk_size):
            chunk = clean[start : start + chunk_size]
            res = await self._rpc_call(
                "getMultipleAccounts",
                [chunk, {"encoding": "jsonParsed", "commitment": "confirmed"}],
            )
            values = (res or {}).get("value") if isinstance(res, dict) else None
            if not isinstance(values, list) or len(values) != len(chunk):
                continue
            for ata, acct in zip(chunk, values):
                if acct is None:
                    balances[ata] = 0.0
                    continue
                if isinstance(acct, dict):
                    data = acct.get("data")
                    parsed = data.get("parsed") if isinstance(data, dict) else None
                    info = parsed.get("info") if isinstance(parsed, dict) else None
                    tok_amt = info.get("tokenAmount") if isinstance(info, dict) else None
                    balances[ata] = (
                        max(0.0, _parse_ui_token_amount(tok_amt))
                        if isinstance(tok_amt, dict)
                        else 0.0
                    )
        return balances
