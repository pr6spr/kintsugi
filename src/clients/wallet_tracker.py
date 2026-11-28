from __future__ import annotations

import asyncio
import hashlib
import html
import logging
import time
from dataclasses import dataclass, field
from typing import Any

import httpx
from pydantic import SecretStr

from src.models import SwapEvent, TokenSnapshot
from src.rate_limit import AsyncRateGate

logger = logging.getLogger(__name__)

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_B58_MAP = {ch: idx for idx, ch in enumerate(_B58_ALPHABET)}

# Ed25519 prime field parameters: -x^2 + y^2 = 1 + d*x^2*y^2 (mod p), p = 2^255 - 19
_ED_P = (1 << 255) - 19
_ED_D = (-121665 * pow(121666, _ED_P - 2, _ED_P)) % _ED_P
_SQRT_M1 = pow(2, (_ED_P - 1) // 4, _ED_P)


def b58decode_checked32(raw: str) -> bytes | None:
    clean = (raw or "").strip()
    if not clean:
        return None
    n = 0
    for ch in clean:
        val = _B58_MAP.get(ch)
        if val is None:
            return None
        n = n * 58 + val
    pad = 0
    for ch in clean:
        if ch == "1":
            pad += 1
        else:
            break
    body = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    out = b"\x00" * pad + body
    return out if len(out) == 32 else None


def b58encode(raw: bytes) -> str:
    n = int.from_bytes(raw, "big")
    chars: list[str] = []
    while n > 0:
        n, rem = divmod(n, 58)
        chars.append(_B58_ALPHABET[rem])
    pad = 0
    for byte in raw:
        if byte == 0:
            pad += 1
        else:
            break
    return ("1" * pad) + "".join(reversed(chars))


def _is_on_ed25519_curve(pt: bytes) -> bool:
    if len(pt) != 32:
        return False
    y_int = int.from_bytes(pt, "little")
    sign = (y_int >> 255) & 1
    y = y_int & ((1 << 255) - 1)
    if y >= _ED_P:
        return False
    y2 = (y * y) % _ED_P
    u = (y2 - 1) % _ED_P
    v = (_ED_D * y2 + 1) % _ED_P
    x2 = (u * pow(v, _ED_P - 2, _ED_P)) % _ED_P
    if x2 == 0:
        return sign == 0
    if pow(x2, (_ED_P - 1) // 2, _ED_P) != 1:
        return False
    x = pow(x2, (_ED_P + 3) // 8, _ED_P)
    if (x * x) % _ED_P != x2:
        x = (x * _SQRT_M1) % _ED_P
    if (x * x) % _ED_P != x2:
        return False
    return not (x == 0 and sign == 1)


_ATA_PROGRAM = b58decode_checked32("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL") or b""
_SPL_TOKEN_PROGRAM = b58decode_checked32("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA") or b""
_TOKEN_2022_PROGRAM = b58decode_checked32("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb") or b""
_PDA_MARKER = b"ProgramDerivedAddress"


def derive_ata_address(owner_b58: str, mint_b58: str, token_program_bytes: bytes) -> str | None:
    owner_bytes = b58decode_checked32(owner_b58)
    mint_bytes = b58decode_checked32(mint_b58)
    if owner_bytes is None or mint_bytes is None or len(token_program_bytes) != 32:
        return None
    for nonce in range(255, -1, -1):
        digest = hashlib.sha256(
            owner_bytes
            + token_program_bytes
            + mint_bytes
            + bytes([nonce])
            + _ATA_PROGRAM
            + _PDA_MARKER
        ).digest()
        if not _is_on_ed25519_curve(digest):
            return b58encode(digest)
    return None


@dataclass(frozen=True)
class TrackedWallet:
    label: str
    address: str
    is_main: bool = False
    cluster_id: str = "default"


# On-chain verified 7-wallet cluster controlled by cKJyinejPEiUSM7hGM3Cx7qGuMXPWAqpkasxgG5rmJo
DEFAULT_TRACKED_CLUSTER: tuple[TrackedWallet, ...] = (
    TrackedWallet("Main", "cKJyinejPEiUSM7hGM3Cx7qGuMXPWAqpkasxgG5rmJo", is_main=True, cluster_id="cKJyinej"),
    TrackedWallet("Side #1", "Dvybwf2ENTBxpsPC5sVH4gP8A53czAwMfevGhgap7PnL", cluster_id="cKJyinej"),
    TrackedWallet("Side #2", "3nmwZNiKausGCPaTDELWcfzB1q8xTmYqtFiDfrRKSb84", cluster_id="cKJyinej"),
    TrackedWallet("Side #3", "sULg4a7iA9xYMfpwLCCfzF8Pg92N4usJ4C2GkWksqYA", cluster_id="cKJyinej"),
    TrackedWallet("Side #4", "GWTcHgvRAdSzn23nwaSj1UgP3kiu8KAhm8zsHG91hw8P", cluster_id="cKJyinej"),
    TrackedWallet("Side #5", "HUcYnQCHCojCmWTEHWtNZkMUYoY1yekWJ7HU1Xu6rAdY", cluster_id="cKJyinej"),
    TrackedWallet("Vault", "8u1FHx1VmARGAY8sAre5e4CMdRqi1YLqDXHdJoWxRkLz", cluster_id="cKJyinej"),
)


@dataclass(frozen=True)
class WalletHolding:
    label: str
    address: str
    is_main: bool
    ui_amount: float
    pct_supply: float
    usd_value: float


@dataclass
class TrackedClusterPresence:
    main_address: str
    holders: list[WalletHolding] = field(default_factory=list)
    tape_labels: list[str] = field(default_factory=list)
    tape_buy_usd: float = 0.0
    tape_sell_usd: float = 0.0

    @property
    def is_present(self) -> bool:
        return bool(self.holders) or (
            bool(self.tape_labels) and (self.tape_buy_usd >= 10.0 or self.tape_sell_usd >= 10.0)
        )

    @property
    def total_pct_supply(self) -> float:
        return sum(h.pct_supply for h in self.holders)

    @property
    def total_usd_value(self) -> float:
        return sum(h.usd_value for h in self.holders)

    @property
    def is_bundled_overhang(self) -> bool:
        """
        True when the hostile bundler cluster is splitting bags across >=2 wallets,
        holds >=1.0% of total supply, or is actively trading on the recent swap tape
        while holding a non-dust position.
        """
        return (
            len(self.holders) >= 2
            or self.total_pct_supply >= 1.0
            or (bool(self.holders) and bool(self.tape_labels))
        )

    def format_telegram_html(self, brief: bool = False) -> str | None:
        if not self.is_present:
            return None
        short_main = (
            f"{self.main_address[:4]}..{self.main_address[-4:]}"
            if len(self.main_address) >= 10
            else self.main_address
        )
        link = (
            f'<a href="https://gmgn.ai/sol/address/{html.escape(self.main_address)}">'
            f"{html.escape(short_main)}</a>"
        )
        if self.holders:
            ordered = sorted(
                self.holders,
                key=lambda h: (0 if h.is_main else 1, -h.pct_supply, -h.usd_value),
            )
            usd_str = f" (${self.total_usd_value:,.0f})" if self.total_usd_value >= 1.0 else ""
            if brief:
                names = ", ".join(html.escape(h.label) for h in ordered[:3])
                more = f" +{len(ordered) - 3}" if len(ordered) > 3 else ""
                return (
                    f"🚫 <b>Bundler ({link}):</b> AVOID · "
                    f"<b>{self.total_pct_supply:.2f}%</b>{usd_str} ({names}{more})"
                )
            parts = [f"{html.escape(h.label)} {h.pct_supply:.2f}%" for h in ordered[:3]]
            extra = (
                f" (+{len(ordered) - 3} more)" if len(ordered) > 3 else ""
            )
            breakdown = ", ".join(parts) + extra
            return (
                f"🚫 <b>BUNDLER WARNING ({link}):</b> AVOID · holds "
                f"<b>{self.total_pct_supply:.2f}% supply</b>{usd_str} — {breakdown}"
            )

        names = ", ".join(html.escape(lbl) for lbl in self.tape_labels[:3])
        if brief:
            return f"⚠️ <b>Bundler ({link}):</b> Exited on tape ({names})"
        return (
            f"⚠️ <b>BUNDLER WARNING ({link}):</b> Dumped/Exited on tape "
            f"(${self.tape_buy_usd:,.0f} buy / ${self.tape_sell_usd:,.0f} sell via {names})"
        )


def parse_extra_tracked_wallets(raw: str) -> list[TrackedWallet]:
    out: list[TrackedWallet] = []
    if not raw or not raw.strip():
        return out
    for idx, chunk in enumerate(raw.split(","), start=1):
        item = chunk.strip()
        if not item:
            continue
        if ":" in item:
            lbl, addr = item.split(":", 1)
            lbl_clean = lbl.strip() or f"Extra #{idx}"
            addr_clean = addr.strip()
        else:
            lbl_clean = f"Extra #{idx}"
            addr_clean = item
        if b58decode_checked32(addr_clean) is not None:
            out.append(TrackedWallet(label=lbl_clean, address=addr_clean, is_main=False))
    return out


class TrackedWalletChecker:
    """
    Zero-Birdeye-CU cluster detector for tracked smart/manipulator wallets.
    Combines:
      1) Single-RPC-call `getMultipleAccounts` across deterministic SPL + Token-2022 ATAs
      2) Recent swap-tape attribution (catches fast buy-and-dump exits)
    Never logs RPC URLs or credentials.
    """

    TAPE_CACHE_TTL_SEC = 900.0
    MIN_HOLDING_PCT_SUPPLY = 0.05  # >= 0.05% supply (500k on 1B) ignores dust spam airdrops
    MIN_HOLDING_USD = 5.0          # or >= $5 USD position
    RPC_MULTI_ACCOUNT_LIMIT = 100  # Solana RPC getMultipleAccounts max keys per call

    def __init__(
        self,
        rpc_url: SecretStr,
        rate_gate: AsyncRateGate,
        http_client: httpx.AsyncClient | None = None,
        enabled: bool = True,
        wallets: tuple[TrackedWallet, ...] | list[TrackedWallet] | None = None,
        extra_wallets_raw: str = "",
    ) -> None:
        self._rpc_url = rpc_url
        self._gate = rate_gate
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=6.0)
        self._enabled = enabled
        self._extra_wallets_raw = extra_wallets_raw

        base = list(wallets) if wallets is not None else list(DEFAULT_TRACKED_CLUSTER)
        self._set_wallets(base, include_extra=True)
        # mint -> (expires_monotonic, labels, buy_usd, sell_usd)
        self._tape_cache: dict[str, tuple[float, list[str], float, float]] = {}

    def _set_wallets(
        self, base_wallets: list[TrackedWallet], *, include_extra: bool = True
    ) -> None:
        merged: list[TrackedWallet] = []
        seen: set[str] = set()
        for w in base_wallets:
            if w.address and w.address not in seen and b58decode_checked32(w.address) is not None:
                merged.append(w)
                seen.add(w.address)
        if include_extra and self._extra_wallets_raw:
            for ew in parse_extra_tracked_wallets(self._extra_wallets_raw):
                if ew.address not in seen:
                    merged.append(ew)
                    seen.add(ew.address)
        self._wallets: tuple[TrackedWallet, ...] = tuple(merged)
        self._by_address: dict[str, TrackedWallet] = {w.address: w for w in self._wallets}
        self._cluster_mains: dict[str, str] = {}
        for w in self._wallets:
            if w.is_main and w.cluster_id not in self._cluster_mains:
                self._cluster_mains[w.cluster_id] = w.address
        self._main_address: str = next(
            (w.address for w in self._wallets if w.is_main),
            self._wallets[0].address if self._wallets else "",
        )

    async def hydrate_from_store(self, store: Any) -> int:
        """
        Seed DEFAULT_TRACKED_CLUSTER into SQLite `tracked_wallets` (INSERT OR IGNORE)
        and load all marked wallets from the DB into memory.
        """
        if store is None:
            return len(self._wallets)
        seed_rows = [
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
        await store.seed_tracked_wallets(seed_rows)
        rows = await store.get_tracked_wallets()
        loaded = [
            TrackedWallet(
                label=str(r["label"]),
                address=str(r["address"]),
                is_main=bool(r["is_main"]),
                cluster_id=str(r.get("cluster_id") or "default"),
            )
            for r in rows
        ]
        if loaded:
            self._set_wallets(loaded, include_extra=True)
        return len(self._wallets)

    @property
    def enabled(self) -> bool:
        val = self._rpc_url.get_secret_value()
        return bool(
            self._enabled
            and self._wallets
            and val
            and "your-key" not in val
            and "[REDACTED]" not in val
        )

    @property
    def wallet_count(self) -> int:
        return len(self._wallets)

    @property
    def addresses(self) -> frozenset[str]:
        return frozenset(self._by_address.keys())

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def record_recent_swaps(self, mint: str, swaps: list[SwapEvent]) -> None:
        if not mint or not swaps or not self._by_address:
            return
        now_m = time.monotonic()
        if len(self._tape_cache) > 500:
            self._tape_cache = {
                k: v for k, v in self._tape_cache.items() if v[0] > now_m
            }
        matched_labels: list[str] = []
        buy_usd = 0.0
        sell_usd = 0.0
        for s in swaps:
            tw = self._by_address.get((s.owner or "").strip())
            if tw is None:
                continue
            if tw.label not in matched_labels:
                matched_labels.append(tw.label)
            if s.side == "buy":
                buy_usd += max(0.0, s.volume_usd)
            elif s.side == "sell":
                sell_usd += max(0.0, s.volume_usd)
        if matched_labels:
            self._tape_cache[mint] = (
                now_m + self.TAPE_CACHE_TTL_SEC,
                matched_labels,
                buy_usd,
                sell_usd,
            )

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
                    timeout=3.5,
                )
                if resp.status_code != 200:
                    return None
                body = resp.json()
                return (body or {}).get("result")
            except Exception as exc:
                logger.debug("Wallet tracker RPC %s skipped: %s", method, type(exc).__name__)
                return None

    async def _resolve_total_supply(self, mint: str, snap: TokenSnapshot) -> float:
        if snap.usd_price > 0.0 and snap.mcap > 0.0:
            derived = snap.mcap / snap.usd_price
            if 1_000.0 <= derived <= 1e16:
                return derived
        res = await self._rpc_call("getTokenSupply", [mint])
        val = (res or {}).get("value") if isinstance(res, dict) else None
        if isinstance(val, dict):
            ui = val.get("uiAmount")
            if ui is not None:
                try:
                    f_ui = float(ui)
                    if f_ui > 0.0:
                        return f_ui
                except (TypeError, ValueError):
                    pass
        return 1_000_000_000.0

    async def check_mint(self, mint: str, snap: TokenSnapshot) -> TrackedClusterPresence:
        presence = TrackedClusterPresence(main_address=self._main_address)
        cached = self._tape_cache.get(mint)
        if cached and cached[0] > time.monotonic():
            _, labels, buy_usd, sell_usd = cached
            presence.tape_labels = list(labels)
            presence.tape_buy_usd = buy_usd
            presence.tape_sell_usd = sell_usd

        if not self.enabled or b58decode_checked32(mint) is None:
            return presence

        ata_queries: list[tuple[TrackedWallet, str]] = []
        for w in self._wallets:
            spl_ata = derive_ata_address(w.address, mint, _SPL_TOKEN_PROGRAM)
            if spl_ata:
                ata_queries.append((w, spl_ata))
            t22_ata = derive_ata_address(w.address, mint, _TOKEN_2022_PROGRAM)
            if t22_ata:
                ata_queries.append((w, t22_ata))

        if not ata_queries:
            return presence

        raw_balances: dict[str, float] = {}
        chunk_size = self.RPC_MULTI_ACCOUNT_LIMIT
        for start in range(0, len(ata_queries), chunk_size):
            batch = ata_queries[start : start + chunk_size]
            try:
                res = await asyncio.wait_for(
                    self._rpc_call(
                        "getMultipleAccounts",
                        [[ata for _, ata in batch], {"encoding": "jsonParsed"}],
                    ),
                    timeout=4.0,
                )
            except asyncio.TimeoutError:
                continue

            values = (res or {}).get("value") if isinstance(res, dict) else None
            if not isinstance(values, list) or len(values) != len(batch):
                continue

            for (w, _), acct in zip(batch, values):
                if not acct or not isinstance(acct, dict):
                    continue
                info = (((acct.get("data") or {}).get("parsed") or {}).get("info") or {})
                tok_amt = info.get("tokenAmount") or {}
                ui_raw = tok_amt.get("uiAmount")
                if ui_raw is None:
                    try:
                        ui_val = float(tok_amt.get("uiAmountString") or 0.0)
                    except (TypeError, ValueError):
                        ui_val = 0.0
                else:
                    ui_val = float(ui_raw)
                if ui_val > 0.0:
                    raw_balances[w.address] = raw_balances.get(w.address, 0.0) + ui_val

        if not raw_balances:
            return presence

        total_supply = await self._resolve_total_supply(mint, snap)
        holders: list[WalletHolding] = []
        for w in self._wallets:
            amt = raw_balances.get(w.address, 0.0)
            if amt <= 0.0:
                continue
            pct = (amt / total_supply) * 100.0 if total_supply > 0.0 else 0.0
            if snap.usd_price > 0.0:
                usd_val = amt * snap.usd_price
            elif snap.mcap > 0.0 and total_supply > 0.0:
                usd_val = (amt / total_supply) * snap.mcap
            else:
                usd_val = 0.0
            if pct >= self.MIN_HOLDING_PCT_SUPPLY or usd_val >= self.MIN_HOLDING_USD:
                holders.append(
                    WalletHolding(
                        label=w.label,
                        address=w.address,
                        is_main=w.is_main,
                        ui_amount=amt,
                        pct_supply=pct,
                        usd_value=usd_val,
                    )
                )

        presence.holders = holders
        if holders:
            top_holder = max(holders, key=lambda h: (h.pct_supply, h.usd_value))
            top_meta = self._by_address.get(top_holder.address)
            if top_meta is not None:
                presence.main_address = self._cluster_mains.get(
                    top_meta.cluster_id, top_holder.address
                )
            logger.info(
                "TRACKED CLUSTER MATCH on %s (%s): total=%.2f%% ($%.0f) across %s",
                snap.symbol or mint[:8],
                mint,
                presence.total_pct_supply,
                presence.total_usd_value,
                ", ".join(f"{h.label}={h.pct_supply:.2f}%" for h in holders),
            )
        return presence
