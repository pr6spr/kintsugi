from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import hashlib
import logging
import time
from typing import Any
import httpx

from src.clients.jupiter import parse_iso_ts
from src.models import SilenceAuditResult, SwapEvent, TokenSnapshot
from src.rate_limit import AsyncRateGate
from src.state import StateStore

logger = logging.getLogger(__name__)

# Canonical Swap event topic0 hashes on Robinhood Chain (chainId = 4663)
TOPIC_SWAP_V2 = "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822"
TOPIC_SWAP_V3 = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
TOPIC_SWAP_V4 = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
TOPIC_TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
ALL_SWAP_TOPICS = [TOPIC_SWAP_V2, TOPIC_SWAP_V3, TOPIC_SWAP_V4]

ZERO_ADDR = "0x0000000000000000000000000000000000000000"
ROBINHOOD_WETH = "0x0bd7d308f8e1639fab988df18a8011f41eacad73"
ROBINHOOD_USDG = "0x5fc5360d0400a0fd4f2af552add042d716f1d168"
ROBINHOOD_NVDA = "0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec"

# Quote / tokenized-equity / stablecoin tickers excluded as base meme candidates
EXCLUDED_BASE_SYMBOLS: frozenset[str] = frozenset(
    {
        "ETH",
        "WETH",
        "USDG",
        "USDC",
        "USDT",
        "DAI",
        "USDE",
        "FRAX",
        "NVDA",
        "NVDAX",
        "SPY",
        "SPYX",
        "SPCX",
        "QQQ",
        "QQQX",
        "TSLA",
        "TSLAX",
        "AAPL",
        "AAPLX",
        "HOOD",
        "HOODX",
        "MSTR",
        "MSTRX",
        "COIN",
        "COINX",
        "MSFT",
        "MSFTX",
        "AMZN",
        "AMZNX",
        "GOOGL",
        "GOOG",
        "META",
        "BTC",
        "WBTC",
        "CBBTC",
        "TBTC",
    }
)

EXCLUDED_BASE_ADDRESSES: frozenset[str] = frozenset(
    {
        ZERO_ADDR,
        ROBINHOOD_WETH,
        ROBINHOOD_USDG,
        ROBINHOOD_NVDA,
    }
)

DEAD_OWNER_ADDRS: frozenset[str] = frozenset(
    {
        ZERO_ADDR,
        "0x000000000000000000000000000000000000dead",
        "0x0000000000000000000000000000000000000001",
    }
)
EIP1967_IMPL_SLOT = (
    "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"
)

# Verified Robinhood Chain (chainId = 4663) Launchpad Registry:
#   - EIP-1167 minimal-proxy clone implementations (Flap.sh ...7777, 5555-v4 ...5555)
#   - Canonical EVM opcode skeleton hashes (invariant to Solidity `immutable` PUSH args)
#   - On-chain Launchpad Factory deployer contracts
KNOWN_LAUNCHPAD_DEX_PREFIXES: tuple[str, ...] = (
    "flapsh",
    "abyss",
    "up-",
    "lemon",
    "robinpump",
    "robinfun",
)

KNOWN_LAUNCHPAD_EIP1167_IMPLS: dict[str, str] = {
    "0x7777c8743c88b3aff3cf262135bef2c8b2e83333": "flap.sh",
    "0x9c71b8d8ce3152ad24afb628ee091039e6777750": "5555-v4",
}

KNOWN_LAUNCHPAD_SKELETONS: dict[str, str] = {
    "07cc388181a4": "robinhood-v4",
    "03b34f94470d": "lemon.fun",
    "175f50b89ffb": "lemon.fun-og",
    "d1e131752c0f": "lemon.fun-v2",
    "d7d5d3a8da9e": "1e18-v4",
    "78ac78062463": "fobo.fun",
    "71189ecf5cb2": "clanker-v4",
    "3951419424be": "0000-v4",
    "948b20672c09": "hood-curve-v4",
    "7752007555b8": "robin.fun",
    "c73898cd18d2": "hood-v4",
    "746efdeda95b": "abyss",
}

KNOWN_LAUNCHPAD_FACTORIES: dict[str, str] = {
    "0xe33e9e479df8802cb0866d5d05258bec4cf62948": "robinhood-v4",
    "0xa5aab3f0c6eeadf30ef1d3eb997108e976351feb": "lemon.fun",
    "0xd9ec2db5f3d1b236843925949fe5bd8a3836fccb": "lemon.fun-og",
    "0x2ba793fd69bf251fd1af90b576be8b9fa6be46db": "lemon.fun-v2",
    "0x26605f322f7ff986f381bb9a6e3f5dab0beaeb09": "flap.sh",
    "0xd7e538e98a208fd19e46bc549ff4710c33664e18": "fobo.fun",
    "0x1eef016f22a943abc7dd11422edee9d235942104": "1e18-v4",
    "0x8660a7f019c7943b0b0a91b8e39aff3b6db6ae62": "5555-v4",
    "0xabea69101b2a19347a34339f24cad8b9523e9c29": "up",
    "0xaf3fdc499b3717ebe8ad51b66ba78cb083552351": "abyss",
    "0x0000ffffbe8efe702c8703ae3477ff5de3d319c0": "clanker-v4",
    "0x8c43801fe498b9c400f1d376198727ecf8afcac6": "0000-v4",
    "0x73d84bdbb1983fa7ed8fcbce40bc308997ced120": "hood-curve-v4",
    "0xd952a74c85a2221a7dab185c62cfd7eba8c94afc": "robin.fun",
    "0x1adc11df80382e22e14ad904563038043fcdd10b": "hood-v4",
}


def evm_opcode_skeleton_hash(code_hex: str) -> tuple[str, int]:
    """
    Computes a factory-invariant 12-hex SHA-256 fingerprint of EVM runtime bytecode
    by stripping Solidity CBOR metadata and `PUSH1..PUSH32` immediate operands.
    """
    clean = (code_hex or "").removeprefix("0x").removeprefix("0X")
    if len(clean) % 2 == 1:
        clean = "0" + clean
    try:
        raw = bytes.fromhex(clean)
    except ValueError:
        return ("invalid", 0)
    if not raw:
        return ("empty", 0)

    end = len(raw)
    if end > 43 and raw[-2:] == b"\x00\x33":
        meta_len = int.from_bytes(raw[-2:], "big")
        if 30 <= meta_len <= 90 and end > meta_len + 2:
            end -= meta_len + 2

    opcodes = bytearray()
    i = 0
    while i < end:
        op = raw[i]
        opcodes.append(op)
        if 0x60 <= op <= 0x7F:
            i += 1 + (op - 0x5F)
        else:
            i += 1
    return (hashlib.sha256(bytes(opcodes)).hexdigest()[:12], len(raw))


def _addr_from_word(hex_data: Any) -> str:
    if not isinstance(hex_data, str) or len(hex_data) < 42:
        return ZERO_ADDR
    clean = hex_data.removeprefix("0x").removeprefix("0X")
    if len(clean) < 40:
        return ZERO_ADDR
    return ("0x" + clean[-40:]).lower()


def is_excluded_robinhood_base(address: str, symbol: str) -> bool:
    addr_l = (address or "").strip().lower()
    sym_u = (symbol or "").strip().upper()
    if not addr_l or not addr_l.startswith("0x") or len(addr_l) != 42:
        return True
    if addr_l in EXCLUDED_BASE_ADDRESSES:
        return True
    return sym_u in EXCLUDED_BASE_SYMBOLS


def _s256(hex_word: str) -> int:
    val = int(hex_word, 16)
    return val - (1 << 256) if val >= (1 << 255) else val


def decode_swap_pool_deltas(topic0: str, data_hex: str) -> tuple[int, int] | None:
    """
    Normalizes V2, V3, and V4 Swap event `data` into pool-perspective signed deltas
    `(pool_delta0, pool_delta1)`:
      - `pool_delta < 0` => token left the pool (user BOUGHT that token)
      - `pool_delta > 0` => token entered the pool (user SOLD that token)
    """
    raw = (data_hex or "").removeprefix("0x").removeprefix("0X")
    t0 = topic0.lower()
    if t0 == TOPIC_SWAP_V2:
        if len(raw) < 256:
            return None
        a0_in = int(raw[0:64], 16)
        a1_in = int(raw[64:128], 16)
        a0_out = int(raw[128:192], 16)
        a1_out = int(raw[192:256], 16)
        return (a0_in - a0_out, a1_in - a1_out)
    if t0 == TOPIC_SWAP_V3:
        if len(raw) < 128:
            return None
        return (_s256(raw[0:64]), _s256(raw[64:128]))
    if t0 == TOPIC_SWAP_V4:
        if len(raw) < 128:
            return None
        # Uniswap v4 emits caller-perspective BalanceDelta (<0 paid into PM, >0 received from PM)
        return (-_s256(raw[0:64]), -_s256(raw[64:128]))
    return None


@dataclass(slots=True)
class RawPoolSwap:
    pool_key: str
    tx_hash: str
    block_number: int
    timestamp: float
    pool_delta0: int
    pool_delta1: int
    sender_hint: str = ""


@dataclass(slots=True)
class RobinhoodPoolMeta:
    pool_key: str
    base_token: str
    quote_token: str
    base_symbol: str
    base_name: str
    quote_symbol: str
    dex_id: str
    base_decimals: int = 18
    quote_decimals: int = 18
    created_at_ts: float | None = None
    fdv_usd: float = 0.0
    liquidity_usd: float = 0.0
    price_usd: float = 0.0
    price_change_5m: float = 0.0
    price_change_1h: float = 0.0
    price_change_6h: float = 0.0
    price_change_24h: float = 0.0
    vol_5m_dex: float = 0.0
    vol_1h_dex: float = 0.0
    vol_6h_dex: float = 0.0
    vol_24h_dex: float = 0.0
    buys_5m_dex: int = 0
    sells_5m_dex: int = 0
    buys_1h_dex: int = 0
    sells_1h_dex: int = 0


def _quote_default_decimals(quote_addr: str, quote_sym: str) -> int:
    qa = quote_addr.lower()
    qs = quote_sym.upper()
    if qa == ROBINHOOD_USDG or qs in ("USDG", "USDC", "USDT"):
        return 6
    return 18


class RobinhoodRpcClient:
    """
    Zero-CU Robinhood Chain (`chainId = 4663`) market-data & on-chain Swap-tape client.
    Combines `eth_getLogs` Swap streaming (solving DexScreener's `vol1h: null` gap on UniV4)
    with batched DexScreener `/pairs/robinhood` & `/tokens/v1/robinhood` enrichment.
    """

    DEX_BASE = "https://api.dexscreener.com"
    TAPE_RETENTION_SEC = 4200.0  # 70 minutes rolling window per pool
    BLOCKS_PER_SEC = 10.0  # ~100ms Arbitrum Nitro block cadence on Robinhood Chain

    def __init__(
        self,
        rpc_url: str,
        rpc_gate: AsyncRateGate,
        dex_gate: AsyncRateGate,
        store: StateStore,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._rpc_url = rpc_url.strip()
        self._rpc_gate = rpc_gate
        self._dex_gate = dex_gate
        self._store = store
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=10.0)

        self._cursor_block: int = 0
        self._latest_block: int = 0
        self._pool_meta: dict[str, RobinhoodPoolMeta] = {}
        self._token_primary_pool: dict[str, str] = {}
        self._pool_swaps: dict[str, deque[RawPoolSwap]] = {}
        self._tx_from_cache: dict[str, str] = {}
        self._decimals_cache: dict[str, int] = {
            ZERO_ADDR: 18,
            ROBINHOOD_WETH: 18,
            ROBINHOOD_USDG: 6,
            ROBINHOOD_NVDA: 18,
        }
        self._quote_usd_prices: dict[str, float] = {
            ROBINHOOD_USDG: 1.0,
            "USDG": 1.0,
            "USDC": 1.0,
            "USDT": 1.0,
            "WETH": 2500.0,
            "ETH": 2500.0,
            "NVDA": 140.0,
            "SPY": 600.0,
            "SPCX": 150.0,
        }
        self._age_verified_mints: dict[str, bool] = {}
        self._launchpad_cache: dict[str, tuple[bool, str]] = {}
        self._learned_launchpad_skeletons: dict[str, str] = {}

    async def close(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    async def hydrate_from_store(self) -> None:
        rows = await self._store.load_robinhood_pools()
        for pk, r in rows.items():
            qaddr = str(r.get("quote_token") or "").lower()
            qsym = str(r.get("quote_symbol") or "")
            meta = RobinhoodPoolMeta(
                pool_key=pk,
                base_token=str(r.get("base_token") or "").lower(),
                quote_token=qaddr,
                base_symbol=str(r.get("base_symbol") or ""),
                base_name=str(r.get("base_name") or ""),
                quote_symbol=qsym,
                dex_id=str(r.get("dex_id") or ""),
                quote_decimals=_quote_default_decimals(qaddr, qsym),
                created_at_ts=(
                    float(r["created_at_ts"])
                    if r.get("created_at_ts") is not None
                    else None
                ),
            )
            self._pool_meta[pk] = meta
            if meta.base_token:
                self._token_primary_pool.setdefault(meta.base_token, pk)

    async def _rpc_call(self, method: str, params: list[Any]) -> Any:
        async with self._rpc_gate.acquire():
            resp = await self._http.post(
                self._rpc_url,
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            )
            if resp.status_code != 200:
                return None
            data = resp.json()
            return data.get("result") if isinstance(data, dict) else None

    async def _rpc_batch(self, calls: list[tuple[str, list[Any]]]) -> list[Any]:
        if not calls:
            return []
        payload = [
            {"jsonrpc": "2.0", "id": idx + 1, "method": m, "params": p}
            for idx, (m, p) in enumerate(calls)
        ]
        async with self._rpc_gate.acquire():
            resp = await self._http.post(self._rpc_url, json=payload)
            if resp.status_code != 200:
                return [None] * len(calls)
            body = resp.json()
            if not isinstance(body, list):
                return [None] * len(calls)
            by_id = {
                int(item.get("id", 0)): item.get("result")
                for item in body
                if isinstance(item, dict)
            }
            return [by_id.get(i + 1) for i in range(len(calls))]

    async def ensure_token_decimals(self, token_addr: str) -> int:
        addr = token_addr.lower()
        if addr in self._decimals_cache:
            return self._decimals_cache[addr]
        res = await self._rpc_call(
            "eth_call", [{"to": addr, "data": "0x313ce567"}, "latest"]
        )
        dec = 18
        if isinstance(res, str) and len(res) >= 4:
            try:
                parsed = int(res, 16)
                if 0 <= parsed <= 36:
                    dec = parsed
            except ValueError:
                pass
        self._decimals_cache[addr] = dec
        return dec

    async def poll_recent_swaps(self, now_ts: float | None = None) -> set[str]:
        """
        Polls `eth_getLogs` for V2/V3/V4 Swap events since `_cursor_block` (up to 240 blocks),
        appends to rolling 70m swap-tape buffers, and returns touched `pool_key`s.
        """
        now = now_ts if now_ts is not None else time.time()
        bn_hex = await self._rpc_call("eth_blockNumber", [])
        if not isinstance(bn_hex, str):
            return set()
        latest = int(bn_hex, 16)
        self._latest_block = max(self._latest_block, latest)
        if self._cursor_block <= 0:
            # Seed last ~45 seconds (~450 blocks at 10 blk/s) on cold start
            from_block = max(0, latest - 450)
        else:
            from_block = self._cursor_block + 1
            if from_block > latest:
                return set()
            if latest - from_block > 600:
                from_block = latest - 600

        logs = await self._rpc_call(
            "eth_getLogs",
            [
                {
                    "fromBlock": hex(from_block),
                    "toBlock": hex(latest),
                    "topics": [ALL_SWAP_TOPICS],
                }
            ],
        )
        self._cursor_block = latest
        if not isinstance(logs, list):
            return set()

        touched_pools: set[str] = set()
        cutoff = now - self.TAPE_RETENTION_SEC
        for lg in logs:
            if not isinstance(lg, dict):
                continue
            topics = lg.get("topics") or []
            if not topics:
                continue
            t0 = str(topics[0]).lower()
            deltas = decode_swap_pool_deltas(t0, str(lg.get("data") or ""))
            if deltas is None:
                continue
            if t0 == TOPIC_SWAP_V4:
                if len(topics) < 2:
                    continue
                pool_key = str(topics[1]).lower()
                sender_hint = (
                    ("0x" + str(topics[2])[-40:]).lower() if len(topics) >= 3 else ""
                )
            else:
                pool_key = str(lg.get("address") or "").lower()
                sender_hint = (
                    ("0x" + str(topics[2])[-40:]).lower() if len(topics) >= 3 else ""
                )
            if not pool_key:
                continue
            blk = int(str(lg.get("blockNumber") or "0x0"), 16)
            est_ts = now - max(0.0, (latest - blk) / self.BLOCKS_PER_SEC)
            tx_hash = str(lg.get("transactionHash") or "").lower()
            dq = self._pool_swaps.setdefault(pool_key, deque())
            dq.append(
                RawPoolSwap(
                    pool_key=pool_key,
                    tx_hash=tx_hash,
                    block_number=blk,
                    timestamp=est_ts,
                    pool_delta0=deltas[0],
                    pool_delta1=deltas[1],
                    sender_hint=sender_hint,
                )
            )
            while dq and dq[0].timestamp < cutoff:
                dq.popleft()
            touched_pools.add(pool_key)

        return touched_pools

    def _ingest_dex_pair(
        self, pair: dict[str, Any], now_ts: float
    ) -> RobinhoodPoolMeta | None:
        if not isinstance(pair, dict) or pair.get("chainId") != "robinhood":
            return None
        pool_key = str(pair.get("pairAddress") or "").strip().lower()
        base = pair.get("baseToken") or {}
        quote = pair.get("quoteToken") or {}
        b_addr = str(base.get("address") or "").strip().lower()
        q_addr = str(quote.get("address") or "").strip().lower()
        b_sym = str(base.get("symbol") or "").strip()
        b_name = str(base.get("name") or "").strip()
        q_sym = str(quote.get("symbol") or "").strip()
        if not pool_key or not b_addr or not q_addr:
            return None

        # Update cached quote USD prices whenever a quote asset appears as base against USDG/USDC
        price_usd = float(pair.get("priceUsd") or 0.0)
        if b_sym.upper() in ("WETH", "ETH", "NVDA", "SPY", "SPCX") and price_usd > 0.0:
            self._quote_usd_prices[b_sym.upper()] = price_usd
            self._quote_usd_prices[b_addr] = price_usd

        # If DexScreener inverted base/quote (putting WETH/USDG/NVDA as baseToken and meme as quoteToken), swap!
        if is_excluded_robinhood_base(b_addr, b_sym) and not is_excluded_robinhood_base(
            q_addr, q_sym
        ):
            b_addr, q_addr = q_addr, b_addr
            b_sym, q_sym = q_sym, b_sym
            b_name = str(quote.get("name") or b_sym).strip()
            price_native = float(pair.get("priceNative") or 0.0)
            q_px = self._quote_usd_prices.get(
                q_sym.upper(), self._quote_usd_prices.get(q_addr, 0.0)
            )
            if price_native > 0.0 and q_px > 0.0:
                price_usd = q_px / price_native
            else:
                price_usd = 0.0

        if is_excluded_robinhood_base(b_addr, b_sym):
            return None

        created_raw = pair.get("pairCreatedAt")
        created_ts: float | None = None
        if isinstance(created_raw, (int, float)) and created_raw > 0:
            created_ts = (
                float(created_raw) / 1000.0
                if created_raw > 1e11
                else float(created_raw)
            )
        elif isinstance(created_raw, str):
            created_ts = parse_iso_ts(created_raw)

        fdv = float(pair.get("marketCap") or pair.get("fdv") or 0.0)
        liq = float((pair.get("liquidity") or {}).get("usd") or 0.0)
        vol = pair.get("volume") or {}
        txns = pair.get("txns") or {}
        m5_tx = txns.get("m5") or {}
        h1_tx = txns.get("h1") or {}
        pchg = pair.get("priceChange") or {}
        labels = pair.get("labels") or []
        dex_raw = str(pair.get("dexId") or "uniswap").strip()
        if labels and isinstance(labels, list):
            dex_id = f"{dex_raw}-{labels[0]}"
        else:
            dex_id = dex_raw

        prev = self._pool_meta.get(pool_key)
        meta = RobinhoodPoolMeta(
            pool_key=pool_key,
            base_token=b_addr,
            quote_token=q_addr,
            base_symbol=b_sym or (prev.base_symbol if prev else "UNKNOWN"),
            base_name=b_name or (prev.base_name if prev else ""),
            quote_symbol=q_sym or (prev.quote_symbol if prev else ""),
            dex_id=dex_id,
            base_decimals=self._decimals_cache.get(
                b_addr, prev.base_decimals if prev else 18
            ),
            quote_decimals=_quote_default_decimals(q_addr, q_sym),
            created_at_ts=created_ts or (prev.created_at_ts if prev else None),
            fdv_usd=fdv,
            liquidity_usd=liq,
            price_usd=price_usd,
            price_change_5m=float(pchg.get("m5") or 0.0),
            price_change_1h=float(pchg.get("h1") or 0.0),
            price_change_6h=float(pchg.get("h6") or 0.0),
            price_change_24h=float(pchg.get("h24") or 0.0),
            vol_5m_dex=float(vol.get("m5") or 0.0),
            vol_1h_dex=float(vol.get("h1") or 0.0),
            vol_6h_dex=float(vol.get("h6") or 0.0),
            vol_24h_dex=float(vol.get("h24") or 0.0),
            buys_5m_dex=int(m5_tx.get("buys") or 0),
            sells_5m_dex=int(m5_tx.get("sells") or 0),
            buys_1h_dex=int(h1_tx.get("buys") or 0),
            sells_1h_dex=int(h1_tx.get("sells") or 0),
        )
        self._pool_meta[pool_key] = meta
        cur_primary = self._token_primary_pool.get(b_addr)
        if cur_primary is None or (
            cur_primary in self._pool_meta
            and liq >= self._pool_meta[cur_primary].liquidity_usd
        ):
            self._token_primary_pool[b_addr] = pool_key
        return meta

    async def fetch_pairs_by_pool_keys(
        self, pool_keys: list[str], now_ts: float | None = None
    ) -> dict[str, RobinhoodPoolMeta]:
        now = now_ts if now_ts is not None else time.time()
        clean = list(dict.fromkeys(pk.strip().lower() for pk in pool_keys if pk.strip()))
        out: dict[str, RobinhoodPoolMeta] = {}
        for idx in range(0, len(clean), 25):
            chunk = clean[idx : idx + 25]
            csv_ids = ",".join(chunk)
            async with self._dex_gate.acquire():
                try:
                    resp = await self._http.get(
                        f"{self.DEX_BASE}/latest/dex/pairs/robinhood/{csv_ids}"
                    )
                    if resp.status_code != 200:
                        continue
                    pairs = (resp.json() or {}).get("pairs") or []
                except Exception as exc:
                    logger.debug("DexScreener pairs/robinhood error: %s", type(exc).__name__)
                    continue
            for p in pairs:
                meta = self._ingest_dex_pair(p, now)
                if meta is not None:
                    out[meta.pool_key] = meta
                    await self._store.upsert_robinhood_pool(
                        pool_key=meta.pool_key,
                        base_token=meta.base_token,
                        quote_token=meta.quote_token,
                        base_symbol=meta.base_symbol,
                        base_name=meta.base_name,
                        quote_symbol=meta.quote_symbol,
                        dex_id=meta.dex_id,
                        created_at_ts=meta.created_at_ts,
                        now_ts=now,
                    )
        return out

    async def fetch_by_token_addresses(
        self, token_addrs: list[str], now_ts: float | None = None
    ) -> dict[str, TokenSnapshot]:
        now = now_ts if now_ts is not None else time.time()
        clean = list(
            dict.fromkeys(a.strip().lower() for a in token_addrs if a.strip().startswith("0x"))
        )
        for idx in range(0, len(clean), 28):
            chunk = clean[idx : idx + 28]
            csv_addrs = ",".join(chunk)
            async with self._dex_gate.acquire():
                try:
                    resp = await self._http.get(
                        f"{self.DEX_BASE}/tokens/v1/robinhood/{csv_addrs}"
                    )
                    if resp.status_code != 200:
                        continue
                    pairs = resp.json()
                    if not isinstance(pairs, list):
                        continue
                except Exception as exc:
                    logger.debug("DexScreener tokens/v1/robinhood error: %s", type(exc).__name__)
                    continue
            for p in pairs:
                self._ingest_dex_pair(p, now)

        out: dict[str, TokenSnapshot] = {}
        for addr in clean:
            pk = self._token_primary_pool.get(addr)
            if pk and pk in self._pool_meta:
                out[addr] = self.build_snapshot(self._pool_meta[pk], now)
        return out

    async def sweep_dexscreener_robinhood(
        self, now_ts: float | None = None
    ) -> list[TokenSnapshot]:
        """
        Zero-CU discovery sweep combining WETH/USDG/NVDA quote-pair indexes + latest Robinhood
        token profiles & boosts.
        """
        now = now_ts if now_ts is not None else time.time()
        discovered_tokens: set[str] = set()

        for quote_addr in (ROBINHOOD_WETH, ROBINHOOD_USDG, ROBINHOOD_NVDA):
            async with self._dex_gate.acquire():
                try:
                    resp = await self._http.get(
                        f"{self.DEX_BASE}/token-pairs/v1/robinhood/{quote_addr}"
                    )
                    pairs = resp.json() if resp.status_code == 200 else []
                except Exception:
                    pairs = []
            if isinstance(pairs, list):
                for p in pairs:
                    meta = self._ingest_dex_pair(p, now)
                    if meta is not None:
                        discovered_tokens.add(meta.base_token)

        profile_addrs: list[str] = []
        for ep in ("/token-profiles/latest/v1", "/token-boosts/latest/v1"):
            async with self._dex_gate.acquire():
                try:
                    resp = await self._http.get(f"{self.DEX_BASE}{ep}")
                    items = resp.json() if resp.status_code == 200 else []
                except Exception:
                    items = []
            if isinstance(items, list):
                for item in items:
                    if isinstance(item, dict) and item.get("chainId") == "robinhood":
                        taddr = str(item.get("tokenAddress") or "").strip().lower()
                        if taddr.startswith("0x") and len(taddr) == 42:
                            profile_addrs.append(taddr)

        if profile_addrs:
            fetched = await self.fetch_by_token_addresses(profile_addrs, now_ts=now)
            discovered_tokens.update(fetched.keys())

        snaps: list[TokenSnapshot] = []
        for taddr in discovered_tokens:
            pk = self._token_primary_pool.get(taddr)
            if pk and pk in self._pool_meta:
                snaps.append(self.build_snapshot(self._pool_meta[pk], now))
        return snaps

    def _quote_price_usd(self, meta: RobinhoodPoolMeta) -> float:
        qsym = meta.quote_symbol.upper()
        if qsym in self._quote_usd_prices:
            return self._quote_usd_prices[qsym]
        if meta.quote_token in self._quote_usd_prices:
            return self._quote_usd_prices[meta.quote_token]
        return 1.0

    def compute_pool_tape_metrics(
        self, meta: RobinhoodPoolMeta, now_ts: float
    ) -> dict[str, float | int]:
        """
        Computes rolling `5m` and `1h` USD buy/sell volumes, trade counts, and unique sender hints
        from the on-chain `eth_getLogs` Swap buffer, seamlessly filling DexScreener's `vol1h: null`
        blind spot on Uniswap v4 pools.
        """
        dq = self._pool_swaps.get(meta.pool_key)
        if not dq:
            return {
                "buy_vol_5m": 0.0,
                "sell_vol_5m": 0.0,
                "buy_vol_1h": 0.0,
                "sell_vol_1h": 0.0,
                "buys_5m": 0,
                "sells_5m": 0,
                "buys_1h": 0,
                "sells_1h": 0,
                "buyers_5m": 0,
                "buyers_1h": 0,
            }

        # Uniswap token0 < token1 invariant:
        q_compare = ZERO_ADDR if meta.quote_symbol.upper() == "ETH" else meta.quote_token
        base_is_0 = int(meta.base_token, 16) < int(q_compare, 16)
        q_scale = float(10 ** max(0, meta.quote_decimals))
        b_scale = float(10 ** max(0, meta.base_decimals))
        q_usd = self._quote_price_usd(meta)

        t_5m = now_ts - 300.0
        t_1h = now_ts - 3600.0
        buy_5m = sell_5m = buy_1h = sell_1h = 0.0
        buys_5m = sells_5m = buys_1h = sells_1h = 0
        buyers_5m_set: set[str] = set()
        buyers_1h_set: set[str] = set()

        for sw in dq:
            if sw.timestamp < t_1h:
                continue
            d_base = sw.pool_delta0 if base_is_0 else sw.pool_delta1
            d_quote = sw.pool_delta1 if base_is_0 else sw.pool_delta0
            if d_base == 0:
                continue
            is_buy = d_base < 0
            usd_val = (abs(d_quote) / q_scale) * q_usd
            if usd_val <= 0.0 and meta.price_usd > 0.0:
                usd_val = (abs(d_base) / b_scale) * meta.price_usd
            if usd_val < 0.50:
                continue
            actor = self._tx_from_cache.get(sw.tx_hash) or sw.sender_hint or sw.tx_hash
            if is_buy:
                buy_1h += usd_val
                buys_1h += 1
                buyers_1h_set.add(actor)
                if sw.timestamp >= t_5m:
                    buy_5m += usd_val
                    buys_5m += 1
                    buyers_5m_set.add(actor)
            else:
                sell_1h += usd_val
                sells_1h += 1
                if sw.timestamp >= t_5m:
                    sell_5m += usd_val
                    sells_5m += 1

        return {
            "buy_vol_5m": buy_5m,
            "sell_vol_5m": sell_5m,
            "buy_vol_1h": buy_1h,
            "sell_vol_1h": sell_1h,
            "buys_5m": buys_5m,
            "sells_5m": sells_5m,
            "buys_1h": buys_1h,
            "sells_1h": sells_1h,
            "buyers_5m": len(buyers_5m_set),
            "buyers_1h": len(buyers_1h_set),
        }

    def build_snapshot(self, meta: RobinhoodPoolMeta, now_ts: float) -> TokenSnapshot:
        tape = self.compute_pool_tape_metrics(meta, now_ts)
        dex_buys_5m = meta.buys_5m_dex
        dex_sells_5m = meta.sells_5m_dex
        dex_tot_5m = dex_buys_5m + dex_sells_5m
        dex_buy_vol_5m = (
            meta.vol_5m_dex * (dex_buys_5m / dex_tot_5m)
            if dex_tot_5m > 0
            else meta.vol_5m_dex * 0.5
        )
        dex_sell_vol_5m = max(0.0, meta.vol_5m_dex - dex_buy_vol_5m)

        dex_buys_1h = meta.buys_1h_dex
        dex_sells_1h = meta.sells_1h_dex
        dex_tot_1h = dex_buys_1h + dex_sells_1h
        dex_buy_vol_1h = (
            meta.vol_1h_dex * (dex_buys_1h / dex_tot_1h)
            if dex_tot_1h > 0
            else meta.vol_1h_dex * 0.5
        )
        dex_sell_vol_1h = max(0.0, meta.vol_1h_dex - dex_buy_vol_1h)

        # Prefer live on-chain Swap tape whenever populated or when DexScreener leaves v4 vol=0/null!
        tape_vol_5m = float(tape["buy_vol_5m"]) + float(tape["sell_vol_5m"])
        tape_vol_1h = float(tape["buy_vol_1h"]) + float(tape["sell_vol_1h"])
        use_tape_5m = tape_vol_5m >= dex_buy_vol_5m + dex_sell_vol_5m or meta.vol_5m_dex <= 0.0
        use_tape_1h = tape_vol_1h >= dex_buy_vol_1h + dex_sell_vol_1h or meta.vol_1h_dex <= 0.0

        buy_vol_5m = float(tape["buy_vol_5m"]) if use_tape_5m else dex_buy_vol_5m
        sell_vol_5m = float(tape["sell_vol_5m"]) if use_tape_5m else dex_sell_vol_5m
        buy_vol_1h = max(buy_vol_5m, float(tape["buy_vol_1h"]) if use_tape_1h else dex_buy_vol_1h)
        sell_vol_1h = max(
            sell_vol_5m, float(tape["sell_vol_1h"]) if use_tape_1h else dex_sell_vol_1h
        )
        buys_5m = max(int(tape["buys_5m"]), dex_buys_5m)
        sells_5m = max(int(tape["sells_5m"]), dex_sells_5m)
        buys_1h = max(buys_5m, int(tape["buys_1h"]), dex_buys_1h)
        sells_1h = max(sells_5m, int(tape["sells_1h"]), dex_sells_1h)
        buyers_5m = int(tape["buyers_5m"]) or max(0, buys_5m - sells_5m // 2)
        buyers_1h = max(buyers_5m, int(tape["buyers_1h"]) or max(0, buys_1h - sells_1h // 2))

        return TokenSnapshot(
            mint=meta.base_token,
            symbol=meta.base_symbol,
            name=meta.base_name,
            mcap=meta.fdv_usd,
            liquidity=meta.liquidity_usd,
            usd_price=meta.price_usd,
            created_at_ts=meta.created_at_ts,
            first_pool_id=meta.pool_key,
            graduated_pool=meta.pool_key,
            launchpad=None,
            vol_5m=buy_vol_5m + sell_vol_5m,
            buy_vol_5m=buy_vol_5m,
            sell_vol_5m=sell_vol_5m,
            buy_organic_vol_5m=buy_vol_5m,
            vol_1h=buy_vol_1h + sell_vol_1h,
            buy_vol_1h=buy_vol_1h,
            sell_vol_1h=sell_vol_1h,
            buy_organic_vol_1h=buy_vol_1h,
            vol_6h=max(buy_vol_1h + sell_vol_1h, meta.vol_6h_dex),
            vol_24h=max(buy_vol_1h + sell_vol_1h, meta.vol_24h_dex),
            num_buys_5m=buys_5m,
            num_sells_5m=sells_5m,
            num_traders_5m=max(buyers_5m, buys_5m),
            num_organic_buyers_5m=buyers_5m,
            num_net_buyers_5m=buyers_5m,
            num_buys_1h=buys_1h,
            num_sells_1h=sells_1h,
            num_traders_1h=max(buyers_1h, buys_1h),
            num_organic_buyers_1h=buyers_1h,
            num_net_buyers_1h=buyers_1h,
            price_change_5m=meta.price_change_5m,
            price_change_1h=meta.price_change_1h,
            price_change_6h=meta.price_change_6h,
            price_change_24h=meta.price_change_24h,
            mint_authority_disabled=True,
            freeze_authority_disabled=True,
        )

    async def verify_age_at_least_minutes(
        self, token_addr: str, min_age_minutes: float
    ) -> bool:
        """
        On-chain fallback proof when DexScreener omits `pairCreatedAt`:
        Checks whether an ERC-20 mint (`Transfer(0x0, to, amount)`) occurred within the
        most recent `min_age_minutes` block window (~21,600 blocks for 90m).
        If no mint transfer occurred in that window, the token is strictly >= `min_age_minutes` old!
        """
        addr = token_addr.lower()
        if addr in self._age_verified_mints:
            return self._age_verified_mints[addr]
        bn_hex = await self._rpc_call("eth_blockNumber", [])
        if not isinstance(bn_hex, str):
            return False
        latest = int(bn_hex, 16)
        window_blocks = int(min_age_minutes * 60.0 * self.BLOCKS_PER_SEC) + 200
        from_blk = max(0, latest - window_blocks)
        zero_topic = "0x" + "0" * 64
        logs = await self._rpc_call(
            "eth_getLogs",
            [
                {
                    "address": addr,
                    "fromBlock": hex(from_blk),
                    "toBlock": hex(latest),
                    "topics": [TOPIC_TRANSFER, zero_topic],
                }
            ],
        )
        if not isinstance(logs, list):
            return False
        is_old_enough = len(logs) == 0
        if is_old_enough:
            self._age_verified_mints[addr] = True
        return is_old_enough

    async def verify_launchpad_token(
        self,
        token_addr: str,
        dex_id: str = "",
        symbol: str = "",
        name: str = "",
        created_at_ts: float | None = None,
    ) -> tuple[bool, str, bool]:
        """
        Verifies that `token_addr` was deployed via a genuine Robinhood Chain Launchpad
        (blocking manual EOA deployments, `zZEC`-style mintable/EOA-owned rugs, micro-supply
        price-spoof tokens, SEO ticker-stuffed scam contracts, and upgradeable EIP-1967 proxies).

        Returns `(is_launchpad, launchpad_name_or_reject_reason, is_definitive)`.
        """
        addr = (token_addr or "").strip().lower()
        if not addr or not addr.startswith("0x") or len(addr) != 42:
            return (False, "invalid_token_address", True)

        cached = self._launchpad_cache.get(addr)
        if cached is not None:
            return (cached[0], cached[1], True)

        if len((symbol or "").strip()) > 20 or len((name or "").strip()) > 80:
            self._launchpad_cache[addr] = (False, "seo_spam_metadata")
            return (False, "seo_spam_metadata", True)

        # Tier 1: Single JSON-RPC batch on `latest` (~30ms, zero eth_getLogs scan)
        batch_res = await self._rpc_batch(
            [
                ("eth_getCode", [addr, "latest"]),
                ("eth_call", [{"to": addr, "data": "0x18160ddd"}, "latest"]),  # totalSupply()
                ("eth_call", [{"to": addr, "data": "0x313ce567"}, "latest"]),  # decimals()
                ("eth_call", [{"to": addr, "data": "0x8da5cb5b"}, "latest"]),  # owner()
                ("eth_call", [{"to": addr, "data": "0x893d20e8"}, "latest"]),  # getOwner()
                ("eth_getStorageAt", [addr, EIP1967_IMPL_SLOT, "latest"]),
            ]
        )
        code_hex = batch_res[0] if len(batch_res) > 0 else None
        if not isinstance(code_hex, str):
            return (False, "launchpad_rpc_unavailable", False)
        if code_hex in ("0x", "0X", "") or len(code_hex) < 72:
            self._launchpad_cache[addr] = (False, "not_erc20_contract")
            return (False, "not_erc20_contract", True)

        dec = 18
        dec_hex = batch_res[2] if len(batch_res) > 2 else None
        if isinstance(dec_hex, str) and len(dec_hex) >= 4 and dec_hex not in ("0x", "0X"):
            try:
                parsed_dec = int(dec_hex, 16)
                if 0 <= parsed_dec <= 36:
                    dec = parsed_dec
            except ValueError:
                pass
        self._decimals_cache[addr] = dec

        sup_ui = 0.0
        sup_hex = batch_res[1] if len(batch_res) > 1 else None
        if isinstance(sup_hex, str) and len(sup_hex) >= 4 and sup_hex not in ("0x", "0X"):
            try:
                sup_ui = int(sup_hex, 16) / float(10 ** max(0, dec))
            except ValueError:
                sup_ui = 0.0

        # Launchpads always mint standard >= 1,000,000 supply (blocks zZEC 7.97, wstliSLVR 246, PEARL 4,148)
        if sup_ui < 1_000_000.0:
            self._launchpad_cache[addr] = (False, "non_launchpad_supply")
            return (False, "non_launchpad_supply", True)

        eip1967_impl = _addr_from_word(batch_res[5] if len(batch_res) > 5 else None)
        if eip1967_impl not in DEAD_OWNER_ADDRS:
            self._launchpad_cache[addr] = (False, "upgradeable_proxy_rug")
            return (False, "upgradeable_proxy_rug", True)

        owner1 = _addr_from_word(batch_res[3] if len(batch_res) > 3 else None)
        owner2 = _addr_from_word(batch_res[4] if len(batch_res) > 4 else None)
        eff_owner = owner1 if owner1 != ZERO_ADDR else owner2

        code_l = code_hex.lower()
        matched_lp = ""
        if code_l.startswith("0x363d3d373d3d3d363d73") and len(code_l) >= 62:
            clone_impl = "0x" + code_l[22:62]
            matched_lp = KNOWN_LAUNCHPAD_EIP1167_IMPLS.get(clone_impl, "")
        skel, _ = evm_opcode_skeleton_hash(code_hex)
        if not matched_lp:
            matched_lp = (
                KNOWN_LAUNCHPAD_SKELETONS.get(skel)
                or self._learned_launchpad_skeletons.get(skel)
                or ""
            )
        dex_l = (dex_id or "").strip().lower()
        if not matched_lp and any(dex_l.startswith(p) for p in KNOWN_LAUNCHPAD_DEX_PREFIXES):
            matched_lp = dex_l.split("-", 1)[0]

        if eff_owner not in DEAD_OWNER_ADDRS:
            owner_code = await self._rpc_call("eth_getCode", [eff_owner, "latest"])
            if not isinstance(owner_code, str):
                return (False, "launchpad_rpc_unavailable", False)
            if owner_code in ("0x", "0X", ""):
                # Active EOA owner (e.g. zZEC 0x73c0... / PEARL 0xc106...) -> NEVER a fair launchpad!
                self._launchpad_cache[addr] = (False, "active_eoa_owner")
                return (False, "active_eoa_owner", True)

        if matched_lp:
            self._launchpad_cache[addr] = (True, matched_lp)
            return (True, matched_lp, True)

        # Reject custom contracts exposing `mint(address,uint256)` (`PUSH4 0x40c10f19`)
        try:
            raw_bytes = bytes.fromhex(code_l.removeprefix("0x"))
        except ValueError:
            raw_bytes = b""
        if b"\x63\x40\xc1\x0f\x19" in raw_bytes:
            self._launchpad_cache[addr] = (False, "mintable_custom_token")
            return (False, "mintable_custom_token", True)

        # Tier 2: Future-proof Genesis `Transfer(0x0, mint_to, amount)` Factory Proof
        blk_info = await self._rpc_call("eth_getBlockByNumber", ["latest", False])
        if not isinstance(blk_info, dict) or not blk_info.get("number"):
            return (False, "launchpad_rpc_unavailable", False)
        latest_blk = int(str(blk_info["number"]), 16)
        latest_ts = int(str(blk_info.get("timestamp") or "0x0"), 16) or int(time.time())

        if created_at_ts and created_at_ts > 1_777_567_931:
            if created_at_ts >= 1_786_149_205:
                est_blk = int(latest_blk - max(0.0, latest_ts - created_at_ts) * 9.75)
            else:
                est_blk = int(1 + (created_at_ts - 1_777_567_931) * 3.57)
            lo = max(0, est_blk - 6_500_000)
            hi = min(latest_blk, lo + 8_900_000)
        else:
            lo = max(0, latest_blk - 8_900_000)
            hi = latest_blk

        zero_topic = "0x" + "0" * 64
        logs = await self._rpc_call(
            "eth_getLogs",
            [
                {
                    "address": addr,
                    "topics": [TOPIC_TRANSFER, zero_topic],
                    "fromBlock": hex(lo),
                    "toBlock": hex(hi),
                }
            ],
        )
        if not isinstance(logs, list):
            return (False, "launchpad_rpc_unavailable", False)

        if not logs:
            self._launchpad_cache[addr] = (False, "unverified_genesis_factory")
            return (False, "unverified_genesis_factory", True)

        first_log = logs[0]
        txh = str(first_log.get("transactionHash") or "").lower()
        topics = first_log.get("topics") or []
        mint_to = _addr_from_word(topics[2] if len(topics) >= 3 else None)
        if not txh:
            self._launchpad_cache[addr] = (False, "unverified_genesis_factory")
            return (False, "unverified_genesis_factory", True)

        tx_batch = await self._rpc_batch(
            [
                ("eth_getTransactionByHash", [txh]),
                ("eth_getTransactionReceipt", [txh]),
            ]
        )
        tx_obj = tx_batch[0] if len(tx_batch) > 0 and isinstance(tx_batch[0], dict) else None
        rcpt_obj = tx_batch[1] if len(tx_batch) > 1 and isinstance(tx_batch[1], dict) else None
        if tx_obj is None or rcpt_obj is None:
            return (False, "launchpad_rpc_unavailable", False)

        tx_from = str(tx_obj.get("from") or "").lower()
        tx_to = str(tx_obj.get("to") or "").lower()
        if not tx_to:
            self._launchpad_cache[addr] = (False, "manual_eoa_deploy")
            return (False, "manual_eoa_deploy", True)
        if tx_to == addr:
            self._launchpad_cache[addr] = (False, "post_deploy_mint_call")
            return (False, "post_deploy_mint_call", True)

        known_fac = KNOWN_LAUNCHPAD_FACTORIES.get(tx_to)
        if known_fac:
            if skel not in ("empty", "invalid"):
                self._learned_launchpad_skeletons[skel] = known_fac
            self._launchpad_cache[addr] = (True, known_fac)
            return (True, known_fac, True)

        if mint_to in (ZERO_ADDR, tx_from):
            self._launchpad_cache[addr] = (False, "minted_to_deployer_eoa")
            return (False, "minted_to_deployer_eoa", True)

        code_pair = await self._rpc_batch(
            [
                ("eth_getCode", [tx_to, "latest"]),
                ("eth_getCode", [mint_to, "latest"]),
            ]
        )
        fac_code = code_pair[0] if len(code_pair) > 0 else None
        vault_code = code_pair[1] if len(code_pair) > 1 else None
        if not isinstance(fac_code, str) or not isinstance(vault_code, str):
            return (False, "launchpad_rpc_unavailable", False)

        distinct_contracts = len(
            {
                str(lg.get("address") or "").lower()
                for lg in (rcpt_obj.get("logs") or [])
                if isinstance(lg, dict) and lg.get("address")
            }
        )
        if (
            fac_code not in ("0x", "0X", "")
            and vault_code not in ("0x", "0X", "")
            and distinct_contracts >= 2
        ):
            lp_label = f"factory:{tx_to[:8]}"
            if skel not in ("empty", "invalid"):
                self._learned_launchpad_skeletons[skel] = lp_label
            self._launchpad_cache[addr] = (True, lp_label)
            return (True, lp_label, True)

        self._launchpad_cache[addr] = (False, "unverified_custom_contract")
        return (False, "unverified_custom_contract", True)

    async def fetch_pool_swap_events(
        self,
        pool_key: str,
        lookback_minutes: float = 150.0,
        resolve_eoa_senders: bool = True,
        now_ts: float | None = None,
    ) -> list[SwapEvent]:
        """
        Fetches historical `Swap` logs for `pool_key` over `lookback_minutes` directly from
        Robinhood RPC and optionally resolves real `tx.from` EOA wallets via batched
        `eth_getTransactionByHash` (defeating DEX router address masking).
        """
        now = now_ts if now_ts is not None else time.time()
        meta = self._pool_meta.get(pool_key.lower())
        if meta is None:
            return []
        await self.ensure_token_decimals(meta.base_token)
        meta.base_decimals = self._decimals_cache.get(meta.base_token, 18)

        bn_hex = await self._rpc_call("eth_blockNumber", [])
        if not isinstance(bn_hex, str):
            return []
        latest = int(bn_hex, 16)
        lookback_blocks = min(
            9_000_000, int(lookback_minutes * 60.0 * self.BLOCKS_PER_SEC) + 100
        )
        from_blk = max(0, latest - lookback_blocks)

        is_v4_id = len(meta.pool_key) == 66  # 0x + 64 hex chars (bytes32)
        if is_v4_id:
            filter_obj: dict[str, Any] = {
                "fromBlock": hex(from_blk),
                "toBlock": hex(latest),
                "topics": [TOPIC_SWAP_V4, meta.pool_key],
            }
        else:
            filter_obj = {
                "address": meta.pool_key,
                "fromBlock": hex(from_blk),
                "toBlock": hex(latest),
                "topics": [[TOPIC_SWAP_V2, TOPIC_SWAP_V3]],
            }

        logs = await self._rpc_call("eth_getLogs", [filter_obj])
        if not isinstance(logs, list) or not logs:
            return []

        # Resolve real EOA `tx.from` for recent 20m swaps (capped to 45 txs per batch)
        recent_cutoff_blk = max(0, latest - int(20.0 * 60.0 * self.BLOCKS_PER_SEC))
        if resolve_eoa_senders:
            missing_txs: list[str] = []
            for lg in reversed(logs):
                blk = int(str(lg.get("blockNumber") or "0x0"), 16)
                if blk < recent_cutoff_blk:
                    break
                txh = str(lg.get("transactionHash") or "").lower()
                if txh and txh not in self._tx_from_cache and txh not in missing_txs:
                    missing_txs.append(txh)
                    if len(missing_txs) >= 45:
                        break
            if missing_txs:
                results = await self._rpc_batch(
                    [("eth_getTransactionByHash", [h]) for h in missing_txs]
                )
                for h, tx_obj in zip(missing_txs, results):
                    if isinstance(tx_obj, dict) and tx_obj.get("from"):
                        self._tx_from_cache[h] = str(tx_obj["from"]).lower()
                if len(self._tx_from_cache) > 5000:
                    # Trim oldest half
                    keys = list(self._tx_from_cache.keys())[2500:]
                    self._tx_from_cache = {k: self._tx_from_cache[k] for k in keys}

        q_compare = ZERO_ADDR if meta.quote_symbol.upper() == "ETH" else meta.quote_token
        base_is_0 = int(meta.base_token, 16) < int(q_compare, 16)
        q_scale = float(10 ** max(0, meta.quote_decimals))
        b_scale = float(10 ** max(0, meta.base_decimals))
        q_usd = self._quote_price_usd(meta)

        events: list[SwapEvent] = []
        for lg in logs:
            topics = lg.get("topics") or []
            if not topics:
                continue
            deltas = decode_swap_pool_deltas(
                str(topics[0]), str(lg.get("data") or "")
            )
            if deltas is None:
                continue
            d_base = deltas[0] if base_is_0 else deltas[1]
            d_quote = deltas[1] if base_is_0 else deltas[0]
            if d_base == 0:
                continue
            base_ui = abs(d_base) / b_scale
            quote_ui = abs(d_quote) / q_scale
            usd_vol = quote_ui * q_usd
            px_usd = (usd_vol / base_ui) if base_ui > 0 else meta.price_usd
            blk = int(str(lg.get("blockNumber") or "0x0"), 16)
            ts = now - max(0.0, (latest - blk) / self.BLOCKS_PER_SEC)
            txh = str(lg.get("transactionHash") or "").lower()
            sender_hint = (
                ("0x" + str(topics[2])[-40:]).lower() if len(topics) >= 3 else ""
            )
            owner = self._tx_from_cache.get(txh) or sender_hint or txh
            events.append(
                SwapEvent(
                    tx_hash=txh,
                    timestamp=ts,
                    volume_usd=usd_vol,
                    side="buy" if d_base < 0 else "sell",
                    owner=owner,
                    price_usd=px_usd,
                )
            )
        events.sort(key=lambda e: e.timestamp)
        return events

    async def verify_silence_gap(
        self,
        pool_key: str,
        required_silence_minutes: float,
        min_meaningful_swap_usd: float = 5.0,
        cluster_max_gap_seconds: float = 180.0,
        now_ts: float | None = None,
    ) -> SilenceAuditResult:
        now = now_ts if now_ts is not None else time.time()
        events = await self.fetch_pool_swap_events(
            pool_key,
            lookback_minutes=max(150.0, required_silence_minutes + 35.0),
            resolve_eoa_senders=True,
            now_ts=now,
        )
        meaningful = [e for e in events if e.volume_usd >= min_meaningful_swap_usd]
        if not meaningful:
            return SilenceAuditResult(
                passed=True,
                reason="quiet_lookback",
                silence_minutes=required_silence_minutes,
                wakeup_cluster_start_ts=now,
            )

        # Walk backward from newest trade across contiguous <= cluster_max_gap_seconds wakeup cluster
        cluster_idx = len(meaningful) - 1
        while cluster_idx > 0:
            gap = meaningful[cluster_idx].timestamp - meaningful[cluster_idx - 1].timestamp
            if gap <= cluster_max_gap_seconds:
                cluster_idx -= 1
            else:
                break

        cluster_start = meaningful[cluster_idx].timestamp
        wakeup_swaps = meaningful[cluster_idx:]
        wakeup_buyers = {e.owner for e in wakeup_swaps if e.side == "buy" and e.owner}
        wakeup_buy_usd = sum(e.volume_usd for e in wakeup_swaps if e.side == "buy")

        if cluster_idx == 0:
            # All meaningful swaps in the entire lookback belong to the current wakeup cluster!
            return SilenceAuditResult(
                passed=True,
                reason="clean_lookback_wakeup",
                silence_minutes=max(required_silence_minutes, 120.0),
                wakeup_cluster_start_ts=cluster_start,
                wakeup_unique_buyers=len(wakeup_buyers),
                wakeup_buy_usd=wakeup_buy_usd,
            )

        prev_trade_ts = meaningful[cluster_idx - 1].timestamp
        silence_min = max(0.0, (cluster_start - prev_trade_ts) / 60.0)
        passed = silence_min >= required_silence_minutes
        return SilenceAuditResult(
            passed=passed,
            reason="ok" if passed else "insufficient_silence_gap",
            silence_minutes=silence_min,
            wakeup_cluster_start_ts=cluster_start,
            wakeup_unique_buyers=len(wakeup_buyers),
            wakeup_buy_usd=wakeup_buy_usd,
        )
