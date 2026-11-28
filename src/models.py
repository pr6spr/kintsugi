from __future__ import annotations

from dataclasses import dataclass, field


METEORA_LAUNCHPADS: frozenset[str] = frozenset(
    {
        "met-dbc",
        "meteoradbc",
        "meteora",
        "meteora-damm",
        "meteora-damm-v2",
        "meteora-dlmm",
        "bags.fun",
        "bags",
        "believe",
        "daos.fun",
        "jup-studio",
        "hooked",
    }
)


@dataclass(slots=True)
class TokenSnapshot:
    mint: str
    symbol: str
    name: str
    mcap: float
    liquidity: float
    usd_price: float
    created_at_ts: float | None = None
    first_pool_id: str | None = None
    graduated_pool: str | None = None
    launchpad: str | None = None
    meta_launchpad: str | None = None
    holder_count: int = 0
    organic_score: float = 0.0
    vol_5m: float = 0.0
    buy_vol_5m: float = 0.0
    sell_vol_5m: float = 0.0
    buy_organic_vol_5m: float = 0.0
    vol_1h: float = 0.0
    buy_vol_1h: float = 0.0
    sell_vol_1h: float = 0.0
    buy_organic_vol_1h: float = 0.0
    vol_6h: float = 0.0
    buy_vol_6h: float = 0.0
    sell_vol_6h: float = 0.0
    vol_24h: float = 0.0
    num_buys_5m: int = 0
    num_sells_5m: int = 0
    num_traders_5m: int = 0
    num_organic_buyers_5m: int = 0
    num_net_buyers_5m: int = 0
    num_buys_1h: int = 0
    num_sells_1h: int = 0
    num_traders_1h: int = 0
    num_organic_buyers_1h: int = 0
    num_net_buyers_1h: int = 0
    num_net_buyers_6h: int = 0
    price_change_5m: float = 0.0
    price_change_1h: float = 0.0
    price_change_6h: float = 0.0
    price_change_24h: float = 0.0
    mint_authority_disabled: bool = True
    freeze_authority_disabled: bool = True
    top_holders_pct: float = 0.0
    dev_balance_pct: float = 0.0
    dev_mints: int = 0
    dev_migrations: int = 0

    @property
    def buy_skew_5m(self) -> float:
        total = self.buy_vol_5m + self.sell_vol_5m
        if total > 0:
            return self.buy_vol_5m / total
        if self.num_buys_5m + self.num_sells_5m > 0:
            return self.num_buys_5m / (self.num_buys_5m + self.num_sells_5m)
        return 0.0

    @property
    def net_buy_1h(self) -> float:
        return self.buy_vol_1h - self.sell_vol_1h

    @property
    def buy_skew_1h(self) -> float:
        total = self.buy_vol_1h + self.sell_vol_1h
        if total > 0:
            return self.buy_vol_1h / total
        if self.num_buys_1h + self.num_sells_1h > 0:
            return self.num_buys_1h / (self.num_buys_1h + self.num_sells_1h)
        return 0.0

    @property
    def is_graduated_amm(self) -> bool:
        return bool(self.graduated_pool) or (not self.launchpad and self.liquidity >= 4500.0)

    def age_minutes(self, now_ts: float) -> float | None:
        if self.created_at_ts is None or self.created_at_ts <= 0:
            return None
        return max(0.0, (now_ts - self.created_at_ts) / 60.0)

    @property
    def is_meteora_launchpad(self) -> bool:
        lp = (self.launchpad or "").strip().lower()
        mlp = (self.meta_launchpad or "").strip().lower()
        if "met" in lp or "met" in mlp:
            return True
        return lp in METEORA_LAUNCHPADS or mlp in METEORA_LAUNCHPADS


@dataclass(slots=True)
class NewLaunchEvent:
    mint: str
    symbol: str
    name: str
    created_at_ts: float
    deployer: str = ""
    source: str = "pumpportal"


@dataclass(slots=True)
class SwapEvent:
    tx_hash: str
    timestamp: float
    volume_usd: float
    side: str = "unknown"  # "buy" | "sell" | "unknown"
    owner: str = ""
    price_usd: float = 0.0


@dataclass(slots=True)
class LiveTradeEvent:
    mint: str
    trader: str
    side: str  # "buy" | "sell"
    sol_amount: float
    token_amount: float
    mcap_sol: float
    signature: str
    timestamp: float


@dataclass(slots=True)
class MigrationEvent:
    mint: str
    pool: str
    timestamp: float


@dataclass(slots=True)
class SilenceAuditResult:
    passed: bool
    reason: str
    silence_minutes: float = 0.0
    wakeup_cluster_start_ts: float = 0.0
    wakeup_unique_buyers: int = 0
    wakeup_buy_usd: float = 0.0
    used_rpc_fallback: bool = False
    wakeup_ignition_wallets: list[str] = field(default_factory=list)
    wakeup_alpha_hits: int = 0
    wakeup_alpha_wallets: list[str] = field(default_factory=list)


@dataclass(slots=True)
class CoiledTapeResult:
    passed: bool
    reason: str
    accum_wallets: int = 0
    retention_ratio: float = 0.0
    top_wallet_share: float = 0.0
    span_seconds: float = 0.0
    active_5m_buckets: int = 0


@dataclass(slots=True)
class WatchedCandidate:
    mint: str
    symbol: str
    name: str
    age_minutes: float
    enrolled_at: float
    expires_at: float
    entry_mcap: float
    silence_minutes: float
    hot_until_ts: float = 0.0
    created_at_ts: float | None = None
    tape_unique_buyers: int = 0
    catalyst_echo: bool = False
    matched_keyword: str | None = None
    catalyst_mint_count: int = 0
    source_tag: str = "screener"
    og_rank: int | None = None
    peak_organic_buyers: int = 0
    silence_verified: bool = False
    coiled_candidate: bool = False
    accum_verified: bool = False
    stealth_verified: bool = False
    initial_holders: int = 0
    initial_top_holders_pct: float = 0.0
    observed_peak_mcap: float = 0.0
    accum_tape_wallets: int = 0
    accum_retention_ratio: float = 0.0
    stealth_active_buckets: int = 0
    stealth_alerted_mcap: float = 0.0
    pump_verified: bool = False
    pump_verified_at_ts: float = 0.0
    pump_ath_mcap: float = 0.0
    armed_lane: str = ""
    last_tape_check_ts: float = 0.0
    armed_at_ts: float = 0.0
    armed_mcap: float = 0.0
    armed_peak_mcap: float = 0.0
    chain: str = "solana"
    pool_address: str = ""
    dex_id: str = ""
    quote_symbol: str = ""
    alpha_wallet_hits: int = 0
    alpha_sol_spent: float = 0.0
    alpha_wallets: list[str] = field(default_factory=list)
    alpha_wallet_summaries: list[str] = field(default_factory=list)
    ignition_wallets: list[str] = field(default_factory=list)
    median_buyer_sol: float = 0.0
    terminal_diversity: int = 0
    paid_cto_fresh: bool = False
    last_snapshot: TokenSnapshot | None = field(default=None, repr=False)

    def is_hot(self, now_ts: float) -> bool:
        return now_ts < self.hot_until_ts

    def current_age_minutes(self, now_ts: float) -> float:
        if self.created_at_ts is not None and self.created_at_ts > 0:
            return max(self.age_minutes, (now_ts - self.created_at_ts) / 60.0)
        elapsed_min = max(0.0, (now_ts - self.enrolled_at) / 60.0)
        return self.age_minutes + elapsed_min
