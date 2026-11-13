from __future__ import annotations

from dataclasses import dataclass, field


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
    holder_count: int = 0
    organic_score: float = 0.0
    vol_5m: float = 0.0
    buy_vol_5m: float = 0.0
    sell_vol_5m: float = 0.0
    buy_organic_vol_5m: float = 0.0
    vol_1h: float = 0.0
    vol_6h: float = 0.0
    vol_24h: float = 0.0
    num_buys_5m: int = 0
    num_sells_5m: int = 0
    num_traders_5m: int = 0
    num_organic_buyers_5m: int = 0
    num_net_buyers_5m: int = 0
    price_change_5m: float = 0.0
    price_change_1h: float = 0.0
    price_change_24h: float = 0.0
    mint_authority_disabled: bool = True
    freeze_authority_disabled: bool = True
    top_holders_pct: float = 0.0
    dev_balance_pct: float = 0.0

    @property
    def buy_skew_5m(self) -> float:
        total = self.buy_vol_5m + self.sell_vol_5m
        if total > 0:
            return self.buy_vol_5m / total
        if self.num_buys_5m + self.num_sells_5m > 0:
            return self.num_buys_5m / (self.num_buys_5m + self.num_sells_5m)
        return 0.0

    def age_minutes(self, now_ts: float) -> float | None:
        if self.created_at_ts is None or self.created_at_ts <= 0:
            return None
        return max(0.0, (now_ts - self.created_at_ts) / 60.0)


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


@dataclass(slots=True)
class SilenceAuditResult:
    passed: bool
    reason: str
    silence_minutes: float = 0.0
    wakeup_cluster_start_ts: float = 0.0
    wakeup_unique_buyers: int = 0
    wakeup_buy_usd: float = 0.0
    used_rpc_fallback: bool = False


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
    tape_unique_buyers: int = 0
    catalyst_echo: bool = False
    matched_keyword: str | None = None
    catalyst_mint_count: int = 0
    source_tag: str = "screener"
    peak_organic_buyers: int = 0
    last_snapshot: TokenSnapshot | None = field(default=None, repr=False)
