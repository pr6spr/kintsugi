from __future__ import annotations

import asyncio
import logging
import time
import httpx

from src.catalyst_detector import CatalystDetector, extract_keywords
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.og_finder import OgFinder
from src.config import ScannerConfig
from src.models import TokenSnapshot
from src.prefilter import evaluate_prefilter
from src.rate_limit import AsyncRateGate
from src.state import StateStore
from src.watcher import RevivalWatcher

logger = logging.getLogger(__name__)


class DiscoveryEngine:
    """
    Coordinates all discovery channels into Prefilter -> RevivalWatcher:
    1) Multi-Source Proactive OG Hunter (`OgFinder`: DexScreener + Jupiter + GeckoTerminal)
       triggered by CatalystDetector keyword bursts AND $100k+ breakout runners!
    2) Adaptive Birdeye /defi/v3/token/list (180s cruise / 20s turbo on catalyst burst)
    3) Zero-CU Fast Sweeps (Jupiter 5m organic/trending + GeckoTerminal 5m Solana pools)
    """

    GECKO_TRENDING_URL = (
        "https://api.geckoterminal.com/api/v2/networks/solana/trending_pools"
    )
    RUNNER_OG_COOLDOWN_SEC = 1800.0

    def __init__(
        self,
        config: ScannerConfig,
        store: StateStore,
        jupiter: JupiterClient,
        birdeye: BirdeyeClient,
        catalyst: CatalystDetector,
        watcher: RevivalWatcher,
        http_client: httpx.AsyncClient | None = None,
        og_finder: OgFinder | None = None,
    ) -> None:
        self._cfg = config
        self._store = store
        self._jupiter = jupiter
        self._birdeye = birdeye
        self._catalyst = catalyst
        self._watcher = watcher
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=10.0)
        self._dex_gate = AsyncRateGate(max_concurrency=2, max_rps=1.5)
        self._gecko_gate = AsyncRateGate(max_concurrency=2, max_rps=0.4)
        self._og_finder = og_finder or OgFinder(
            jupiter=jupiter,
            store=store,
            http_client=self._http,
            dex_gate=self._dex_gate,
            gecko_gate=self._gecko_gate,
            min_age_minutes=config.min_token_age_minutes,
            avoid_meteora=config.avoid_meteora,
        )
        self._birdeye_sweep_idx = 0
        self._coiled_sweep_idx = 0
        self._jup_cat_idx = 0
        self._gecko_sweep_idx = 0
        self._runner_og_searched: dict[str, float] = {}

    async def close(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    async def handle_proactive_keyword_burst(
        self,
        keyword: str,
        burst_count: int,
        source_prefix: str = "catalyst",
        now_ts: float | None = None,
    ) -> int:
        """
        Proactively searches DexScreener + Jupiter + GeckoTerminal via `OgFinder` for ALL
        existing >=90m tokens matching `keyword`, ranked oldest-first (`og_rank = 1..N`),
        enrolling every valid sub-$22k dormant/waking OG into the 48h watchlist.
        """
        if not self._cfg.revival_mode:
            return 0
        now = now_ts if now_ts is not None else time.time()
        min_holders = (
            self._cfg.sniper_min_canonical_og_holders if self._cfg.sniper_mode else 0
        )
        max_enroll = (
            self._cfg.sniper_max_enrolled_ogs_per_keyword
            if self._cfg.sniper_mode and self._cfg.sniper_max_enrolled_ogs_per_keyword > 0
            else 10_000
        )
        og_candidates = await self._og_finder.find_ogs(
            keyword, now_ts=now, min_canonical_holders=min_holders
        )
        enrolled = 0
        for cand in og_candidates:
            if enrolled >= max_enroll:
                break
            snap = cand.snapshot
            if self._store.should_skip_fast(snap.mint, now):
                continue
            verdict = evaluate_prefilter(
                snap,
                self._cfg,
                self._store,
                now_ts=now,
                proactive_catalyst=True,
                has_catalyst=True,
            )
            if not verdict.passed:
                continue
            ok = await self._watcher.enroll_candidate(
                snap=snap,
                age_minutes=verdict.age_minutes,
                source_tag=f"{source_prefix}:{keyword}",
                is_proactive_dormant=verdict.is_proactive_dormant,
                forced_keyword=keyword,
                forced_burst_count=burst_count,
                og_rank=cand.og_rank,
                now_ts=now,
            )
            if ok:
                enrolled += 1

        if og_candidates:
            logger.info(
                "Proactive OG hunt for '%s' (%s) discovered %d chain OG(s), enrolled %d sub-$%.0fk candidate(s)",
                keyword,
                source_prefix,
                len(og_candidates),
                enrolled,
                self._cfg.ingest_max_market_cap_usd / 1000.0,
            )
        return enrolled

    async def ingest_mints(self, raw_mints: list[str], source_tag: str) -> int:
        now = time.time()
        filtered = [
            m for m in dict.fromkeys(raw_mints) if m and not self._store.should_skip_fast(m, now)
        ]
        if not filtered:
            return 0

        snapshots = await self._jupiter.get_by_mints(filtered)
        return await self._process_snapshots(list(snapshots.values()), source_tag, now)

    async def _process_snapshots(
        self, snapshots: list[TokenSnapshot], source_tag: str, now_ts: float
    ) -> int:
        # Evaluate highest net-inflow candidates first.
        if not self._cfg.revival_mode:
            ordered = sorted(
                snapshots,
                key=lambda s: (s.net_buy_1h, s.buy_vol_5m - s.sell_vol_5m),
                reverse=True,
            )
        else:
            ordered = sorted(
                snapshots,
                key=lambda s: (s.buy_vol_5m - s.sell_vol_5m, -s.mcap),
                reverse=True,
            )
        enrolled = 0
        prev_alerts = self._watcher.alerts_dispatched_count
        for snap in ordered:
            eval_ts = time.time()
            if self._store.should_skip_fast(snap.mint, eval_ts):
                continue
            has_cat, _, _ = self._catalyst.match_candidate(snap.symbol, snap.name, eval_ts)
            verdict = evaluate_prefilter(
                snap,
                self._cfg,
                self._store,
                now_ts=eval_ts,
                proactive_catalyst=False,
                has_catalyst=has_cat,
            )
            if not verdict.passed:
                continue
            # Smooth out back-to-back alerts discovered inside the same batch sweep
            if self._watcher.alerts_dispatched_count > prev_alerts:
                await asyncio.sleep(1.2)
                eval_ts = time.time()
            prev_alerts = self._watcher.alerts_dispatched_count
            if await self._watcher.enroll_candidate(
                snap=snap,
                age_minutes=verdict.age_minutes,
                source_tag=source_tag,
                is_proactive_dormant=False,
                is_coiled_candidate=verdict.is_coiled_candidate,
                now_ts=eval_ts,
            ):
                enrolled += 1
        return enrolled

    async def run_birdeye_sweep_once(self) -> int:
        if not self._birdeye.enabled:
            return 0

        if not self._cfg.revival_mode:
            bucket = "screener"
            idx = self._birdeye_sweep_idx % 4
            self._birdeye_sweep_idx += 1
            age_cutoff = int(time.time() - self._cfg.min_token_age_minutes * 60.0)
            if idx == 0:
                sort_by = "volume_1h_usd"
                min_mc = self._cfg.min_market_cap_usd
                max_mc = min(40000.0, self._cfg.coiled_ingest_max_mcap_usd)
                min_liq = min(500.0, self._cfg.min_liquidity_usd)
                max_listing_ts: int | None = age_cutoff
            elif idx == 1:
                sort_by = "volume_1h_usd"
                min_mc = max(self._cfg.min_market_cap_usd, 30000.0)
                max_mc = self._cfg.coiled_ingest_max_mcap_usd
                min_liq = self._cfg.coiled_min_graduated_liquidity_usd
                max_listing_ts = age_cutoff
            elif idx == 2:
                sort_by = "volume_5m_usd"
                min_mc = self._cfg.min_market_cap_usd
                max_mc = min(120000.0, self._cfg.coiled_ingest_max_mcap_usd)
                min_liq = min(500.0, self._cfg.min_liquidity_usd)
                max_listing_ts = age_cutoff
            else:
                sort_by = "volume_1h_usd"
                min_mc = self._cfg.min_market_cap_usd
                max_mc = self._cfg.coiled_ingest_max_mcap_usd
                min_liq = min(500.0, self._cfg.min_liquidity_usd)
                max_listing_ts = None

            mints = await self._birdeye.list_microcap_candidates(
                min_mcap=min_mc,
                max_mcap=max_mc,
                min_liquidity=min_liq,
                sort_by=sort_by,
                limit=100,
                bucket=bucket,
                max_recent_listing_time=max_listing_ts,
            )
            return await self.ingest_mints(mints, source_tag=f"birdeye_{bucket}:{sort_by}")

        turbo = self._catalyst.is_turbo_active() and await self._birdeye.can_turbo_sweep()
        bucket = "turbo" if turbo else "screener"
        cycle_len = 6 if self._cfg.coiled_mode else 4
        idx = self._birdeye_sweep_idx % cycle_len
        self._birdeye_sweep_idx += 1

        if idx == 5 and self._cfg.coiled_mode:
            # Dedicated 1h absorption sweep (0 extra daily CUs: shares the same 95s cruise timer).
            # Alternates $1.8k-$50k and $20k-$250k MCap bands so $200k pools never crowd out
            # sub-$30k coiled bases inside Birdeye's 100-item page.
            coiled_band = self._coiled_sweep_idx % 2
            self._coiled_sweep_idx += 1
            sort_by = "volume_1h_usd"
            if coiled_band == 0:
                min_mc = max(self._cfg.min_market_cap_usd, 20000.0)
                max_mc = self._cfg.coiled_ingest_max_mcap_usd
                min_liq = self._cfg.coiled_min_graduated_liquidity_usd
            else:
                min_mc = self._cfg.min_market_cap_usd
                max_mc = min(50000.0, self._cfg.coiled_ingest_max_mcap_usd)
                min_liq = min(500.0, self._cfg.min_liquidity_usd)
            max_listing_ts = int(
                time.time() - self._cfg.min_token_age_minutes * 60.0
            )
        else:
            sort_by = "trade_5m_count" if idx == 1 else "volume_5m_usd"
            min_mc = self._cfg.min_market_cap_usd
            max_mc = self._cfg.ingest_max_market_cap_usd
            min_liq = min(500.0, self._cfg.min_liquidity_usd)
            # Filter out <90m launches server-side on sweeps 0, 1, 2, 4 (reaching ~$50 5m wakeups),
            # while leaving idx == 3 unfiltered to catch ancient `recent_listing_time=null` OGs.
            max_listing_ts = (
                None
                if idx == 3
                else int(time.time() - self._cfg.min_token_age_minutes * 60.0)
            )

        mints = await self._birdeye.list_microcap_candidates(
            min_mcap=min_mc,
            max_mcap=max_mc,
            min_liquidity=min_liq,
            sort_by=sort_by,
            limit=100,
            bucket=bucket,
            max_recent_listing_time=max_listing_ts,
        )
        return await self.ingest_mints(mints, source_tag=f"birdeye_{bucket}:{sort_by}")

    async def run_aux_zero_cu_sweep_once(self) -> int:
        now = time.time()
        if not self._cfg.revival_mode:
            cat_rotations: tuple[tuple[str, str], ...] = (
                ("toporganicscore", "1h"),
                ("toporganicscore", "5m"),
                ("toptrending", "5m"),
                ("toptraded", "1h"),
            )
        elif self._cfg.coiled_mode:
            cat_rotations = (
                ("toporganicscore", "5m"),
                ("toptrending", "5m"),
                ("toptraded", "5m"),
                ("toporganicscore", "1h"),
            )
        else:
            cat_rotations = (
                ("toporganicscore", "5m"),
                ("toptrending", "5m"),
                ("toptraded", "5m"),
            )
        cat, interval = cat_rotations[self._jup_cat_idx % len(cat_rotations)]
        self._jup_cat_idx += 1

        snaps = await self._jupiter.get_category(
            category=cat, interval=interval, limit=100
        )
        enrolled = await self._process_snapshots(snaps, f"jup_{cat}_{interval}", now)

        if self._cfg.revival_mode:
            # Runner-Triggered OG Hunt: if a $100k+ coin is breaking out hard (+25% 5m, >=$25k 5m vol),
            # proactively hunt & watch its dormant sub-$20k OGs even before 4 slop copies deploy!
            enrolled += await self._hunt_ogs_for_breakout_runner(snaps, now)

        # Supplement with GeckoTerminal 5m/1h Solana pools (free public endpoint)
        if not self._cfg.revival_mode:
            gecko_dur = "1h" if (self._gecko_sweep_idx % 2) == 0 else "5m"
        elif self._cfg.coiled_mode and (self._gecko_sweep_idx % 3) == 2:
            gecko_dur = "1h"
        else:
            gecko_dur = "5m"
        self._gecko_sweep_idx += 1
        gecko_mints = await self._fetch_gecko_5m_mints(duration=gecko_dur)
        if gecko_mints:
            enrolled += await self.ingest_mints(gecko_mints, f"gecko_{gecko_dur}")
        return enrolled

    async def _hunt_ogs_for_breakout_runner(
        self, snaps: list[TokenSnapshot], now_ts: float
    ) -> int:
        if len(self._runner_og_searched) > 2000:
            cutoff = now_ts - self.RUNNER_OG_COOLDOWN_SEC
            self._runner_og_searched = {
                k: ts for k, ts in self._runner_og_searched.items() if ts >= cutoff
            }

        for snap in snaps:
            if snap.mcap < 45_000.0 or snap.vol_5m < 10_000.0 or snap.price_change_5m < 25.0:
                continue
            sym_kws = extract_keywords(snap.symbol, "")
            if not sym_kws:
                continue
            kw = next(iter(sym_kws))
            last_ts = self._runner_og_searched.get(kw, 0.0)
            if (now_ts - last_ts) < self.RUNNER_OG_COOLDOWN_SEC:
                continue
            self._runner_og_searched[kw] = now_ts
            return await self.handle_proactive_keyword_burst(
                kw, burst_count=0, source_prefix="runner_og"
            )
        return 0

    async def _fetch_gecko_5m_mints(self, duration: str = "5m") -> list[str]:
        max_fdv = (
            self._cfg.coiled_ingest_max_mcap_usd
            if (self._cfg.coiled_mode or self._cfg.stealth_mode)
            else self._cfg.ingest_max_market_cap_usd
        )
        async with self._gecko_gate.acquire():
            try:
                resp = await self._http.get(
                    self.GECKO_TRENDING_URL,
                    params={"duration": duration, "page": 1},
                    headers={"Accept": "application/json;version=20230302"},
                )
                if resp.status_code != 200:
                    return []
                body = resp.json()
            except httpx.HTTPError:
                return []

        rows = (body or {}).get("data") or []
        mints: list[str] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            attrs = row.get("attributes") if isinstance(row.get("attributes"), dict) else {}
            fdv_raw = attrs.get("fdv_usd") or attrs.get("market_cap_usd")
            if fdv_raw is not None:
                try:
                    fdv = float(fdv_raw)
                    if fdv > max_fdv or fdv < self._cfg.min_market_cap_usd:
                        continue
                except (TypeError, ValueError):
                    pass

            rels = row.get("relationships") if isinstance(row.get("relationships"), dict) else {}
            dex_id = str(((rels.get("dex") or {}).get("data") or {}).get("id") or "").lower()
            if self._cfg.avoid_meteora and "met" in dex_id:
                continue
            base = ((rels.get("base_token") or {}).get("data") or {}).get("id") or ""
            if isinstance(base, str) and base.startswith("solana_"):
                mints.append(base[len("solana_") :])
        return mints
