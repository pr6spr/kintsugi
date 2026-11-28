/**
 * Kintsugi read-only scanner adapter + 0-CU live market feed:
 * - Reads dispatched calls (`dispatched = 1`) from Kintsugi's `alert_call_log` in `data/kintsugi.sqlite`.
 * - Enforces the Organic 64.0-80.9 sweet-spot filter (`catalyst_echo == 0`, `64.0 <= total_score <= 80.9`).
 * - Computes accurate constant-product reserves (`reserveBase`, `reserveQuoteUsd`) for both ungraduated pump.fun
 *   bonding curves (30 SOL * 1.073B virtual invariant) and graduated PumpSwap / Raydium AMM pools.
 * - Samples live prices, liquidity, and 5m flow every 5 s via DexScreener `/tokens/v1/solana` (with Jupiter `/tokens/v2`
 *   fallback for any missing mint) at zero Birdeye CU cost.
 */
import { statSync } from 'node:fs';
import { DatabaseSync, type StatementSync } from 'node:sqlite';
import type { DexSample, PrintFlow, Venue } from './engine.js';

export interface CallRow {
  alertId: number;
  mint: string;
  symbol: string;
  name: string;
  /** Alert timestamp in Unix milliseconds. */
  at: number;
  entryPrice: number | null;
  entryMcap: number | null;
  liquidityUsd: number | null;
  /** Total token supply in whole tokens (`mcap_usd / usd_price`), or null when unknown. */
  supply: number | null;
  totalScore: number;
  qualityScore?: number | null;
  convictionLabel: string;
  catalystEcho: boolean;
  setupType?: string;
  sourceTag?: string;
  scoreVersion?: string;
}

export interface SweetSpotRule {
  organicOnly: boolean;
  includeCoiled?: boolean;
  includeVerified?: boolean;
  includeStealth?: boolean;
  includeAlpha?: boolean;
  minScore: number;
  maxScore: number;
}

export interface LiveSample extends DexSample {
  dexId: string | null;
}

export interface Print {
  at: number;
  sig: string;
  price: number;
  source: 'tape' | 'dex';
  reserveBase: number | null;
  reserveQuoteUsd: number | null;
  side?: 1 | -1;
  quoteUsd?: number | null;
}

const PUMP_VIRTUAL_SOL = 30;
const PUMP_VIRTUAL_BASE = 1_073_000_000;
const SOL_MINT = 'So11111111111111111111111111111111111111112';
/** Solana launchpad bonding curves whose swap pricing follows virtual constant-product reserves rather than 50/50 AMM liquidity. */
const VIRTUAL_CURVE_DEX_IDS = new Set([
  'pumpfun',
  'meteoradbc',
  'launchlab',
  'raydium-launchlab',
  'letsbonk',
  'boop',
  'moonit',
]);

const positive = (value: unknown): number | null => {
  const n = Number(value);
  return value !== null && value !== undefined && Number.isFinite(n) && n > 0 ? n : null;
};

const finite = (value: unknown): number | null => {
  const n = Number(value);
  return value === undefined || value === null || !Number.isFinite(n) ? null : n;
};

/** Raw mint supply (a decimal integer string) to whole tokens; null when missing or malformed. */
export function supplyOf(raw: string | null | undefined, decimals: number | null | undefined): number | null {
  if (raw === null || raw === undefined || !/^[0-9]{1,30}$/.test(String(raw)) || decimals === null || decimals === undefined) return null;
  const value = Number(BigInt(String(raw))) / 10 ** Number(decimals);
  return Number.isFinite(value) && value > 0 ? value : null;
}

function isV7OrNewer(scoreVersion?: string): boolean {
  const m = /^v(\d+(?:\.\d+)?)/i.exec((scoreVersion ?? '').trim());
  if (!m) return false;
  const parsed = Number(m[1]);
  return Number.isFinite(parsed) && parsed >= 7.0;
}

export type SweetSpotSkipReason =
  | 'alpha_disabled'
  | 'stealth_disabled'
  | 'verified_disabled'
  | 'coiled_disabled'
  | 'catalyst'
  | 'score_outside_sweet_spot';

/** Returns the exact rejection reason if a call fails the active Paper filter, or null when accepted. */
export function sweetSpotSkipReason(
  call: Pick<CallRow, 'catalystEcho' | 'totalScore'> &
    Partial<Pick<CallRow, 'qualityScore' | 'setupType' | 'convictionLabel' | 'scoreVersion'>>,
  rule: SweetSpotRule,
): SweetSpotSkipReason | null {
  const setupLower = (call.setupType ?? '').trim().toLowerCase();
  const isCoiled =
    setupLower === 'coiled_breakout' ||
    /coiled\s+breakout/i.test(call.convictionLabel ?? '');
  const isVerified =
    setupLower === 'pump_verified' ||
    /^pump\s+verified$/i.test((call.convictionLabel ?? '').trim());
  const isStealth =
    setupLower === 'stealth_accum' ||
    /stealth\s+accumulation/i.test(call.convictionLabel ?? '');
  const isAlpha =
    setupLower === 'alpha_convergence' ||
    /alpha\s+convergence/i.test(call.convictionLabel ?? '');
  if (isAlpha && !rule.includeAlpha) return 'alpha_disabled';
  if (isStealth && !rule.includeStealth) return 'stealth_disabled';
  if (isVerified && !rule.includeVerified) return 'verified_disabled';
  if (isCoiled && !rule.includeCoiled) return 'coiled_disabled';
  // Copycat slop deployments can set catalystEcho=true on organic Stealth/Coiled/Verified/Alpha winners; only block legacy Catalyst Revivals.
  if (!isCoiled && !isVerified && !isStealth && !isAlpha && rule.organicOnly && call.catalystEcho) {
    return 'catalyst';
  }
  if (!Number.isFinite(call.totalScore)) return 'score_outside_sweet_spot';
  const isV7 = isV7OrNewer(call.scoreVersion);
  const rawScore =
    isV7 && typeof call.qualityScore === 'number' && Number.isFinite(call.qualityScore) && call.qualityScore > 0
      ? Math.max(call.totalScore, call.qualityScore)
      : call.totalScore;
  const rounded = Math.round(rawScore * 10) / 10;
  const monotonicV7 = isV7 || rule.maxScore >= 100;
  const effMax = monotonicV7
    ? 100.0
    : isVerified
      ? Math.max(rule.maxScore, 84.9)
      : isStealth || isAlpha
        ? rule.maxScore
        : Math.min(rule.maxScore, 80.9);
  return rounded >= rule.minScore - 1e-9 && rounded <= effMax + 1e-9
    ? null
    : 'score_outside_sweet_spot';
}

/** Whether a dispatched Kintsugi call passes the active Paper filter (v7.0+ monotonic 64.0-100.0; legacy v2-v6.8 capped at 80.9). */
export function isSweetSpotCall(
  call: Pick<CallRow, 'catalystEcho' | 'totalScore'> &
    Partial<Pick<CallRow, 'qualityScore' | 'setupType' | 'convictionLabel' | 'scoreVersion'>>,
  rule: SweetSpotRule,
): boolean {
  return sweetSpotSkipReason(call, rule) === null;
}

/** Whether a DexScreener `dexId` belongs to a Meteora pool (`meteora`, `meteoradbc`, `meteora-damm`, `meteora-dlmm`). */
export function isMeteoraDex(dexId: string | null | undefined): boolean {
  return (dexId ?? '').trim().toLowerCase().includes('met');
}

/** Pools whose USD liquidity follows the square root of price: launchpad bonding curves, PumpSwap, Raydium's AMM and CPMM. */
export function isConstantProduct(dexId: string | undefined, labels: readonly string[] | undefined): boolean {
  const id = (dexId ?? '').trim().toLowerCase();
  if (VIRTUAL_CURVE_DEX_IDS.has(id) || id === 'pumpswap') return true;
  if (id === 'raydium') return !(labels ?? []).some(label => /clmm/i.test(label));
  return false;
}

/**
 * Estimates constant-product pool pricing base reserve (whole tokens) and withdrawable real quote reserve (USD):
 * - On an ungraduated Solana launchpad bonding curve (`pumpfun`, `meteoradbc`, `launchlab`, `letsbonk`, `boop`, `moonit`,
 *   or a pre-Dex sub-$65k curve where liquidity is missing or <55% of MCap), swaps are priced on virtual reserves
 *   (`B_virt * Q_virt_sol = 30 * 1.073e9`), while real withdrawable SOL is `Q_virt - 30 SOL`.
 * - On a graduated / standard AMM (`pumpswap`, `raydium`, etc.), `reserveQuoteUsd = liquidityUsd / 2` and
 *   `reserveBase = reserveQuoteUsd / priceUsd`.
 */
export function estimateVenue(input: {
  priceUsd: number | null;
  liquidityUsd: number | null;
  dexId?: string | null;
  mint: string;
  mcapUsd?: number | null;
  solUsd?: number | null;
}): Venue {
  const price = positive(input.priceUsd);
  if (price === null) return { reserveBase: null, reserveQuoteUsd: null };
  const liq = positive(input.liquidityUsd);
  const mcap = positive(input.mcapUsd);
  const sol = positive(input.solUsd);
  const id = (input.dexId ?? '').trim().toLowerCase();

  const isVirtualCurve =
    VIRTUAL_CURVE_DEX_IDS.has(id) ||
    (id === '' &&
      (mcap === null ? input.mint.endsWith('pump') : mcap < 65_000) &&
      (liq === null || (mcap !== null && liq < mcap * 0.55)));

  if (isVirtualCurve) {
    const snapRealQuote = liq !== null ? liq / 2 : 0;
    if (sol !== null) {
      const v0Usd = PUMP_VIRTUAL_SOL * sol;
      const reserveBase = Math.sqrt((PUMP_VIRTUAL_SOL * PUMP_VIRTUAL_BASE * sol) / price);
      const virtQuoteUsd = reserveBase * price;
      const curveRealQuote = Math.max(0, virtQuoteUsd - v0Usd);
      const fallbackRealQuote = curveRealQuote === 0 && snapRealQuote === 0 && mcap !== null ? mcap * 0.08 : 0;
      const realQuote = Math.max(curveRealQuote, snapRealQuote, fallbackRealQuote);
      return {
        reserveBase: Number.isFinite(reserveBase) && reserveBase > 0 ? reserveBase : null,
        reserveQuoteUsd: realQuote > 0 ? realQuote : null,
      };
    }
    return {
      reserveBase: Math.max(snapRealQuote > 0 ? snapRealQuote / price : 0, 500_000_000),
      reserveQuoteUsd: snapRealQuote > 0 ? snapRealQuote : null,
    };
  }

  if (liq !== null) {
    const reserveQuoteUsd = liq / 2;
    const reserveBase = reserveQuoteUsd / price;
    return {
      reserveBase: Number.isFinite(reserveBase) && reserveBase > 0 ? reserveBase : null,
      reserveQuoteUsd,
    };
  }
  return { reserveBase: null, reserveQuoteUsd: null };
}

/**
 * Estimates incremental net USD order flow over `(prevAt, sample.at]` from DexScreener's rolling 5m window so
 * `EngineState.netFlow` powers the 30-minute dead-tape invalidation rule without needing raw gRPC swap rows.
 */
export function incrementalFlow(sample: Pick<DexSample, 'at' | 'vol5mUsd' | 'buys5m' | 'sells5m'>, prevAt: number): PrintFlow | undefined {
  const dt = Math.min(300_000, Math.max(0, sample.at - prevAt));
  const vol = sample.vol5mUsd ?? 0;
  const buys = sample.buys5m;
  const sells = sample.sells5m;
  if (!(dt > 0) || !(vol > 0) || buys === null || sells === null) return undefined;
  const txns = buys + sells;
  if (!(txns > 0)) return undefined;
  const netUsd = vol * (dt / 300_000) * ((buys - sells) / txns);
  if (!Number.isFinite(netUsd) || Math.abs(netUsd) < 1e-6) return undefined;
  return { side: netUsd > 0 ? 1 : -1, quoteUsd: Math.abs(netUsd) };
}

export class KintsugiReader {
  private readonly db: DatabaseSync;
  private readonly path: string;
  private readonly statements = new Map<string, StatementSync>();
  private hasSetupTypeCol: boolean | null = null;
  private hasChainCol: boolean | null = null;
  private hasSourceTagCol: boolean | null = null;
  private hasScoreVersionCol: boolean | null = null;
  private hasQualityScoreCol: boolean | null = null;

  constructor(path: string) {
    this.path = path;
    this.db = new DatabaseSync(path, { readOnly: true, timeout: 5_000 });
  }

  private hasColumn(name: string): boolean {
    try {
      const cols = this.db.prepare('PRAGMA table_info(alert_call_log)').all() as Array<{ name?: string }>;
      return cols.some(c => c.name === name);
    } catch {
      return false;
    }
  }

  private hasSetupType(): boolean {
    if (this.hasSetupTypeCol === null) this.hasSetupTypeCol = this.hasColumn('setup_type');
    return this.hasSetupTypeCol;
  }

  private hasChain(): boolean {
    if (this.hasChainCol === null) this.hasChainCol = this.hasColumn('chain');
    return this.hasChainCol;
  }

  private hasSourceTag(): boolean {
    if (this.hasSourceTagCol === null) this.hasSourceTagCol = this.hasColumn('source_tag');
    return this.hasSourceTagCol;
  }

  private hasScoreVersion(): boolean {
    if (this.hasScoreVersionCol === null) this.hasScoreVersionCol = this.hasColumn('score_version');
    return this.hasScoreVersionCol;
  }

  private hasQualityScore(): boolean {
    if (this.hasQualityScoreCol === null) this.hasQualityScoreCol = this.hasColumn('quality_score');
    return this.hasQualityScoreCol;
  }

  private prepare(sql: string): StatementSync {
    let statement = this.statements.get(sql);
    if (!statement) {
      statement = this.db.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }

  /** Highest `alert_call_log.id` recorded so far (used on first start so historical calls are not replayed). */
  maxAlertId(): number {
    const row = this.prepare('SELECT COALESCE(MAX(id), 0) AS id FROM alert_call_log').get() as { id: number };
    return Number(row.id);
  }

  /** Live dispatched Solana calls (`dispatched = 1`, `chain = 'solana'`) after `afterId`, oldest first. */
  callsAfter(afterId: number, limit = 50): CallRow[] {
    const setupExpr = this.hasSetupType() ? 'setup_type AS setupType' : "'revival' AS setupType";
    const sourceExpr = this.hasSourceTag() ? 'source_tag AS sourceTag' : "'' AS sourceTag";
    const versionExpr = this.hasScoreVersion() ? 'score_version AS scoreVersion' : "'' AS scoreVersion";
    const qualityExpr = this.hasQualityScore() ? 'quality_score AS qualityScore' : 'NULL AS qualityScore';
    const chainFilter = this.hasChain() ? " AND COALESCE(chain, 'solana') = 'solana'" : '';
    const rows = this.prepare(`
      SELECT id AS alertId, mint, symbol, name, alerted_at AS alertedAt,
             usd_price AS entryPrice, mcap_usd AS entryMcap, liquidity_usd AS liquidityUsd,
             total_score AS totalScore, ${qualityExpr}, conviction_label AS convictionLabel, catalyst_echo AS catalystEcho,
             ${setupExpr}, ${sourceExpr}, ${versionExpr}
      FROM alert_call_log
      WHERE id > ? AND dispatched = 1${chainFilter}
      ORDER BY id ASC
      LIMIT ?
    `).all(afterId, limit) as Array<Record<string, unknown>>;

    return rows
      .filter(raw => {
        const m = String(raw.mint ?? '').trim();
        return m.length > 0 && !m.startsWith('0x') && !m.startsWith('0X');
      })
      .map(raw => {
      const mint = String(raw.mint ?? '');
      const entryPrice = positive(raw.entryPrice);
      const entryMcap = positive(raw.entryMcap);
      const supply = entryPrice !== null && entryMcap !== null ? Math.round((entryMcap / entryPrice) * 1e6) / 1e6 : null;
      const alertedSec = Number(raw.alertedAt ?? 0);
      const at = alertedSec > 1e11 ? Math.round(alertedSec) : Math.round(alertedSec * 1000);
      const convictionLabel = String(raw.convictionLabel ?? '');
      const rawSetup = String(raw.setupType ?? '').trim();
      const setupType =
        rawSetup ||
        (/alpha\s+convergence/i.test(convictionLabel)
          ? 'alpha_convergence'
          : /stealth\s+accumulation/i.test(convictionLabel)
            ? 'stealth_accum'
            : /^pump\s+verified$/i.test(convictionLabel.trim())
              ? 'pump_verified'
              : /coiled\s+breakout/i.test(convictionLabel)
                ? 'coiled_breakout'
                : 'revival');
      return {
        alertId: Number(raw.alertId),
        mint,
        symbol: String(raw.symbol || mint.slice(0, 4)),
        name: String(raw.name || raw.symbol || mint.slice(0, 4)),
        at,
        entryPrice,
        entryMcap,
        liquidityUsd: positive(raw.liquidityUsd),
        supply: supply !== null && Number.isFinite(supply) && supply > 0 ? supply : null,
        totalScore: Number(raw.totalScore ?? 0),
        qualityScore: positive(raw.qualityScore),
        convictionLabel,
        catalystEcho: Number(raw.catalystEcho ?? 0) !== 0,
        setupType,
        sourceTag: String(raw.sourceTag ?? ''),
        scoreVersion: String(raw.scoreVersion ?? ''),
      };
    });
  }

  /** Heartbeat of the Kintsugi scanner in Unix ms (WAL/DB mtime + latest watchlist/young-mint write). */
  scannerTickAt(): number {
    let latestMs = 0;
    for (const candidate of [`${this.path}-wal`, this.path]) {
      try {
        latestMs = Math.max(latestMs, statSync(candidate).mtimeMs);
      } catch {
        /* ignore missing -wal */
      }
    }
    try {
      const row = this.prepare('SELECT COALESCE(MAX(enrolled_at), 0) AS ts FROM watched_candidates').get() as { ts: number } | undefined;
      if (row && Number(row.ts) > 0) latestMs = Math.max(latestMs, Number(row.ts) * 1000);
    } catch {
      /* optional table in minimal unit tests */
    }
    return Math.round(latestMs);
  }

  close(): void {
    this.db.close();
  }
}

const DEX = 'https://api.dexscreener.com/tokens/v1/solana';
const JUP_SEARCH = 'https://api.jup.ag/tokens/v2/search';

interface RawPair {
  baseToken?: { address?: string };
  priceUsd?: string;
  liquidity?: { usd?: number };
  volume?: { m5?: number; h1?: number };
  txns?: { m5?: { buys?: number; sells?: number } };
  priceChange?: { m5?: number };
  pairAddress?: string;
  dexId?: string;
  labels?: string[];
}

interface RawJupToken {
  id?: string;
  usdPrice?: number;
  liquidity?: number;
  stats5m?: {
    priceChange?: number;
    buyVolume?: number;
    sellVolume?: number;
    numBuys?: number;
    numSells?: number;
  };
  stats1h?: {
    buyVolume?: number;
    sellVolume?: number;
  };
  graduatedPool?: string;
}

/** Fetches live SOL/USD spot from DexScreener at 0 CU cost. */
export async function fetchSolUsd(): Promise<number | null> {
  try {
    const response = await fetch(`${DEX}/${SOL_MINT}`, {
      headers: { accept: 'application/json' },
      signal: AbortSignal.timeout(8_000),
    });
    if (!response.ok) return null;
    const pairs = (await response.json()) as RawPair[];
    let bestLiq = -1;
    let bestPrice: number | null = null;
    for (const pair of Array.isArray(pairs) ? pairs : []) {
      if (pair.baseToken?.address !== SOL_MINT) continue;
      const p = positive(pair.priceUsd);
      const liq = Number(pair.liquidity?.usd ?? 0);
      if (p !== null && liq > bestLiq) {
        bestLiq = liq;
        bestPrice = p;
      }
    }
    return bestPrice;
  } catch {
    return null;
  }
}

/**
 * Best-liquidity live sample for each mint via DexScreener `/tokens/v1/solana` (batches of 30), with automatic
 * Jupiter `/tokens/v2/search` fallback for any mint temporarily absent on DexScreener. Zero Birdeye CU usage.
 */
export async function dexSamples(mints: string[], at = Date.now(), jupiterApiKey = ''): Promise<Map<string, LiveSample>> {
  const unique = [...new Set(mints.filter(Boolean))];
  const out = new Map<string, LiveSample>();
  for (let i = 0; i < unique.length; i += 30) {
    const batch = unique.slice(i, i + 30);
    try {
      const response = await fetch(`${DEX}/${batch.join(',')}`, {
        headers: { accept: 'application/json' },
        signal: AbortSignal.timeout(10_000),
      });
      if (!response.ok) continue;
      const pairs = (await response.json()) as RawPair[];
      const best = new Map<string, RawPair>();
      for (const pair of Array.isArray(pairs) ? pairs : []) {
        const mint = pair.baseToken?.address;
        const price = Number(pair.priceUsd);
        if (!mint || !Number.isFinite(price) || price <= 0) continue;
        const current = best.get(mint);
        if (!current) {
          best.set(mint, pair);
          continue;
        }
        const pairMet = isMeteoraDex(pair.dexId);
        const curMet = isMeteoraDex(current.dexId);
        if (curMet && !pairMet) {
          best.set(mint, pair);
        } else if (curMet === pairMet && Number(pair.liquidity?.usd ?? 0) > Number(current.liquidity?.usd ?? 0)) {
          best.set(mint, pair);
        }
      }
      for (const [mint, pair] of best) {
        const liquidity = finite(pair.liquidity?.usd);
        out.set(mint, {
          at,
          priceUsd: Number(pair.priceUsd),
          liquidityUsd: liquidity !== null && liquidity > 0 ? liquidity : null,
          vol5mUsd: finite(pair.volume?.m5),
          vol1hUsd: finite(pair.volume?.h1),
          buys5m: finite(pair.txns?.m5?.buys),
          sells5m: finite(pair.txns?.m5?.sells),
          priceChange5m: finite(pair.priceChange?.m5),
          pairAddress: pair.pairAddress ?? null,
          constantProduct: isConstantProduct(pair.dexId, pair.labels),
          dexId: pair.dexId ?? null,
        });
      }
    } catch {
      /* next tick retries */
    }
  }

  // Ungraduated/migrating curves on DexScreener (`liquidityUsd === null`, e.g. Holden right before PumpSwap
  // migration) and sub-$1k dust side pools can serve stale pre-breakout curve quotes. Whenever `jupiterApiKey`
  // is available, refresh those mints via Jupiter `/tokens/v2/search` so Paper uses real-time curve/graduation pricing.
  const needsJupiter = unique.filter(mint => {
    const sample = out.get(mint);
    return !sample || sample.liquidityUsd === null || sample.liquidityUsd < 1_000;
  });
  if (needsJupiter.length > 0 && jupiterApiKey) {
    const jupiterResolved = new Set<string>();
    for (let i = 0; i < needsJupiter.length; i += 50) {
      const batch = needsJupiter.slice(i, i + 50);
      try {
        const response = await fetch(`${JUP_SEARCH}?query=${encodeURIComponent(batch.join(','))}`, {
          headers: { accept: 'application/json', 'x-api-key': jupiterApiKey },
          signal: AbortSignal.timeout(8_000),
        });
        if (!response.ok) continue;
        const items = (await response.json()) as RawJupToken[];
        for (const item of Array.isArray(items) ? items : []) {
          const mint = item.id;
          const price = positive(item.usdPrice);
          if (!mint || price === null) continue;
          jupiterResolved.add(mint);
          const existing = out.get(mint);
          const liq = positive(item.liquidity);
          if (
            existing &&
            existing.liquidityUsd !== null &&
            (liq === null || liq <= existing.liquidityUsd)
          ) {
            continue;
          }
          const s5 = item.stats5m;
          const s1 = item.stats1h;
          const vol5m = s5 && (s5.buyVolume !== undefined || s5.sellVolume !== undefined)
            ? (Number(s5.buyVolume ?? 0) + Number(s5.sellVolume ?? 0))
            : null;
          const vol1h = s1 && (s1.buyVolume !== undefined || s1.sellVolume !== undefined)
            ? (Number(s1.buyVolume ?? 0) + Number(s1.sellVolume ?? 0))
            : null;
          const graduated = Boolean(item.graduatedPool);
          const ungraduatedCurve = !graduated && (liq === null || liq < price * 1_000_000_000 * 0.55);
          const dexId = graduated
            ? 'pumpswap'
            : existing?.dexId ?? (ungraduatedCurve || mint.endsWith('pump') ? 'pumpfun' : null);
          out.set(mint, {
            at,
            priceUsd: price,
            liquidityUsd: liq,
            vol5mUsd: vol5m !== null && Number.isFinite(vol5m) ? vol5m : (existing?.vol5mUsd ?? null),
            vol1hUsd: vol1h !== null && Number.isFinite(vol1h) ? vol1h : (existing?.vol1hUsd ?? null),
            buys5m: finite(s5?.numBuys) ?? existing?.buys5m ?? null,
            sells5m: finite(s5?.numSells) ?? existing?.sells5m ?? null,
            priceChange5m: finite(s5?.priceChange) ?? existing?.priceChange5m ?? null,
            pairAddress: item.graduatedPool ?? existing?.pairAddress ?? null,
            constantProduct: graduated ? true : (existing ? existing.constantProduct : true),
            dexId,
          });
        }
      } catch {
        /* next tick retries */
      }
    }
    // If Jupiter temporarily timed out or omitted a mint mid-graduation, do not emit an unverified
    // `liquidityUsd === null` DexScreener curve cache on this 5s tick; let the next tick retry cleanly.
    for (const mint of needsJupiter) {
      const sample = out.get(mint);
      if (sample && sample.liquidityUsd === null && !jupiterResolved.has(mint)) {
        out.delete(mint);
      }
    }
  }
  return out;
}
