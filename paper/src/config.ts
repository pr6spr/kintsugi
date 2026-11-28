/**
 * Kintsugi Paper-Trade Bot configuration (v6.0 Two-Stage Accumulation):
 * - Attached read-only to Kintsugi's SQLite database (`data/kintsugi.sqlite`, `alert_call_log` where `dispatched = 1`).
 * - Trades both v6.0 scanner lanes (`🧲 [STEALTH ACCUMULATION]` 65.0–84.9 and `🏺 [COILED BREAKOUT]` 64.0–80.9)
 *   independently so `/stats` compares `stealth accumulation` vs. `coiled breakout` head-to-head.
 * - Sizes each taken call at a `$500` fixed ticket (`PAPER_CALL_USD = 500`, `2.5%` of `$20,000` starting capital,
 *   cash-gated via `PAPER_CASH_GATE = 1`) on `data/kintsugi-paper-v6.sqlite`.
 * - Runs Hopper-agent's exact Normal / Conviction exit plays and owner-only private Telegram DM panels.
 */
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';

for (const candidate of [resolve(process.cwd(), '.env'), resolve(process.cwd(), '../.env')]) {
  if (existsSync(candidate) && typeof process.loadEnvFile === 'function') {
    try {
      process.loadEnvFile(candidate);
    } catch {
      /* systemd EnvironmentFile already populates process.env */
    }
  }
}

const env = process.env;
const num = (name: string, fallback: number): number => {
  const value = Number(env[name]);
  return Number.isFinite(value) && env[name] !== undefined && env[name] !== '' ? value : fallback;
};

function required(name: string): string {
  const value = env[name]?.trim();
  if (!value) throw new Error(`${name} is required`);
  return value;
}

const dataDir = resolve(env.DATA_DIR ?? (existsSync(resolve(process.cwd(), 'data')) ? 'data' : '../data'));
const scannerDbOverride = env.KINTSUGI_DB_PATH?.trim();
const ledgerPath = env.PAPER_DB?.trim();
const chatId = required('PAPER_TELEGRAM_CHAT_ID');
if (!/^[1-9][0-9]{4,15}$/.test(chatId)) {
  throw new Error("PAPER_TELEGRAM_CHAT_ID must be the owner's private chat (a positive user id)");
}

const callUsd = num('PAPER_CALL_USD', 500);
if (!(callUsd >= 0)) {
  throw new Error('PAPER_CALL_USD must be a ticket in USD, or 0 for supply-share sizing');
}

const minScore = num('PAPER_MIN_SCORE', 64.0);
const maxScore = num('PAPER_MAX_SCORE', 80.9);
if (!(maxScore >= minScore)) {
  throw new Error('PAPER_MAX_SCORE must be >= PAPER_MIN_SCORE');
}

export const paperConfig = {
  telegramBotToken: required('TELEGRAM_BOT_TOKEN'),
  jupiterApiKey: env.JUPITER_API_KEY?.trim() ?? '',
  chatId,
  ownerId: Number(chatId),
  dataDir,
  scannerDbPath: scannerDbOverride ? resolve(scannerDbOverride) : `${dataDir}/kintsugi.sqlite`,
  dbPath: ledgerPath ? resolve(ledgerPath) : `${dataDir}/kintsugi-paper-v6.sqlite`,
  pausedFlag: `${dataDir}/kintsugi-paper.paused`,
  healthPort: num('PAPER_HEALTH_PORT', 8791),
  startUsd: num('PAPER_START_USD', 20_000),
  /** >0 = fixed all-in USD ticket per call (`$500` default); 0 = supply-share sizing (`PAPER_SUPPLY_PCT`% of supply). */
  callUsd,
  /** Enforces real bankroll cash gating (`cash >= spendUsd`) even on fixed-ticket sizing (`PAPER_CASH_GATE=1`). */
  cashGate: num('PAPER_CASH_GATE', 1) !== 0,
  /** Target percentage of each sweet-spot token's total supply when `callUsd == 0`. */
  supplyPct: num('PAPER_SUPPLY_PCT', 2.5),
  /** Caps fixed-ticket spend on small-cap curves at `maxSupplyPct`% of supply (`min(callUsd, 2.5% supply)`). */
  maxSupplyPct: num('PAPER_MAX_SUPPLY_PCT', 2.5),
  /** Blocks legacy Catalyst Revival calls (`catalyst_echo == 1` on `revival`); copycat-matched Accumulation calls stay allowed. */
  organicOnly: num('PAPER_ORGANIC_ONLY', 1) !== 0,
  /** Trades Mode A (`🏺 [COILED BREAKOUT]`, `<= $250k` MCap) by default in v6.0 (`PAPER_INCLUDE_COILED=1`). */
  includeCoiled: num('PAPER_INCLUDE_COILED', 1) !== 0,
  /** Raw 0-bid Pump.fun checkmark flips are excluded from Paper by default (`PAPER_INCLUDE_VERIFIED=0`). */
  includeVerified: num('PAPER_INCLUDE_VERIFIED', 0) !== 0,
  /** Stealth Accumulation calls are paused by default (`PAPER_INCLUDE_STEALTH=0`). */
  includeStealth: num('PAPER_INCLUDE_STEALTH', 0) !== 0,
  /** Alpha Convergence calls are isolated from Revival Paper by default (`PAPER_INCLUDE_ALPHA=0`). */
  includeAlpha: num('PAPER_INCLUDE_ALPHA', 0) !== 0,
  minScore,
  maxScore,
  /** First start only: 0 starts after the newest existing alert so historical calls are not replayed. */
  startAfterAlertId: num('PAPER_START_AFTER_ALERT', 0),
  /** Normal play time rule: sold whole at 3 h unless it printed 2x the call price within 3 h. */
  timeStopMs: num('PAPER_TIME_STOP_MIN', 180) * 60_000,
  timeStopMultiple: num('PAPER_TIME_STOP_MULTIPLE', 2),
  /** Optional fixed partial cost-derisk rung below 2.5x (e.g. 1.9x selling 40%); 0 = legacy Hopper r2_5 profile. */
  earlyRungMultiple: num('PAPER_EARLY_RUNG_MULT', 0),
  earlyRungShareBps: num('PAPER_EARLY_RUNG_SHARE_BPS', 4_000),
  /** Dead-tape DOA invalidation window (minutes) and max peak multiple (30m / 1.15x legacy; 15m / 1.08x opt-in). */
  doaMinutes: num('PAPER_DOA_MINUTES', 30),
  doaMaxPeakMult: num('PAPER_DOA_MAX_PEAK_MULT', 1.15),
  /** Optional one-shot +90m grace extension at 3h time-stop when spot >= +pct% and netFlow > 0 (0 = disabled). */
  timeStopExtendMinGainPct: num('PAPER_TIME_STOP_EXTEND_GAIN_PCT', 0),
  /** Optional EV-tier ticket sizing multiplier (`1.0x` <$9k revival, `0.5x` $9k-$14.5k revival, `0.4x` coiled). */
  evTierSizing: num('PAPER_EV_TIER_SIZING', 0) !== 0,
  /** Trailing stops off by owner preference; `post-2.5x profit floor` and `30m dead-tape` remain active in Normal mode. */
  profitLock: num('PAPER_PROFIT_LOCK', 0) !== 0,
  runnerTrail: num('PAPER_RUNNER_TRAIL', 0) !== 0,
  stopLossPct: num('PAPER_STOP_LOSS_PCT', 40),
  poolImpact: num('PAPER_POOL_IMPACT', 1) !== 0,
  feeBps: num('PAPER_FEE_BPS', 100),
  slippageBps: num('PAPER_SLIPPAGE_BPS', 100),
  horizonMs: num('PAPER_HORIZON_H', 72) * 3600_000,
  tickMs: num('PAPER_TICK_MS', 5_000),
  dexEveryMs: num('PAPER_DEX_EVERY_MS', 5_000),
};

export type PaperConfig = typeof paperConfig;
