/**
 * Kintsugi Paper-Trade Bot configuration:
 * - Attached read-only to Kintsugi's SQLite database (`data/kintsugi.sqlite`, `alert_call_log` where `dispatched = 1`).
 * - Trades ONLY the Organic sweet spot (`catalyst_echo == 0`, `64.0 <= total_score <= 80.9`).
 * - Sizes each taken call at `2.5%` of total token supply (`PAPER_CALL_USD = 0`, `PAPER_SUPPLY_PCT = 2.5`) on `$10,000`
 *   starting capital (`PAPER_START_USD = 10000`), cash-gated on its own SQLite ledger (`data/kintsugi-paper.sqlite`).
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

const callUsd = num('PAPER_CALL_USD', 0);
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
  dbPath: ledgerPath ? resolve(ledgerPath) : `${dataDir}/kintsugi-paper.sqlite`,
  pausedFlag: `${dataDir}/kintsugi-paper.paused`,
  healthPort: num('PAPER_HEALTH_PORT', 8791),
  startUsd: num('PAPER_START_USD', 10_000),
  /** 0 = supply-share sizing (`PAPER_SUPPLY_PCT`% of supply, cash-gated against `cash`). */
  callUsd,
  /** Target percentage of each sweet-spot token's total supply (`2.5%` = 25M on a 1B token). */
  supplyPct: num('PAPER_SUPPLY_PCT', 2.5),
  /** Sweet-spot filter: Organic calls only (`catalyst_echo == 0`) within `[minScore, maxScore]`. */
  organicOnly: num('PAPER_ORGANIC_ONLY', 1) !== 0,
  minScore,
  maxScore,
  /** First start only: 0 starts after the newest existing alert so historical calls are not replayed. */
  startAfterAlertId: num('PAPER_START_AFTER_ALERT', 0),
  /** Normal play time rule: sold whole at 3 h unless it printed 2x the call price within 3 h. */
  timeStopMs: num('PAPER_TIME_STOP_MIN', 180) * 60_000,
  timeStopMultiple: num('PAPER_TIME_STOP_MULTIPLE', 2),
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
