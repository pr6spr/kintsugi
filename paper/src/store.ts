/**
 * The paper ledger: cash, positions (with the exit engine's state as JSON), every simulated fill, and the cursors
 * that make a restart resume exactly where it stopped (last alert taken, last print applied per position).
 */
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { LANES } from './lane.js';
import type { CallSize } from './sizing.js';

export interface PositionRow {
  id: number;
  alertId: number;
  mint: string;
  symbol: string;
  name: string;
  openedAt: number;
  entryPrice: number;
  costUsd: number;
  tokens: number;
  mode: 'normal' | 'conviction';
  status: 'open' | 'closed';
  closedAt: number | null;
  closeReason: string | null;
  proceedsUsd: number;
  cardMessageId: number | null;
  alertMessageId: number | null;
  cursorAt: number;
  cursorSig: string;
  lastPrice: number;
  lastPriceAt: number;
  state: Record<string, unknown>;
}

/** One lane's per-call figures (2026-11-05, lane.ts): what the undo rule of the thin-curve lane reads off the ledger. */
export interface LaneFigures {
  lane: string;
  /** Positions opened on the lane (every taken call, open or closed). */
  calls: number;
  closed: number;
  /** Equal-weight mean of proceeds / cost - 1 over the lane's closed positions; null before its first close. */
  meanReturn: number | null;
  /** Positions whose price printed the time rule's multiple (2x) of the call within its window (engine hit2xAt). */
  hit2x: number;
}

export interface FillRow {
  positionId: number;
  at: number;
  side: 'buy' | 'sell';
  reason: string;
  tokens: number;
  price: number;
  usd: number;
  feeUsd: number;
}

export class PaperStore {
  private readonly db: DatabaseSync;
  private readonly statements = new Map<string, StatementSync>();

  constructor(path: string) {
    if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true });
    this.db = new DatabaseSync(path, { timeout: 5_000 });
    this.db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;');
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS positions (
        id INTEGER PRIMARY KEY AUTOINCREMENT, alert_id INTEGER NOT NULL UNIQUE, mint TEXT NOT NULL, symbol TEXT NOT NULL, name TEXT NOT NULL,
        opened_at INTEGER NOT NULL, entry_price REAL NOT NULL, cost_usd REAL NOT NULL, tokens REAL NOT NULL, mode TEXT NOT NULL,
        status TEXT NOT NULL, closed_at INTEGER, close_reason TEXT, proceeds_usd REAL NOT NULL DEFAULT 0,
        card_message_id INTEGER, alert_message_id INTEGER, cursor_at INTEGER NOT NULL, cursor_sig TEXT NOT NULL,
        last_price REAL NOT NULL, last_price_at INTEGER NOT NULL, state TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS positions_status ON positions(status);
      CREATE TABLE IF NOT EXISTS fills (
        id INTEGER PRIMARY KEY AUTOINCREMENT, position_id INTEGER NOT NULL, at INTEGER NOT NULL, side TEXT NOT NULL, reason TEXT NOT NULL,
        tokens REAL NOT NULL, price REAL NOT NULL, usd REAL NOT NULL, fee_usd REAL NOT NULL
      );
      CREATE INDEX IF NOT EXISTS fills_position ON fills(position_id, at);
      CREATE TABLE IF NOT EXISTS switches (
        id INTEGER PRIMARY KEY AUTOINCREMENT, position_id INTEGER NOT NULL, at INTEGER NOT NULL, from_mode TEXT NOT NULL, to_mode TEXT NOT NULL, by TEXT NOT NULL
      );
    `);
  }

  private prepare(sql: string): StatementSync {
    let statement = this.statements.get(sql);
    if (!statement) { statement = this.db.prepare(sql); this.statements.set(sql, statement); }
    return statement;
  }

  batch<T>(work: () => T): T {
    this.db.exec('BEGIN');
    try { const result = work(); this.db.exec('COMMIT'); return result; } catch (error) { this.db.exec('ROLLBACK'); throw error; }
  }

  getKv(key: string): string | undefined {
    const row = this.prepare('SELECT value FROM kv WHERE key = ?').get(key) as { value: string } | undefined;
    return row?.value;
  }

  setKv(key: string, value: string): void {
    this.prepare('INSERT INTO kv (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value').run(key, value);
  }

  cash(): number { return Number(this.getKv('cash') ?? 'NaN'); }
  setCash(value: number): void { this.setKv('cash', String(value)); }

  insertPosition(row: Omit<PositionRow, 'id'>): number {
    const result = this.prepare(`INSERT INTO positions (alert_id, mint, symbol, name, opened_at, entry_price, cost_usd, tokens, mode, status, closed_at, close_reason, proceeds_usd,
      card_message_id, alert_message_id, cursor_at, cursor_sig, last_price, last_price_at, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(
      row.alertId, row.mint, row.symbol, row.name, row.openedAt, row.entryPrice, row.costUsd, row.tokens, row.mode, row.status, row.closedAt, row.closeReason, row.proceedsUsd,
      row.cardMessageId, row.alertMessageId, row.cursorAt, row.cursorSig, row.lastPrice, row.lastPriceAt, JSON.stringify(row.state));
    return Number(result.lastInsertRowid);
  }

  updatePosition(row: PositionRow): void {
    this.prepare(`UPDATE positions SET mode = ?, status = ?, closed_at = ?, close_reason = ?, proceeds_usd = ?, card_message_id = ?, cursor_at = ?, cursor_sig = ?,
      last_price = ?, last_price_at = ?, state = ? WHERE id = ?`).run(
      row.mode, row.status, row.closedAt, row.closeReason, row.proceedsUsd, row.cardMessageId, row.cursorAt, row.cursorSig, row.lastPrice, row.lastPriceAt, JSON.stringify(row.state), row.id);
  }

  private toRow(raw: Record<string, unknown>): PositionRow {
    return {
      id: Number(raw.id), alertId: Number(raw.alert_id), mint: String(raw.mint), symbol: String(raw.symbol), name: String(raw.name), openedAt: Number(raw.opened_at),
      entryPrice: Number(raw.entry_price), costUsd: Number(raw.cost_usd), tokens: Number(raw.tokens), mode: raw.mode === 'conviction' ? 'conviction' : 'normal',
      status: raw.status === 'closed' ? 'closed' : 'open', closedAt: raw.closed_at === null ? null : Number(raw.closed_at), closeReason: raw.close_reason === null ? null : String(raw.close_reason),
      proceedsUsd: Number(raw.proceeds_usd), cardMessageId: raw.card_message_id === null ? null : Number(raw.card_message_id),
      alertMessageId: raw.alert_message_id === null ? null : Number(raw.alert_message_id), cursorAt: Number(raw.cursor_at), cursorSig: String(raw.cursor_sig),
      lastPrice: Number(raw.last_price), lastPriceAt: Number(raw.last_price_at), state: JSON.parse(String(raw.state)) as Record<string, unknown>,
    };
  }

  openPositions(): PositionRow[] {
    return (this.prepare("SELECT * FROM positions WHERE status = 'open' ORDER BY id").all() as Array<Record<string, unknown>>).map(raw => this.toRow(raw));
  }

  position(id: number): PositionRow | undefined {
    const raw = this.prepare('SELECT * FROM positions WHERE id = ?').get(id) as Record<string, unknown> | undefined;
    return raw ? this.toRow(raw) : undefined;
  }

  /** Whether a message is some position's own card (sales reply to it, so it is never turned into the panel). */
  isCardMessage(messageId: number): boolean {
    return this.prepare('SELECT 1 FROM positions WHERE card_message_id = ?').get(messageId) !== undefined;
  }

  hasAlert(alertId: number): boolean {
    return this.prepare('SELECT 1 FROM positions WHERE alert_id = ?').get(alertId) !== undefined;
  }

  recentClosed(limit: number): PositionRow[] {
    return (this.prepare("SELECT * FROM positions WHERE status = 'closed' ORDER BY closed_at DESC LIMIT ?").all(limit) as Array<Record<string, unknown>>).map(raw => this.toRow(raw));
  }

  insertFill(fill: FillRow): void {
    this.prepare('INSERT INTO fills (position_id, at, side, reason, tokens, price, usd, fee_usd) VALUES (?, ?, ?, ?, ?, ?, ?, ?)').run(
      fill.positionId, fill.at, fill.side, fill.reason, fill.tokens, fill.price, fill.usd, fill.feeUsd);
  }

  fills(positionId: number): FillRow[] {
    return (this.prepare('SELECT position_id AS positionId, at, side, reason, tokens, price, usd, fee_usd AS feeUsd FROM fills WHERE position_id = ? ORDER BY at, id').all(positionId) as unknown as FillRow[]);
  }

  insertSwitch(positionId: number, at: number, from: string, to: string, by: string): void {
    this.prepare('INSERT INTO switches (position_id, at, from_mode, to_mode, by) VALUES (?, ?, ?, ?, ?)').run(positionId, at, from, to, by);
  }

  /**
   * The ledger's results. `meanReturn` is the equal-weight mean of proceeds / cost - 1 over the closed positions (null
   * before the first close): with a fixed ticket it is the calls' own result (2026-10-29). `openCostUsd` is what the
   * open positions cost: the capital still at risk.
   */
  totals(): { positions: number; closed: number; wins: number; realizedUsd: number; costClosedUsd: number; feesUsd: number; meanReturn: number | null; openCostUsd: number } {
    const row = this.prepare(`SELECT COUNT(*) AS positions, SUM(status = 'closed') AS closed, SUM(status = 'closed' AND proceeds_usd > cost_usd) AS wins,
      SUM(CASE WHEN status = 'closed' THEN proceeds_usd - cost_usd ELSE 0 END) AS realized, SUM(CASE WHEN status = 'closed' THEN cost_usd ELSE 0 END) AS costClosed,
      AVG(CASE WHEN status = 'closed' AND cost_usd > 0 THEN proceeds_usd / cost_usd - 1 END) AS meanReturn,
      SUM(CASE WHEN status = 'open' THEN cost_usd ELSE 0 END) AS openCost FROM positions`).get() as Record<string, number | null>;
    const fees = this.prepare('SELECT COALESCE(SUM(fee_usd), 0) AS fees FROM fills').get() as { fees: number };
    return {
      positions: Number(row.positions ?? 0), closed: Number(row.closed ?? 0), wins: Number(row.wins ?? 0), realizedUsd: Number(row.realized ?? 0), costClosedUsd: Number(row.costClosed ?? 0),
      feesUsd: Number(fees.fees), meanReturn: row.meanReturn === null || row.meanReturn === undefined ? null : Number(row.meanReturn), openCostUsd: Number(row.openCost ?? 0),
    };
  }

  /**
   * The ledger's results by lane (2026-11-05): the same per-call figures as `totals()`, split on `state.lane` as it was
   * stored when the call was taken. A position from before the lane was stored counts as normal (no other lane existed
   * then). The known lanes (lane.ts LANES) are always present, in order, with zeros when empty; a lane stored under
   * another name (a cohort promoted later) follows them. `totals()` is unchanged: the lanes add up to it.
   */
  byLane(): LaneFigures[] {
    const defaultLane = LANES[0];
    const rows = this.prepare(`SELECT COALESCE(json_extract(state, '$.lane'), ?) AS lane, COUNT(*) AS calls, SUM(status = 'closed') AS closed,
      AVG(CASE WHEN status = 'closed' AND cost_usd > 0 THEN proceeds_usd / cost_usd - 1 END) AS meanReturn,
      SUM(json_extract(state, '$.hit2xAt') IS NOT NULL) AS hit2x FROM positions GROUP BY lane`).all(defaultLane) as Array<Record<string, unknown>>;
    const found = new Map<string, LaneFigures>(rows.map(row => [String(row.lane), {
      lane: String(row.lane), calls: Number(row.calls ?? 0), closed: Number(row.closed ?? 0),
      meanReturn: row.meanReturn === null || row.meanReturn === undefined ? null : Number(row.meanReturn), hit2x: Number(row.hit2x ?? 0),
    }]));
    const known = LANES.map(lane => found.get(lane) ?? { lane, calls: 0, closed: 0, meanReturn: null, hit2x: 0 });
    const others = [...found.values()].filter(figures => !LANES.includes(figures.lane)).sort((a, b) => a.lane.localeCompare(b.lane));
    return [...known, ...others];
  }

  close(): void { this.db.close(); }
}

/** A first start catches up the calls after PAPER_START_AFTER_ALERT; one with more than this many to catch up is refused. */
export const MAX_CATCH_UP = 20;

const SIZED_BY: Record<CallSize['by'], string> = { ticket: 'a fixed ticket (PAPER_CALL_USD > 0)', supply: 'supply share (PAPER_CALL_USD=0)' };

/**
 * Why this bot may not open the ledger at `path`, or null (2026-10-29). Checked before any Telegram call, so the restart
 * loop of a refused start stays off the Bot API; the reason is in the journal.
 * - A ledger written by another version holds positions in another shape, or (from '3') cash that means another thing.
 * - A ledger keeps the size it was started with (`sizing`, stored at its first start): a ticket ledger continued by
 *   supply share would skip every call against its notional cash, usually below zero by then, with a DM each, and its
 *   mean would mix both sizes; the reverse mixes them too. Another ticket amount is allowed: the mean is per call.
 * - A first start with more than MAX_CATCH_UP calls to catch up: a PAPER_START_AFTER_ALERT left from an older ledger
 *   (34 since 2026-10-16, 135 calls back by 2026-10-29). With the ticket every one of them is bought, about 4 DMs a call
 *   (card, BOUGHT, a sale, CLOSED), where the empty cash of the old size had made most of them a single skip line.
 */
export function startRefusal(
  ledger: { path: string; firstStart: boolean; version: string | undefined; sizing: string | undefined },
  bot: { version: string; sizing: CallSize['by']; startAfterAlertId: number; catchUpCalls: number },
): string | null {
  const fresh = 'with PAPER_START_AFTER_ALERT=0, from the newest call';
  if (ledger.firstStart) {
    return bot.catchUpCalls > MAX_CATCH_UP
      ? `PAPER_START_AFTER_ALERT=${bot.startAfterAlertId} would replay more than ${MAX_CATCH_UP} old calls into the new ledger ${ledger.path}, about 4 DMs each; set it to 0 to start from the newest call`
      : null;
  }
  if (ledger.version !== bot.version) {
    return `${ledger.path} was written by another paper-bot version (ledgerVersion ${ledger.version ?? 'none'}, need ${bot.version}); point PAPER_DB at a new file, or move it aside, to start a new ledger (${fresh})`;
  }
  if (ledger.sizing !== undefined && ledger.sizing !== bot.sizing) {
    return `${ledger.path} is sized by ${SIZED_BY[ledger.sizing as CallSize['by']] ?? ledger.sizing} and this bot by ${SIZED_BY[bot.sizing]}; set PAPER_CALL_USD back, or point PAPER_DB at a new file to start a new ledger (${fresh})`;
  }
  return null;
}
