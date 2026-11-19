/**
 * What the paper bot says in the owner's chat besides the panel and the cards (screens.ts): the sale, skip and close
 * lines, the status and the switch replies. Pure, so the wording is tested.
 */
import { duration, type EngineState, type Mode, type Sale } from './engine.js';
import type { CallSize } from './sizing.js';
import type { LaneFigures } from './store.js';

/**
 * A token's symbol and name are chosen by its creator: control characters, line breaks and bidirectional overrides
 * are removed and the length is capped, so no token can reshape the owner's chat.
 */
export function clean(text: string, max: number): string {
  const stripped = text.replace(/[\u0000-\u001f\u007f-\u009f‎‏‪-‮⁦-⁩]/g, ' ').replace(/\s+/g, ' ').trim();
  return stripped.length > max ? `${stripped.slice(0, max - 1)}…` : stripped || '?';
}

export const usd = (value: number): string => {
  const abs = Math.abs(value);
  const text = abs >= 100 ? abs.toFixed(0) : abs.toFixed(2);
  return `${value < 0 ? '-' : ''}$${Number(text).toLocaleString('en-US', { minimumFractionDigits: abs >= 100 ? 0 : 2, maximumFractionDigits: abs >= 100 ? 0 : 2 })}`;
};
export const signedUsd = (value: number): string => (value >= 0 ? `+${usd(value)}` : usd(value));
export const pct = (value: number, digits = 1): string => `${value >= 0 ? '+' : ''}${(value * 100).toFixed(digits)}%`;
export const price = (value: number): string => (value >= 1 ? value.toFixed(4) : value.toPrecision(4));
export const tokenCount = (value: number): string => (value >= 1e6 ? `${(value / 1e6).toFixed(2)}M` : value >= 1e3 ? `${(value / 1e3).toFixed(1)}k` : value.toFixed(0));
/** The owner's fixed size as it is named in the chat: `$50 ticket`, `$12.50 ticket`. */
export const ticket = (value: number): string => `${Number.isInteger(value) ? `$${value.toLocaleString('en-US')}` : usd(value)} ticket`;

/** The note for a call that is not bought (the pause has its own): the size, and what stopped it. */
export function skipText(symbol: string, size: CallSize, at: { reserveBase: number | null; cash: number; supplyPct: number }): string {
  const head = `PAPER skipped ${clean(symbol, 16)}:`;
  const pool = tokenCount(at.reserveBase ?? 0);
  switch (size.skip) {
    case 'no call price': return `${head} the call carries no price.`;
    case 'no supply': return `${head} the token's supply is unknown, so ${at.supplyPct}% of it cannot be sized.`;
    case 'pool': return size.by === 'ticket'
      ? `${head} the pool holds only ${pool} tokens, too few for the ${ticket(size.spendUsd)} (${tokenCount(size.tokens)} at the call price).`
      : `${head} the pool holds only ${pool} tokens, too few to buy ${tokenCount(size.tokens)}.`;
    case 'cash': return size.by === 'ticket'
      ? `${head} the ${ticket(size.spendUsd)} is more than the cash, ${usd(at.cash)}.`
      : `${head} ${at.supplyPct}% of supply (${tokenCount(size.tokens)} tokens) costs ${usd(size.spendUsd)}, cash is ${usd(at.cash)}.`;
    default: return `${head} not sized.`;
  }
}

export interface StatusFigures {
  /** The fixed ticket per call; null when calls are sized by supply share. */
  ticketUsd: number | null;
  /** True when fixed-ticket buys are gated against real cash on hand (`PAPER_CASH_GATE=1`). */
  cashGate?: boolean;
  startUsd: number;
  /** With a ticket the bankroll is notional: the cash may be below zero. */
  cashUsd: number;
  equityUsd: number;
  /** What the open positions cost: the capital at risk. */
  openCostUsd: number;
  closed: number;
  wins: number;
  realizedUsd: number;
  feesUsd: number;
  /** Equal-weight mean of proceeds / cost - 1 over the closed positions; null before the first close. */
  meanReturn: number | null;
  /** The same figures by lane (2026-11-05, store.ts byLane): normal and thin curve always, a later lane after them. */
  lanes: readonly LaneFigures[];
  /** The time rule's window: a lane's 2x count is the calls that printed 2x within it. */
  timeStopMs: number;
  open: ReadonlyArray<{ id: number; symbol: string; mode: Mode; pendingMode: Mode | null; priceMultiple: number; valueUsd: number; costUsd: number }>;
}

/** One lane's line: `thin curve · 3 calls · 2 closed · mean per call +12.0% · 2× 1`, or `thin curve · 0 calls` while empty. */
export function laneText(lane: LaneFigures): string {
  const head = `${clean(lane.lane, 24)} · ${lane.calls} call${lane.calls === 1 ? '' : 's'}`;
  if (lane.calls === 0) return head;
  return `${head} · ${lane.closed} closed${lane.meanReturn === null ? '' : ` · mean per call ${pct(lane.meanReturn)}`} · 2× ${lane.hit2x}`;
}

/**
 * The /paper reply. With a ticket (2026-10-29) the bankroll is notional and the cash may go below zero, so the percent
 * on the start is left out (it would measure the start, not the calls) and the mean return per closed call carries
 * the result; by supply share a start of zero has no percent either. Under the totals, one line per lane (2026-11-05):
 * the thin-curve lane's undo rule compares its 2x rate and its mean per call with the normal lane's, so both are read
 * here off the ledger's own fills; the totals line itself is unchanged.
 */
export function statusReport(s: StatusFigures): string {
  const head = s.ticketUsd !== null
    ? s.cashGate
      ? `Paper bot · ${ticket(s.ticketUsd)} per call · equity ${usd(s.equityUsd)}${s.startUsd > 0 ? ` (${pct(s.equityUsd / s.startUsd - 1)} on ${usd(s.startUsd)})` : ''} · cash ${usd(s.cashUsd)}`
      : `Paper bot · ${ticket(s.ticketUsd)} per call, notional bankroll · equity ${usd(s.equityUsd)} on ${usd(s.startUsd)} · cash ${usd(s.cashUsd)}`
    : `Paper bot · equity ${usd(s.equityUsd)}${s.startUsd > 0 ? ` (${pct(s.equityUsd / s.startUsd - 1)} on ${usd(s.startUsd)})` : ''} · cash ${usd(s.cashUsd)}`;
  return [
    head,
    `Closed ${s.closed} · wins ${s.wins}${s.meanReturn === null ? '' : ` · mean per call ${pct(s.meanReturn)}`} · realised ${signedUsd(s.realizedUsd)} · fees ${usd(s.feesUsd)}`,
    `By lane (2× = printed 2× the call within ${duration(s.timeStopMs)}):`,
    ...s.lanes.map(laneText),
    `Open ${s.open.length}${s.open.length ? ` · cost ${usd(s.openCostUsd)} at risk:` : ''}`,
    ...s.open.map(row => `#${row.id} ${clean(row.symbol, 16)} · ${row.mode}${row.pendingMode ? ` → ${row.pendingMode}` : ''} · ${row.priceMultiple.toFixed(2)}× call · ${usd(row.valueUsd)} of ${usd(row.costUsd)}`),
  ].join('\n');
}

/** A sale line; one from a catch-up (more than a minute old when sent) carries its own time. */
export function saleText(symbol: string, sale: Sale, state: EngineState, now = sale.at): string {
  const share = state.base > 0 ? sale.tokens / state.base : 0;
  const multiple = sale.price / state.callPrice;
  const left = state.base > 0 ? state.live / state.base : 0;
  const when = now - sale.at > 60_000 ? ` · ${new Date(sale.at).toISOString().slice(11, 16)} UTC` : '';
  return `SOLD ${(share * 100).toFixed(1)}% of ${clean(symbol, 16)} · ${sale.reason} · at ${multiple.toFixed(2)}× the call (${(sale.price / state.avgCost).toFixed(2)}× cost) · ${usd(sale.netUsd)} back`
    + (state.closed ? '' : ` · ${(left * 100).toFixed(1)}% left`) + when;
}

export function closeText(symbol: string, state: EngineState, equityUsd: number): string {
  const pnl = state.realisedNet - state.costUsd;
  return `CLOSED ${clean(symbol, 16)} · ${usd(state.realisedNet)} back of ${usd(state.costUsd)} (${signedUsd(pnl)}, ${pct(pnl / state.costUsd)}) · equity ${usd(equityUsd)}`;
}

export function switchText(symbol: string, mode: Mode, state: EngineState, timeStopMultiple = 2, trailing = { profitLock: false, runnerTrail: false }): string {
  const rungs = state.resting.filter(rung => rung.leaveAt === null).map(rung => `${rung.multiple}×`).join(', ') || 'none left';
  const anyTrailing = trailing.profitLock || trailing.runnerTrail;
  const extra = mode === 'conviction'
    ? (trailing.profitLock ? `No trail; a profit-lock stop already armed stays where it is but stops ratcheting${state.lock.frozen ? ` (resting at ${price(state.lock.pending?.stop ?? state.lock.stop ?? 0)})` : ''}; ` : '')
      + `the ${timeStopMultiple}× time rule no longer applies. The stop loss stays until the cost is back.`
    : (anyTrailing ? 'Trailing stops (as configured) apply again from the next tick; ' : '')
      + `the ${timeStopMultiple}× time rule applies again (a play past its window without ${timeStopMultiple}× is sold at the next tick). The stop loss stays.`;
  return `${mode === 'conviction' ? 'Conviction' : 'Normal'} play · ${clean(symbol, 16)}. Rungs resting: ${rungs}. ${extra.charAt(0).toUpperCase()}${extra.slice(1)}`;
}

export const PAPER_MENU_COMMANDS: ReadonlyArray<{ command: string; description: string }> = [
  { command: 'positions', description: 'Open paper bags & live exit values' },
  { command: 'stats', description: 'Paper equity, win rate & lane breakdown' },
  { command: 'help', description: 'Paper fills, exits & Play modes' },
];

export type PaperCommandAction = 'panel' | 'stats' | 'help' | 'unknown' | 'ignore';

export function routePaperCommand(text: string): PaperCommandAction {
  const trimmed = text.trim();
  if (!trimmed.startsWith('/')) return 'ignore';
  const command = trimmed.split(/\s+/)[0]?.toLowerCase().replace(/@.*$/, '') ?? '';
  if (command === '/start' || command === '/positions') return 'panel';
  if (command === '/stats') return 'stats';
  if (command === '/help') return 'help';
  return 'unknown';
}

export const HELP = [
  'Paper bot commands:',
  '/positions  open paper bags & live SOL/USD exit values (or /start)',
  '/stats      equity, closed win rate & lane breakdown',
  '/help       this guide',
  'A card’s Play chip switches that bag between Normal and Conviction.',
].join('\n');
