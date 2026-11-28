/**
 * The paper bot's /positions panel and position card, drawn the way Hopper-agent draws its own (hopper-ts
 * src/bot/screens/positions.ts, token-card.ts, ui/{num,table,theme}.ts): SOL first with USD as the second figure,
 * aligned figures in `<pre>` blocks at most 30 columns wide, ▲/▼ for direction, one button per bag that opens its
 * card, and Hopper's play chip. Telegram HTML; pure, so the layout is tested.
 */
import { duration, effectiveProfile, profileOf, type EngineState, type Mode } from './engine.js';
import type { InlineButton, InlineKeyboard } from './telegram.js';
import { clean, ticket } from './text.js';

// ---- numbers (ui/num.ts, sol-valuation.ts) ---------------------------------------------------------------------

const MINUS = '−';
const DASH = '—';

function trimZeros(value: string): string {
  return value.includes('.') ? value.replace(/0+$/, '').replace(/\.$/, '') : value;
}
function group(intPart: string): string {
  return intPart.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}
const SUBSCRIPT = '₀₁₂₃₄₅₆₇₈₉';
function subscript(value: number): string {
  return String(value).split('').map(digit => SUBSCRIPT[Number(digit)] ?? digit).join('');
}

export function escapeHtml(text: string): string {
  return text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

/** A token price, four significant figures, sub-thousandth prices in subscript-zero notation: `$0.0₅4305`. */
export function price(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return DASH;
  if (n >= 1) return `$${group(trimZeros(n.toPrecision(Math.max(4, Math.floor(Math.log10(n)) + 1))))}`;
  if (n >= 0.001) return `$${trimZeros(n.toPrecision(4))}`;
  const [mantissa = '', exponent = '0'] = n.toExponential(3).split('e');
  const digits = mantissa.replace('.', '').replace(/0+$/, '');
  const zeros = -Number(exponent) - 1;
  return digits === '' || zeros < 0 ? DASH : `$0.0${subscript(zeros)}${digits}`;
}

/** USD for panels: `$1.81M`, `$12.4K`, `$1,812`, `$12.40`. */
export function usd(n: number): string {
  if (!Number.isFinite(n)) return DASH;
  const sign = n < 0 ? MINUS : '';
  const abs = Math.abs(n);
  if (abs >= 1e9) return `${sign}$${trimZeros((abs / 1e9).toFixed(2))}B`;
  if (abs >= 1e6) return `${sign}$${trimZeros((abs / 1e6).toFixed(2))}M`;
  if (abs >= 1e4) return `${sign}$${trimZeros((abs / 1e3).toFixed(1))}K`;
  if (abs >= 1000) return `${sign}$${group(Math.round(abs).toString())}`;
  if (abs >= 0.01 || abs === 0) return `${sign}$${abs.toFixed(2)}`;
  return `${sign}$${trimZeros(abs.toPrecision(2))}`;
}

/** Token quantity at glance width: `32M`, `148.19K`, `421.9`. */
export function qty(n: number): string {
  if (!Number.isFinite(n)) return DASH;
  const sign = n < 0 ? MINUS : '';
  const abs = Math.abs(n);
  if (abs >= 1e9) return `${sign}${trimZeros((abs / 1e9).toFixed(2))}B`;
  if (abs >= 1e6) return `${sign}${trimZeros((abs / 1e6).toFixed(2))}M`;
  if (abs >= 1e4) return `${sign}${trimZeros((abs / 1e3).toFixed(2))}K`;
  if (abs >= 1) return `${sign}${trimZeros(abs.toFixed(2))}`;
  return abs === 0 ? '0' : `${sign}${trimZeros(abs.toPrecision(3))}`;
}

/** Signed percent, one decimal: `+35.4%`, `−8.1%`. */
export function pct(value: number | null): string {
  if (value === null || !Number.isFinite(value)) return DASH;
  const rounded = Math.abs(value) < 0.05 ? 0 : value;
  return `${rounded < 0 ? MINUS : '+'}${Math.abs(rounded).toFixed(1)}%`;
}

/** Direction-marked percent: `▲ 33.6%`, `▼ 8.1%`, `● 0.0%`. */
export function move(value: number | null): string {
  if (value === null || !Number.isFinite(value)) return DASH;
  if (Math.abs(value) < 0.05) return '● 0.0%';
  return `${value > 0 ? '▲' : '▼'} ${Math.abs(value).toFixed(1)}%`;
}

/** Compact age: `4s`, `3m`, `2h`, `5d`. */
export function age(ms: number): string {
  const seconds = Math.max(0, Math.round(ms / 1000));
  if (seconds < 90) return `${seconds}s`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 90) return `${minutes}m`;
  const hours = Math.round(minutes / 60);
  return hours < 48 ? `${hours}h` : `${Math.round(hours / 24)}d`;
}

function groupedFixed(abs: number, digits: number): string {
  const [whole = '0', fraction = ''] = abs.toFixed(digits).split('.');
  let end = fraction.length;
  const minimum = abs >= 1 ? 2 : abs >= 0.01 ? 3 : 4;
  while (end > minimum && fraction[end - 1] === '0') end -= 1;
  return end === 0 ? group(whole) : `${group(whole)}.${fraction.slice(0, end)}`;
}

/** Owned value in SOL for cards: three decimals from 1 SOL, four under, six under 0.01 (formatSolValue). */
export function solValue(usdValue: number, solUsd: number | null): string {
  if (solUsd === null || !(solUsd > 0) || !Number.isFinite(usdValue)) return `${DASH} SOL`;
  const sol = usdValue / solUsd;
  const abs = Math.abs(sol);
  if (abs === 0) return '0.00 SOL';
  const digits = abs >= 100 ? 2 : abs >= 1 ? 3 : abs >= 0.01 ? 4 : 6;
  if (abs < 0.5 / 10 ** digits) return `${sol < 0 ? MINUS : '<'}0.${'0'.repeat(digits - 1)}1 SOL`;
  return `${sol < 0 ? MINUS : ''}${groupedFixed(abs, digits)} SOL`;
}

/** Owned value in SOL for panels, at glance precision: `12.40 SOL`, `0.842 SOL` (nativeCompact). */
export function solCompact(usdValue: number, solUsd: number | null): string {
  if (solUsd === null || !(solUsd > 0) || !Number.isFinite(usdValue)) return `${DASH} SOL`;
  const sol = usdValue / solUsd;
  const abs = Math.abs(sol);
  let body: string;
  if (abs >= 1000) body = group(abs.toFixed(0));
  else if (abs >= 1) body = abs.toFixed(2);
  else if (abs === 0) body = '0.00';
  else body = abs.toPrecision(3).replace(/(\.\d\d\d*?)0+$/, '$1');
  return `${sol < 0 ? MINUS : ''}${body} SOL`;
}

// ---- layout (ui/table.ts, ui/theme.ts) ---------------------------------------------------------------------------

const TABLE_MAX_COLUMNS = 30;
const LABEL_WIDTH = 6;

interface TableRow { label: string; cells: readonly string[] }

const width = (text: string): number => [...text].length;
const padEnd = (text: string, size: number): string => text + ' '.repeat(Math.max(0, size - width(text)));
const padStart = (text: string, size: number): string => ' '.repeat(Math.max(0, size - width(text))) + text;

function truncateLabel(text: string, size = LABEL_WIDTH): string {
  const chars = [...text.trim()];
  return chars.length <= size ? chars.join('') : `${chars.slice(0, size - 1).join('')}…`;
}

function renderRows(rows: readonly TableRow[], columns: number): string[] {
  const widths: number[] = [];
  for (const row of rows) row.cells.slice(0, columns).forEach((cell, index) => { widths[index] = Math.max(widths[index] ?? 0, width(cell)); });
  return rows.map(row => [padEnd(truncateLabel(row.label), LABEL_WIDTH), ...row.cells.slice(0, columns).map((cell, index) => padStart(cell, widths[index] ?? 0))].join(' ').trimEnd());
}

/** Aligned figures in a `<pre>`; when a row is wider than 30 columns the last column goes from every row first. */
export function table(rows: readonly TableRow[]): string {
  if (!rows.length) return '';
  const most = Math.max(0, ...rows.map(row => row.cells.length));
  for (let columns = most; columns >= 1; columns -= 1) {
    const lines = renderRows(rows, columns);
    if (lines.every(line => width(line) <= TABLE_MAX_COLUMNS)) return `<pre>${escapeHtml(lines.join('\n'))}</pre>`;
  }
  return `<pre>${escapeHtml(renderRows(rows, 1).map(line => [...line].slice(0, TABLE_MAX_COLUMNS).join('')).join('\n'))}</pre>`;
}

/** Label/value rows in a `<pre>`, each cut at the 30-column edge (kvBlock). */
export function kvBlock(rows: ReadonlyArray<readonly [string, string] | null>): string {
  const lines = rows
    .filter((row): row is readonly [string, string] => row !== null && row[1].trim() !== '')
    .map(([label, value]) => {
      const chars = [...`${padEnd(truncateLabel(label), LABEL_WIDTH)} ${value}`];
      return chars.length <= TABLE_MAX_COLUMNS ? chars.join('') : `${chars.slice(0, TABLE_MAX_COLUMNS - 1).join('')}…`;
    });
  return lines.length ? `<pre>${escapeHtml(lines.join('\n'))}</pre>` : '';
}

/** `<b>Positions</b> · Paper · as of 8s`. */
function title(head: string, ...meta: Array<string | null>): string {
  return [`<b>${escapeHtml(head)}</b>`, ...meta.filter((part): part is string => !!part && part.trim() !== '').map(escapeHtml)].join(' · ');
}

function clip(text: string, max = 40): string {
  const chars = [...text];
  return chars.length <= max ? text : `${chars.slice(0, max - 1).join('')}…`;
}

// ---- callbacks ---------------------------------------------------------------------------------------------------

/** Buttons carry the ledger's epoch, so a panel from an older ledger can never act on this one. */
export type PanelButton =
  | { kind: 'play'; epoch: string; id: number; mode: Mode }
  | { kind: 'card'; epoch: string; id: number }
  | { kind: 'list'; epoch: string };

export function parsePanelButton(data: string): PanelButton | undefined {
  let match = /^pp:([a-z0-9]{1,12}):(\d{1,9}):(nm|cv)$/.exec(data);
  if (match) return { kind: 'play', epoch: match[1]!, id: Number(match[2]), mode: match[3] === 'cv' ? 'conviction' : 'normal' };
  match = /^pk:([a-z0-9]{1,12}):(\d{1,9})$/.exec(data);
  if (match) return { kind: 'card', epoch: match[1]!, id: Number(match[2]) };
  match = /^pl:([a-z0-9]{1,12})$/.exec(data);
  return match ? { kind: 'list', epoch: match[1]! } : undefined;
}

// ---- the bag's figures -------------------------------------------------------------------------------------------

export interface BagFigures {
  /** What selling the bag still held returns now (pool impact, slippage and fee): Hopper's exit value. */
  exitUsd: number;
  /** All-in cost of the tokens still held, at the average cost (Hopper's cost of the live balance). */
  heldCostUsd: number;
  heldFeesUsd: number;
  /** Unrealised, on the tokens still held, as Hopper reports it. */
  pnlUsd: number;
  pnlPct: number | null;
}

export function bagFigures(state: EngineState, exitUsd: number, feeBps: number): BagFigures {
  const share = state.base > 0 ? state.live / state.base : 0;
  const heldCostUsd = state.costUsd * share;
  const pnlUsd = exitUsd - heldCostUsd;
  return { exitUsd, heldCostUsd, heldFeesUsd: heldCostUsd * feeBps / 10_000, pnlUsd, pnlPct: heldCostUsd > 0 ? (pnlUsd / heldCostUsd) * 100 : null };
}

// ---- /positions --------------------------------------------------------------------------------------------------

export interface PanelBag {
  id: number;
  symbol: string;
  figures: BagFigures;
}

export interface PositionsPanel {
  epoch: string;
  cashUsd: number;
  bags: readonly PanelBag[];
  solUsd: number | null;
  /** Age of the last price the panel is drawn from. */
  ageMs?: number;
}

/** Second figure in USD; with no SOL price the USD figure stands alone (the paper ledger keeps USD). */
function summaryRow(label: string, usdValue: number, solUsd: number | null): TableRow {
  return { label, cells: solUsd === null ? [usd(usdValue)] : [solCompact(usdValue, solUsd), usd(usdValue)] };
}

function bagValue(usdValue: number, solUsd: number | null): string {
  return solUsd === null ? usd(usdValue) : solCompact(usdValue, solUsd);
}

export function positionsPanel(input: PositionsPanel): { text: string; keyboard: InlineKeyboard } {
  const { solUsd } = input;
  const bagsUsd = input.bags.reduce((sum, bag) => sum + (Number.isFinite(bag.figures.exitUsd) ? bag.figures.exitUsd : 0), 0);
  const lines = [
    title('Positions', 'Paper', input.ageMs === undefined ? null : `as of ${age(input.ageMs)}`),
    table([summaryRow('Total', input.cashUsd + bagsUsd, solUsd), summaryRow('Cash', input.cashUsd, solUsd), summaryRow('Bags', bagsUsd, solUsd)]),
  ];
  const counted = input.bags.filter(bag => bag.figures.heldCostUsd > 0 && Number.isFinite(bag.figures.pnlUsd));
  if (counted.length) {
    const pnlUsd = counted.reduce((sum, bag) => sum + bag.figures.pnlUsd, 0);
    const cost = counted.reduce((sum, bag) => sum + bag.figures.heldCostUsd, 0);
    const amount = bagValue(Math.abs(pnlUsd), solUsd);
    lines.push(`<b>PnL</b> ${pnlUsd < 0 ? '▼' : '▲'} ${escapeHtml(amount)} (${pct((pnlUsd / cost) * 100)}) unrealised`);
  }
  if (input.bags.length) {
    lines.push(table(input.bags.map(bag => ({ label: clean(bag.symbol, 16), cells: [bagValue(bag.figures.exitUsd, solUsd), move(bag.figures.pnlPct)] }))));
    lines.push('Values are paper exit values on the scanner’s tape (pool impact, slippage and fee), not market marks.');
  } else {
    lines.push('No open paper positions. Every scanner call is bought here.');
  }
  const buttons: InlineButton[] = input.bags.map(bag => ({
    text: clip(`${clean(bag.symbol, 16)} ${bagValue(bag.figures.exitUsd, solUsd)} ${move(bag.figures.pnlPct)}`),
    callback_data: `pk:${input.epoch}:${bag.id}`,
  }));
  const keyboard: InlineKeyboard = [];
  for (let index = 0; index < buttons.length; index += 2) keyboard.push(buttons.slice(index, index + 2));
  keyboard.push([{ text: '⟳ Refresh', callback_data: `pl:${input.epoch}` }]);
  return { text: lines.join('\n'), keyboard };
}

// ---- the position card ---------------------------------------------------------------------------------------------

export interface OwnerRulesText { timeStopMultiple: number; timeStopMinutes: number; stopLossPct: number; profitLock?: boolean; runnerTrail?: boolean }

export interface CardPanel {
  epoch: string;
  id: number;
  symbol: string;
  name: string;
  mint: string;
  state: EngineState;
  /** The token's supply (current market cap = last price × supply). */
  supply: number | null;
  entryMcap: number | null;
  lastPrice: number;
  figures: BagFigures;
  solUsd: number | null;
  liquidityUsd: number | null;
  owner: OwnerRulesText;
  /** A switch the owner pressed that the ledger has not reached yet. */
  pendingMode: Mode | null;
  closeReason: string | null;
  lane?: string | null;
}

function ladderSpan(state: Pick<EngineState, 'mode' | 'earlyRung'>): string {
  const rungs = effectiveProfile(state).rungs;
  return `${rungs[0]!.multiple}×–${rungs[rungs.length - 1]!.multiple}×`;
}

function exitRows(card: CardPanel): Array<readonly [string, string]> {
  const { state } = card;
  const rows: Array<readonly [string, string]> = [];
  const held = state.live > 0 ? state.live : 1;
  for (const rung of [...state.resting].filter(row => row.leaveAt === null).sort((a, b) => a.trigger - b.trigger)) {
    const tokens = rung.resize?.tokens ?? rung.tokens;
    rows.push(['TP', `${price(rung.trigger)} ${Math.round((tokens / held) * 100)}%`]);
  }
  const lockStop = state.lock.fired ? null : state.lock.pending?.stop ?? state.lock.stop;
  if (lockStop !== null && lockStop !== undefined) rows.push(['SL', `${price(lockStop)} lock`]);
  const costBack = profileOf(state.mode).holdAfterCost && state.realisedNet >= state.costUsd;
  if (card.owner.stopLossPct > 0 && !costBack) rows.push(['SL', `${price(state.callPrice * (1 - card.owner.stopLossPct / 100))} all`]);
  return rows;
}

/** The owner's rules for this play, in one line under the figures. */
function rulesLine(card: CardPanel): string {
  const trailing = card.owner.profitLock || card.owner.runnerTrail ? 'trailing stops as configured' : 'no trailing stops';
  const window = duration(card.owner.timeStopMinutes * 60_000);
  if (card.state.mode === 'conviction') {
    return `Conviction: SL −${card.owner.stopLossPct}% from the call until the cost is back, then the tail rides · no ${window} rule · ${trailing}`;
  }
  return `Normal: sold whole at ${window} unless ${card.owner.timeStopMultiple}× the call by then · SL −${card.owner.stopLossPct}% from the call · ${trailing}`;
}

export function positionCard(card: CardPanel): { text: string; keyboard: InlineKeyboard } {
  const { state, solUsd } = card;
  const symbol = clean(card.symbol, 16);
  const name = clean(card.name, 48);
  const head = name === symbol ? `<b>${escapeHtml(symbol)}</b>` : `<b>${escapeHtml(symbol)}</b> · ${escapeHtml(name)}`;
  const mcapNow = card.supply !== null && card.supply > 0 ? usd(card.lastPrice * card.supply) : DASH;
  const market = kvBlock([
    ['Price', `${price(card.lastPrice)} ${move((card.lastPrice / state.callPrice - 1) * 100)}`],
    ['MCap', `${mcapNow} · Liq ${card.liquidityUsd !== null && card.liquidityUsd > 0 ? usd(card.liquidityUsd) : DASH}`],
    ['Call', `${price(state.callPrice)} · ${card.entryMcap !== null ? usd(card.entryMcap) : DASH}`],
  ]);
  const sold = state.base > 0 ? 1 - state.live / state.base : 0;
  const laneBadge =
    card.lane === 'alpha convergence'
      ? ' · 🧠 Alpha'
      : card.lane === 'stealth accumulation'
        ? ' · 🧲 Stealth'
        : card.lane === 'pump verified'
          ? ' · ✅ Verified'
          : card.lane === 'coiled breakout'
            ? ' · 🏺 Coiled'
            : card.lane === 'strong organic' || card.lane === 'high conviction'
              ? ' · 🏺 Revival'
              : '';
  const lines = [`${head} · Solana · PAPER #${card.id}${laneBadge}`, market];
  if (!state.closed && state.live > 0) {
    const pnl = card.figures;
    lines.push(kvBlock([
      ['Held', `${qty(state.live)} @ ${price(pnl.exitUsd / state.live)}`],
      ['Entry', `${price(state.avgCost)} (${pct((state.avgCost / state.callPrice - 1) * 100)})`],
      ['Exit', solValue(pnl.exitUsd, solUsd)],
      ['Cost', solValue(pnl.heldCostUsd, solUsd)],
      ['Fees', solValue(pnl.heldFeesUsd, solUsd)],
      ['PnL', `${pnl.pnlUsd < 0 ? '▼' : '▲'} ${solValue(Math.abs(pnl.pnlUsd), solUsd)}${pnl.pnlPct === null ? '' : ` (${pct(pnl.pnlPct)})`}`],
      sold > 0.0005 ? ['Sold', `${(sold * 100).toFixed(0)}% · ${solValue(state.realisedNet, solUsd)}`] : null,
      ...exitRows(card),
      // A pressed switch the ledger has not reached reads "Normal → Conviction" (the span would not fit beside it).
      ['Play', card.pendingMode !== null && card.pendingMode !== state.mode
        ? `${state.mode === 'conviction' ? 'Conviction' : 'Normal'} → ${card.pendingMode === 'conviction' ? 'Conviction' : 'Normal'}`
        : `${state.mode === 'conviction' ? 'Conviction' : 'Normal'} · ${ladderSpan(state)}`],
    ]));
    lines.push('Radar auto-sell · DUMP/CRASH sell this bag');
    lines.push(escapeHtml(rulesLine(card)));
  } else {
    const pnlUsd = state.realisedNet - state.costUsd;
    lines.push(kvBlock([
      ['Closed', card.closeReason ?? 'sold'],
      ['Back', solValue(state.realisedNet, solUsd)],
      ['Cost', solValue(state.costUsd, solUsd)],
      ['PnL', `${pnlUsd < 0 ? '▼' : '▲'} ${solValue(Math.abs(pnlUsd), solUsd)} (${pct(state.costUsd > 0 ? (pnlUsd / state.costUsd) * 100 : null)})`],
    ]));
  }
  lines.push(`<code>${escapeHtml(card.mint)}</code> · <a href="https://gmgn.ai/sol/token/${encodeURIComponent(card.mint)}">GMGN</a>`);
  const keyboard: InlineKeyboard = [];
  if (!state.closed) {
    // Hopper's play chip names the play the bag is on and switches it to the other, so a second tap changes nothing.
    const shown = card.pendingMode ?? state.mode;
    keyboard.push([
      { text: `Play: ${shown === 'conviction' ? 'Conviction' : 'Normal'}`, callback_data: `pp:${card.epoch}:${card.id}:${shown === 'conviction' ? 'nm' : 'cv'}` },
      { text: '⟳ Refresh', callback_data: `pk:${card.epoch}:${card.id}` },
    ]);
  }
  keyboard.push([{ text: '‹ Positions', callback_data: `pl:${card.epoch}` }]);
  return { text: lines.join('\n'), keyboard };
}

/**
 * The line sent under a new card: what was bought, for how much, and how far over the call it filled. The size is
 * the fixed ticket (`ticketUsd`), or a share of the supply when calls are sized that way (ticketUsd null).
 */
export function boughtText(input: { symbol: string; tokens: number; ticketUsd: number | null; supplyPct: number; costUsd: number; avgCost: number; callPrice: number; solUsd: number | null; poolImpact: boolean; slippageBps: number; feeBps: number }): string {
  const spend = input.solUsd === null ? usd(input.costUsd) : `${solValue(input.costUsd, input.solUsd)} (${usd(input.costUsd)})`;
  const size = input.ticketUsd === null ? `${input.supplyPct}% of supply` : ticket(input.ticketUsd);
  return `BOUGHT ${clean(input.symbol, 16)} · ${qty(input.tokens)} tokens (${size}) for ${spend} · all-in ${pct((input.avgCost / input.callPrice - 1) * 100)} over the call `
    + `(${input.poolImpact ? 'pool impact, ' : ''}${input.slippageBps / 100}% slippage, ${input.feeBps / 100}% fee)`;
}
