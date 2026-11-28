import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { markValue, openPosition, spendForTokens } from '../src/engine.js';
import { KintsugiReader } from '../src/feed.js';
import { LANES, laneOf, parseLane } from '../src/lane.js';
import { bagFigures, boughtText, positionsPanel } from '../src/screens.js';
import { openSize, sizeCall, sizedBy, THIN_POOL_SHARE, type SizingRule } from '../src/sizing.js';
import { bootstrapMeanCi, mean, seeded } from '../src/stats.js';
import { MAX_CATCH_UP, PaperStore, startRefusal, type LaneFigures, type PositionRow } from '../src/store.js';
import { laneText, skipText, statusReport, ticket, type StatusFigures } from '../src/text.js';

const T0 = Date.parse('2026-10-29T12:00:00Z');
const FILLS = { feeBps: 100, slippageBps: 100 };
/** The live bot with the owner's ticket (2026-10-29): $50 a call, never skipped for cash. */
const TICKET: SizingRule = { callUsd: 50, supplyPct: 2, cashGate: false };
/** The old size, PAPER_CALL_USD=0: 2% of the supply, skipped when the cash does not cover it. */
const SUPPLY: SizingRule = { callUsd: 0, supplyPct: 2, cashGate: true };
const NO_POOL = { reserveBase: null, reserveQuoteUsd: null };
/** What $50 puts into the pool after slippage and the fee, in tokens at a $0.00001 call. */
const TICKET_TOKENS = 50 * 0.99 / 1.01 / 1e-5;

test('the ticket buys every priced call for $50 all-in, whatever the cash and without a supply', () => {
  const size = sizeCall({ callPrice: 1e-5, supply: null }, NO_POOL, -1_250, TICKET, FILLS);
  assert.deepEqual({ skip: size.skip, by: size.by, spendUsd: size.spendUsd }, { skip: null, by: 'ticket', spendUsd: 50 });
  assert.ok(Math.abs(size.tokens / TICKET_TOKENS - 1) < 1e-12);
  assert.deepEqual(openSize(size), { spendUsd: 50 });
  // No pool known: no impact, so the position holds exactly the ticket's tokens at the call price.
  const flat = openPosition({ at: T0, callPrice: 1e-5, ...openSize(size), venue: NO_POOL }, FILLS);
  assert.equal(flat.costUsd, 50);
  assert.ok(Math.abs(flat.base / TICKET_TOKENS - 1) < 1e-12);
  // In a pool the cost stays the ticket and the impact shrinks the tokens instead.
  const venue = { reserveBase: 400_000_000, reserveQuoteUsd: 2_000 };
  const pooled = openPosition({ at: T0, callPrice: 1e-5, ...openSize(sizeCall({ callPrice: 1e-5, supply: 1e9 }, venue, 0, TICKET, FILLS)), venue }, FILLS);
  assert.equal(pooled.costUsd, 50);
  assert.ok(Math.abs(pooled.base - 400_000_000 * TICKET_TOKENS / (400_000_000 + TICKET_TOKENS)) < 1e-3);
  assert.ok(pooled.avgCost > 1e-5 * 1.01 / 0.99);
  // A call with no price is still skipped, by either size.
  for (const rule of [TICKET, SUPPLY]) {
    assert.equal(sizeCall({ callPrice: null, supply: 1e9 }, NO_POOL, 1_000, rule, FILLS).skip, 'no call price');
    assert.equal(sizeCall({ callPrice: 0, supply: 1e9 }, NO_POOL, 1_000, rule, FILLS).skip, 'no call price');
  }
});

test('a pool is too thin when the ticket\'s tokens at the call price reach 90% of its base reserve; its real quote does not count', () => {
  const edge = TICKET_TOKENS / THIN_POOL_SHARE;
  const thin = sizeCall({ callPrice: 1e-5, supply: 1e9 }, { reserveBase: edge * 0.999 }, 1_000, TICKET, FILLS);
  assert.equal(thin.skip, 'pool');
  assert.equal(sizeCall({ callPrice: 1e-5, supply: 1e9 }, { reserveBase: edge * 1.001 }, 1_000, TICKET, FILLS).skip, null);
  // A pump curve's real SOL is far under the virtual reserves that price the fill: a $1 real quote does not skip.
  assert.equal(sizeCall({ callPrice: 1e-5, supply: 1e9 }, { reserveBase: 800_000_000, reserveQuoteUsd: 1 } as { reserveBase: number }, 1_000, TICKET, FILLS).skip, null);
  assert.equal(skipText('THIN', thin, { reserveBase: edge * 0.999, cash: 1_000, supplyPct: 2 }),
    'PAPER skipped THIN: the pool holds only 5.44M tokens, too few for the $50 ticket (4.90M at the call price).');
});

test('the old size (PAPER_CALL_USD=0) is unchanged: 2% of the supply bought whole, or skipped for supply, pool or cash', () => {
  const want = 1e9 * 0.02;
  const spend = spendForTokens(want, 1e-5, FILLS, null);
  const short = sizeCall({ callPrice: 1e-5, supply: 1e9 }, NO_POOL, spend - 0.01, SUPPLY, FILLS);
  assert.deepEqual(short, { skip: 'cash', by: 'supply', tokens: want, spendUsd: spend });
  assert.equal(skipText('OLD', short, { reserveBase: null, cash: spend - 0.01, supplyPct: 2 }), 'PAPER skipped OLD: 2% of supply (20.00M tokens) costs $204, cash is $204.');
  const taken = sizeCall({ callPrice: 1e-5, supply: 1e9 }, NO_POOL, spend, SUPPLY, FILLS);
  assert.equal(taken.skip, null);
  assert.deepEqual(openSize(taken), { tokens: want });
  assert.equal(openPosition({ at: T0, callPrice: 1e-5, ...openSize(taken) }, FILLS).costUsd, spend);
  const unknown = sizeCall({ callPrice: 1e-5, supply: null }, NO_POOL, 1_000, SUPPLY, FILLS);
  assert.equal(unknown.skip, 'no supply');
  assert.equal(skipText('NOS', unknown, { reserveBase: null, cash: 1_000, supplyPct: 2 }), 'PAPER skipped NOS: the token\'s supply is unknown, so 2% of it cannot be sized.');
  const pool = sizeCall({ callPrice: 1e-5, supply: 1e9 }, { reserveBase: 22_000_000 }, 1_000, SUPPLY, FILLS);
  assert.equal(pool.skip, 'pool');
  assert.equal(skipText('POOL', pool, { reserveBase: 22_000_000, cash: 1_000, supplyPct: 2 }), 'PAPER skipped POOL: the pool holds only 22.00M tokens, too few to buy 20.00M.');
  // Without the cash gate (the replay's --unit) the cash no longer decides.
  assert.equal(sizeCall({ callPrice: 1e-5, supply: 1e9 }, NO_POOL, -50, { ...SUPPLY, cashGate: false }, FILLS).skip, null);
});

test('a ticket held to the cash (the replay without --unit) is skipped only when the cash is short of it', () => {
  const gated = { ...TICKET, cashGate: true };
  const short = sizeCall({ callPrice: 1e-5, supply: null }, NO_POOL, 49.99, gated, FILLS);
  assert.equal(short.skip, 'cash');
  assert.equal(skipText('T', short, { reserveBase: null, cash: 49.99, supplyPct: 2 }), 'PAPER skipped T: the $50 ticket is more than the cash, $49.99.');
  assert.equal(sizeCall({ callPrice: 1e-5, supply: null }, NO_POOL, 50, gated, FILLS).skip, null);
});

test('the bought line names the ticket instead of the supply share', () => {
  const state = openPosition({ at: T0, callPrice: 1e-5, spendUsd: 50 }, FILLS);
  const line = boughtText({ symbol: 'AAS', tokens: state.base, ticketUsd: 50, supplyPct: 2, costUsd: state.costUsd, avgCost: state.avgCost, callPrice: 1e-5, solUsd: 200, poolImpact: true, slippageBps: 100, feeBps: 100 });
  assert.equal(line, 'BOUGHT AAS · 4.9M tokens ($50 ticket) for 0.250 SOL ($50.00) · all-in +2.0% over the call (pool impact, 1% slippage, 1% fee)');
  assert.match(boughtText({ symbol: 'AAS', tokens: 2e7, ticketUsd: null, supplyPct: 2, costUsd: 204, avgCost: 1.02e-5, callPrice: 1e-5, solUsd: null, poolImpact: false, slippageBps: 100, feeBps: 100 }), /^BOUGHT AAS · 20M tokens \(2% of supply\) for \$204\.00 · /);
  assert.equal(ticket(50), '$50 ticket');
  assert.equal(ticket(12.5), '$12.50 ticket');
  assert.equal(ticket(1000), '$1,000 ticket');
});

/** Nothing taken on any v6.0 lane yet (a ledger before its first call, or the lane figures of an empty ledger). */
const EMPTY_LANES: LaneFigures[] = [
  { lane: 'coiled breakout', calls: 0, closed: 0, meanReturn: null, hit2x: 0 },
  { lane: 'pump verified', calls: 0, closed: 0, meanReturn: null, hit2x: 0 },
  { lane: 'strong organic', calls: 0, closed: 0, meanReturn: null, hit2x: 0 },
  { lane: 'high conviction', calls: 0, closed: 0, meanReturn: null, hit2x: 0 },
];

const FIGURES: StatusFigures = {
  ticketUsd: 50, startUsd: 1_000, cashUsd: -150, equityUsd: 870.4, openCostUsd: 100, closed: 22, wins: 5, realizedUsd: -47.3, feesUsd: 41.2, meanReturn: -0.043,
  // The lanes add up to the totals: 24 calls, 22 closed, 2 open.
  lanes: [{ lane: 'strong organic', calls: 21, closed: 20, meanReturn: -0.061, hit2x: 5 }, { lane: 'high conviction', calls: 3, closed: 2, meanReturn: 0.14, hit2x: 2 }],
  timeStopMs: 180 * 60_000,
  open: [
    { id: 23, symbol: 'AAS', mode: 'normal', pendingMode: null, priceMultiple: 1.234, valueUsd: 61.5, costUsd: 50 },
    { id: 24, symbol: 'INK', mode: 'normal', pendingMode: 'conviction', priceMultiple: 0.8, valueUsd: 38.9, costUsd: 50 },
  ],
};

test('/paper with the ticket: notional cash below zero, the capital at risk, the mean return per closed call, and the lanes', () => {
  assert.equal(statusReport(FIGURES), [
    'Paper bot · $50 ticket per call, notional bankroll · equity $870 on $1,000 · cash -$150',
    'Closed 22 · wins 5 · mean per call -4.3% · realised -$47.30 · fees $41.20',
    'By lane (2× = printed 2× the call within 3 h):',
    'strong organic · 21 calls · 20 closed · mean per call -6.1% · 2× 5',
    'high conviction · 3 calls · 2 closed · mean per call +14.0% · 2× 2',
    'Open 2 · cost $100 at risk:',
    '#23 AAS · normal · 1.23× call · $61.50 of $50.00',
    '#24 INK · normal → conviction · 0.80× call · $38.90 of $50.00',
  ].join('\n'));
  // Before the first close there is no mean; with nothing open, no cost line; both lanes still show, empty.
  assert.equal(statusReport({ ...FIGURES, closed: 0, wins: 0, realizedUsd: 0, feesUsd: 0, meanReturn: null, lanes: EMPTY_LANES, open: [], openCostUsd: 0 }).split('\n').slice(1).join('\n'),
    'Closed 0 · wins 0 · realised +$0.00 · fees $0.00\nBy lane (2× = printed 2× the call within 3 h):\ncoiled breakout · 0 calls\npump verified · 0 calls\nstrong organic · 0 calls\nhigh conviction · 0 calls\nOpen 0');
  // Cash-gated fixed ticket ($500 ticket on $20,000 real capital) shows equity + return % on startUsd:
  assert.equal(
    statusReport({ ...FIGURES, ticketUsd: 500, cashGate: true, startUsd: 20_000, cashUsd: 19_000, equityUsd: 21_500 }).split('\n')[0],
    'Paper bot · $500 ticket per call · equity $21,500 (+7.5% on $20,000) · cash $19,000',
  );
  // A lane with calls but no close yet has no mean; one call is singular; the window reads as the owner set it.
  assert.equal(laneText({ lane: 'high conviction', calls: 1, closed: 0, meanReturn: null, hit2x: 1 }), 'high conviction · 1 call · 0 closed · 2× 1');
  assert.match(statusReport({ ...FIGURES, timeStopMs: 90 * 60_000 }), /\nBy lane \(2× = printed 2× the call within 90 min\):\n/);
  // By supply share the percent on the start stays, and a start of zero gives none rather than Infinity.
  const supply = { ...FIGURES, ticketUsd: null, cashUsd: 30 };
  assert.equal(statusReport(supply).split('\n')[0], 'Paper bot · equity $870 (-13.0% on $1,000) · cash $30.00');
  assert.equal(statusReport({ ...supply, startUsd: 0 }).split('\n')[0], 'Paper bot · equity $870 · cash $30.00');
  assert.doesNotMatch(statusReport({ ...FIGURES, cashUsd: -5_000, equityUsd: -3_000 }), /NaN|Infinity/);
});

test('the positions panel stays sane with the notional cash below zero', () => {
  const bag = openPosition({ at: T0, callPrice: 1, spendUsd: 50 }, FILLS);
  const figures = bagFigures(bag, markValue(bag, 1.2, FILLS), FILLS.feeBps);
  const { text } = positionsPanel({ epoch: 'e1a2', cashUsd: -150, bags: [{ id: 3, symbol: 'AAS', figures }], solUsd: 100 });
  const lines = text.split('\n');
  assert.match(lines[1]!, /^<pre>Total +−0\.\d\d\d? SOL +−\$\d+\.\d\d$/);
  assert.equal(lines[2], 'Cash    −1.50 SOL −$150.00');
  assert.doesNotMatch(text, /NaN|Infinity/);
});

/** A position row with only what the totals read set; `state` as main.ts stores it (the lane and the engine's 2x mark among it). */
function row(alertId: number, status: 'open' | 'closed', costUsd: number, proceedsUsd: number, state: Record<string, unknown> = {}): Omit<PositionRow, 'id'> {
  return {
    alertId, mint: `M${alertId}`, symbol: 'S', name: 'S', openedAt: T0, entryPrice: 1, costUsd, tokens: 1, mode: 'normal', status, closedAt: status === 'closed' ? T0 : null,
    closeReason: null, proceedsUsd, cardMessageId: null, alertMessageId: null, cursorAt: T0, cursorSig: '', lastPrice: 1, lastPriceAt: T0, state,
  };
}

test('the ledger\'s totals: the equal-weight mean per closed call and the cost still open', () => {
  const store = new PaperStore(':memory:');
  assert.equal(store.totals().meanReturn, null, 'nothing closed yet');
  assert.equal(store.totals().openCostUsd, 0);
  store.insertPosition(row(1, 'closed', 50, 80));
  store.insertPosition(row(2, 'closed', 50, 10));
  store.insertPosition(row(3, 'closed', 200, 190));
  store.insertPosition(row(4, 'open', 50, 20));
  const totals = store.totals();
  // (+60% - 80% - 5%) / 3, each call weighing the same whatever it cost.
  assert.ok(Math.abs(totals.meanReturn! - (0.6 - 0.8 - 0.05) / 3) < 1e-12, String(totals.meanReturn));
  assert.equal(totals.openCostUsd, 50);
  assert.equal(totals.wins, 1);
  assert.equal(totals.closed, 3);
  assert.ok(Math.abs(totals.realizedUsd - (30 - 40 - 10)) < 1e-9);
  // The cash may be stored below zero and reads back as it was written.
  store.setCash(-125.5);
  assert.equal(store.cash(), -125.5);
  store.close();
});

test('a ledger keeps its version and its size, and a first start never floods the chat with old calls', () => {
  const bot = { version: '3', sizing: sizedBy(TICKET), startAfterAlertId: 0, catchUpCalls: 0 };
  const ledger = { path: '/d/paper-v3.sqlite', firstStart: false, version: '3', sizing: 'ticket' };
  assert.equal(bot.sizing, 'ticket');
  assert.equal(sizedBy(SUPPLY), 'supply');
  assert.equal(startRefusal(ledger, bot), null);
  // A ledger of this version from before its size was stored is continued (main.ts then stores this bot's).
  assert.equal(startRefusal({ ...ledger, sizing: undefined }, bot), null);
  // The 2% ledger left in data/paper.sqlite (version 2), opened when PAPER_DB is forgotten.
  assert.equal(startRefusal({ ...ledger, path: '/d/paper.sqlite', version: '2', sizing: undefined }, bot),
    '/d/paper.sqlite was written by another paper-bot version (ledgerVersion 2, need 3); point PAPER_DB at a new file, or move it aside, to start a new ledger (with PAPER_START_AFTER_ALERT=0, from the newest call)');
  // PAPER_CALL_USD=0 on a ticket ledger would skip every call against its notional cash; the reverse would mix sizes.
  assert.equal(startRefusal(ledger, { ...bot, sizing: 'supply' }),
    '/d/paper-v3.sqlite is sized by a fixed ticket (PAPER_CALL_USD > 0) and this bot by supply share (PAPER_CALL_USD=0); set PAPER_CALL_USD back, or point PAPER_DB at a new file to start a new ledger (with PAPER_START_AFTER_ALERT=0, from the newest call)');
  assert.match(startRefusal({ ...ledger, sizing: 'supply' }, bot)!, /is sized by supply share \(PAPER_CALL_USD=0\) and this bot by a fixed ticket \(PAPER_CALL_USD > 0\);/);
  // A first start (nothing stored yet): from the newest call, or a catch-up of up to MAX_CATCH_UP calls.
  const fresh = { path: '/d/paper-v3.sqlite', firstStart: true, version: undefined, sizing: undefined };
  assert.equal(startRefusal(fresh, bot), null);
  assert.equal(startRefusal(fresh, { ...bot, startAfterAlertId: 150, catchUpCalls: MAX_CATCH_UP }), null);
  // The drop-in's PAPER_START_AFTER_ALERT=34 of 2026-10-16 on the new ledger, 135 calls back by 2026-10-29: main.ts
  // counts one past the cap.
  assert.equal(startRefusal(fresh, { ...bot, startAfterAlertId: 34, catchUpCalls: MAX_CATCH_UP + 1 }),
    'PAPER_START_AFTER_ALERT=34 would replay more than 20 old calls into the new ledger /d/paper-v3.sqlite, about 4 DMs each; set it to 0 to start from the newest call');
});

test('a call\'s lane comes from Kintsugi v6.0 accumulation labels and legacy conviction labels', () => {
  assert.equal(laneOf(null), 'strong organic');
  assert.equal(laneOf(undefined), 'strong organic');
  assert.equal(laneOf(''), 'strong organic');
  assert.equal(laneOf('ALPHA CONVERGENCE', 76.2), 'alpha convergence');
  assert.equal(laneOf('', 76.2, 'alpha_convergence'), 'alpha convergence');
  assert.equal(laneOf('', 76.2, 'stealth_accum'), 'stealth accumulation');
  assert.equal(laneOf('', 76.2, 'coiled_breakout'), 'coiled breakout');
  assert.equal(laneOf('', 76.2, 'pump_verified'), 'pump verified');
  assert.equal(laneOf('STEALTH ACCUMULATION', 74.2), 'stealth accumulation');
  assert.equal(laneOf('PUMP VERIFIED', 79.8), 'pump verified');
  assert.equal(laneOf('COILED BREAKOUT', 72.1), 'coiled breakout');
  assert.equal(laneOf('STRONG ORGANIC REVIVAL', 69.0), 'strong organic');
  assert.equal(laneOf('HIGH CONVICTION REVIVAL', 73.4), 'high conviction');
  assert.equal(laneOf('', 79.6), 'high conviction');
  assert.deepEqual([...LANES], ['coiled breakout', 'pump verified', 'strong organic', 'high conviction']);
  assert.equal(parseLane('alpha'), 'alpha convergence');
  assert.equal(parseLane('alpha-convergence'), 'alpha convergence');
  assert.equal(parseLane('alpha_convergence'), 'alpha convergence');
  assert.equal(parseLane('alpha convergence'), 'alpha convergence');
  assert.equal(parseLane('stealth'), 'stealth accumulation');
  assert.equal(parseLane('pump-verified'), 'pump verified');
  assert.equal(parseLane('verified'), 'pump verified');
  assert.equal(parseLane('coiled-breakout'), 'coiled breakout');
  assert.equal(parseLane('strong organic'), 'strong organic');
  assert.equal(parseLane('high-conviction'), 'high conviction');
  assert.throws(() => parseLane('pool'), /--lane takes 'alpha convergence'/);
});

test('callsAfter reads dispatched=1 calls from alert_call_log and maps their Kintsugi lanes', () => {
  const path = join(mkdtempSync(join(tmpdir(), 'paper-lane-')), 'kintsugi.sqlite');
  const db = new DatabaseSync(path);
  db.exec(`
    CREATE TABLE alert_call_log (
      id INTEGER PRIMARY KEY AUTOINCREMENT, mint TEXT NOT NULL, symbol TEXT NOT NULL, name TEXT NOT NULL DEFAULT '',
      alerted_at REAL NOT NULL, total_score REAL NOT NULL, conviction_label TEXT NOT NULL DEFAULT '',
      mcap_usd REAL NOT NULL, usd_price REAL, liquidity_usd REAL, catalyst_echo INTEGER NOT NULL DEFAULT 0, dispatched INTEGER NOT NULL DEFAULT 1
    );
    INSERT INTO alert_call_log (mint, symbol, name, alerted_at, total_score, conviction_label, mcap_usd, usd_price, liquidity_usd, catalyst_echo, dispatched) VALUES
      ('MintA', 'DOG', 'Dog', 1000, 69.0, 'STRONG ORGANIC REVIVAL', 10000, 1e-5, 5000, 0, 1),
      ('MintB', 'TLM', 'TLM', 2000, 79.6, 'HIGH CONVICTION REVIVAL', 20000, 2e-5, 8000, 0, 1),
      ('MintC', 'SUP', 'Suppressed', 3000, 72.0, 'HIGH CONVICTION REVIVAL', 30000, 3e-5, 9000, 0, 0),
      ('MintD', 'NOP', 'NoPrice', 4000, 67.1, 'STRONG ORGANIC REVIVAL', 12000, NULL, 4000, 0, 1);
  `);
  db.close();
  const tape = new KintsugiReader(path);
  const calls = tape.callsAfter(0);
  assert.deepEqual(calls.map(call => [call.alertId, laneOf(call.convictionLabel, call.totalScore)]), [[1, 'strong organic'], [2, 'high conviction'], [4, 'strong organic']]);
  assert.deepEqual(calls.map(call => call.entryPrice), [1e-5, 2e-5, null]);
  assert.equal(calls[1]!.supply, 1e9);
  assert.deepEqual(tape.callsAfter(1).map(call => call.alertId), [2, 4], 'after a cursor');
  tape.close();
});

test('the ledger by lane: a position without a lane defaults to coiled breakout, the known active lanes always show, a later lane follows', () => {
  const store = new PaperStore(':memory:');
  assert.deepEqual(store.byLane(), EMPTY_LANES, 'an empty ledger shows active lanes at zero');
  store.insertPosition(row(1, 'closed', 500, 800));
  store.insertPosition(row(2, 'closed', 500, 100, { lane: 'coiled breakout', hit2xAt: null }));
  store.insertPosition(row(3, 'closed', 500, 475, { lane: 'strong organic', hit2xAt: T0 + 60_000 }));
  store.insertPosition(row(4, 'open', 500, 200, { lane: 'strong organic', hit2xAt: null }));
  store.insertPosition(row(5, 'open', 500, 0, { lane: 'pool', hit2xAt: T0 }));
  const lanes = store.byLane();
  assert.deepEqual(lanes.map(lane => lane.lane), ['coiled breakout', 'pump verified', 'strong organic', 'high conviction', 'pool']);
  const [coiled, _verified, strong, _high, pool] = lanes as [LaneFigures, LaneFigures, LaneFigures, LaneFigures, LaneFigures];
  assert.deepEqual({ ...coiled, meanReturn: +coiled.meanReturn!.toFixed(12) }, { lane: 'coiled breakout', calls: 2, closed: 2, meanReturn: +((0.6 - 0.8) / 2).toFixed(12), hit2x: 0 });
  assert.deepEqual({ ...strong, meanReturn: +strong.meanReturn!.toFixed(12) }, { lane: 'strong organic', calls: 2, closed: 1, meanReturn: -0.05, hit2x: 1 });
  assert.deepEqual(pool, { lane: 'pool', calls: 1, closed: 0, meanReturn: null, hit2x: 1 });
  const totals = store.totals();
  assert.equal(totals.positions, lanes.reduce((sum, lane) => sum + lane.calls, 0));
  assert.equal(totals.closed, lanes.reduce((sum, lane) => sum + lane.closed, 0));
  assert.ok(Math.abs(totals.meanReturn! - (0.6 - 0.8 - 0.05) / 3) < 1e-12);
  store.close();
});

test('the replay\'s per-call mean and its seeded bootstrap interval', () => {
  assert.equal(mean([]), null);
  assert.ok(Math.abs(mean([0.5, -0.5, 0.3])! - 0.1) < 1e-12);
  assert.equal(bootstrapMeanCi([0.2]), null);
  assert.deepEqual(bootstrapMeanCi([0.25, 0.25, 0.25]), [0.25, 0.25]);
  // Skewed per-call returns (most lose a little, one runner): the interval holds the mean, is the same every run,
  // and leans toward the runner.
  const random = seeded(7);
  const returns = Array.from({ length: 120 }, (_, i) => (i === 5 ? 6 : -0.4 + random() * 0.5));
  const ci = bootstrapMeanCi(returns)!;
  const m = mean(returns)!;
  assert.ok(ci[0] < m && m < ci[1], `${ci} around ${m}`);
  assert.deepEqual(bootstrapMeanCi(returns), ci);
  assert.ok(ci[1] - m > m - ci[0], 'the runner stretches the upper side');
});

test('maxSupplyPct caps $500 fixed tickets at 2.5% of supply on small-cap curves while keeping full $500 on >=$25k pools', () => {
  const v6Rule: SizingRule = { callUsd: 500, supplyPct: 2.5, maxSupplyPct: 2.5, cashGate: true };
  assert.equal(sizedBy(v6Rule), 'ticket', 'still classified as a ticket ledger (no startRefusal)');

  // 1) $67coin ($4,768 MCap curve, 1B supply, ~500M virtual base reserve): $500 would buy ~9.6% of supply;
  //    maxSupplyPct=2.5% caps spend at ~$128 (25M tokens = 2.5% of supply)!
  const curveVenue = { reserveBase: 500_000_000, reserveQuoteUsd: 2_200 };
  const smallCurve = sizeCall({ callPrice: 4.768e-6, supply: 1_000_000_000 }, curveVenue, 16_000, v6Rule, FILLS);
  assert.equal(smallCurve.skip, null);
  assert.equal(smallCurve.by, 'ticket');
  assert.ok(smallCurve.spendUsd > 120 && smallCurve.spendUsd < 135, `capped ~$128 curve spend: ${smallCurve.spendUsd}`);
  const openedSmall = openPosition({ at: T0, callPrice: 4.768e-6, ...openSize(smallCurve), venue: curveVenue }, FILLS);
  assert.ok(Math.abs(openedSmall.base - 25_000_000) < 50_000, `buys ~25M tokens (2.5% supply): ${openedSmall.base}`);

  // 2) $twert ($28,899 MCap graduated AMM, 1B supply): 2.5% of supply costs > $700, so full $500 ticket applies!
  const ammVenue = { reserveBase: 160_000_000, reserveQuoteUsd: 4_600 };
  const midAmm = sizeCall({ callPrice: 2.8899e-5, supply: 1_000_000_000 }, ammVenue, 16_000, v6Rule, FILLS);
  assert.equal(midAmm.skip, null);
  assert.equal(midAmm.by, 'ticket');
  assert.equal(midAmm.spendUsd, 500);
});
