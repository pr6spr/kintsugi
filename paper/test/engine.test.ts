import assert from 'node:assert/strict';
import test from 'node:test';
import { acceptUpdate } from '../src/auth.js';
import { ladderProgress, markValue, onAssess, onPrint, openPosition, realisedEff, rungProceeds, RULES, spendForTokens, switchMode, wakeOn, CONVICTION, type DexSample, type EngineState } from '../src/engine.js';
import { isConstantProduct, supplyOf } from '../src/feed.js';
import { bagFigures, kvBlock, parsePanelButton, positionCard, positionsPanel, price, solCompact, solValue, table, type CardPanel } from '../src/screens.js';
import { clean, closeText, HELP, PAPER_MENU_COMMANDS, routePaperCommand, saleText } from '../src/text.js';

const T0 = Date.parse('2026-10-16T12:00:00Z');
const MIN = 60_000;
const FILLS = { feeBps: 100, slippageBps: 100 };
/** Hopper's rules with the trailing stops on (the engine's own tests); the owner's live config has them off. */
const OWNER = { timeStopMs: 60 * MIN, timeStopMultiple: 2, horizonMs: 72 * 60 * MIN, stopLoss: 0.4, profitLock: true, runnerTrail: true };
const NO_TRAILING = { ...OWNER, profitLock: false, runnerTrail: false };
const NO_COSTS = { feeBps: 0, slippageBps: 0 };

function open(spend = 9.6, fills = FILLS): EngineState {
  return openPosition({ at: T0, callPrice: 1, spendUsd: spend }, fills);
}

/** Assess ticks every 15 s from the last one to `until`, at a fixed spot. */
function hold(state: EngineState, until: number, spot: number, fills = FILLS, dex: DexSample | null = null): ReturnType<typeof onAssess> {
  const sales = [];
  for (let at = state.lastAssessAt + RULES.assessMs; at <= until; at += RULES.assessMs) sales.push(...onAssess(state, at, spot, dex, fills, OWNER));
  return sales;
}

const share = (state: EngineState, id: string): number => (state.resting.find(rung => rung.id === id && rung.leaveAt === null)?.tokens ?? 0) / state.base;
/** The rungs of the current plan (not the ones being cancelled). */
const ids = (state: EngineState): string[] => state.resting.filter(rung => rung.leaveAt === null).map(rung => rung.id);

/** A DexScreener sample with only the price known. */
const dexAt = (at: number, price: number): DexSample => ({ at, priceUsd: price, liquidityUsd: null, vol5mUsd: null, vol1hUsd: null, buys5m: null, sells5m: null, priceChange5m: null, pairAddress: null, constantProduct: true });

/** Takes the profit lock out of a test that is about another rule. */
const noLock = (state: EngineState): void => { state.lock.fired = true; state.lock.stop = null; state.lock.pending = null; };

/** A normal play whose 2.5x rung filled (cost back), lock out of the way, held at 3x with Dex prices until the trail arms. */
function armedTrail(): EngineState {
  const state = open(10, NO_COSTS);
  onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, OWNER);
  noLock(state);
  const high = state.avgCost * 3;
  for (let at = state.lastAssessAt + RULES.assessMs; at <= T0 + 61 * MIN; at += RULES.assessMs) onAssess(state, at, high, dexAt(at, high), NO_COSTS, OWNER);
  assert.ok(state.trail !== null, 'armed');
  return state;
}

test('a call is bought all-in at the call price plus slippage less the fee, and the normal ladder rests on 90% of the bag', () => {
  const state = open(9.6);
  assert.ok(Math.abs(state.base - 9.6 * 0.99 / 1.01) < 1e-9);
  assert.ok(Math.abs(state.avgCost - 9.6 / state.base) < 1e-12);
  // The cost rung sells what brings 1.25x of the money back at 2.5x: half the bag.
  assert.ok(Math.abs(share(state, 'r2_5') - 0.5) < 1e-9, String(share(state, 'r2_5')));
  for (const [id, expected] of [['r4', 0.12], ['r7', 0.12], ['r12', 0.08], ['r20', 0.08]] as const) assert.ok(Math.abs(share(state, id) - expected) < 1e-9, id);
  const total = state.resting.reduce((sum, rung) => sum + rung.tokens, 0) / state.base;
  assert.ok(Math.abs(total - 0.9) < 1e-9, 'the 10% ticket rides');
  assert.ok(Math.abs(state.resting[0]!.trigger - state.avgCost * 2.5) < 1e-12);
});

test('the conviction ladder: 1.1x of cost at 3x (36.67%), 10% at each of 5x to 80x, about 13% rides', () => {
  const state = openPosition({ at: T0, callPrice: 1, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
  assert.ok(Math.abs(share(state, 'c3') - 1.1 / 3) < 1e-9);
  for (const id of ['c5', 'c10', 'c20', 'c40', 'c80']) assert.ok(Math.abs(share(state, id) - 0.1) < 1e-9, id);
  const rides = 1 - state.resting.reduce((sum, rung) => sum + rung.tokens, 0) / state.base;
  assert.ok(Math.abs(rides - (1 - 1.1 / 3 - 0.5)) < 1e-9);
  assert.equal(CONVICTION.rungs.length, 6);
});

test('a print through the 2.5x rung fills it at market (the print, less slippage); the next rungs keep resting until the re-size', () => {
  const state = open(10);
  const sales = onPrint(state, T0 + MIN, state.avgCost * 2.6, FILLS, OWNER);
  assert.equal(sales.length, 1);
  assert.equal(sales[0]!.rungId, 'r2_5');
  assert.ok(Math.abs(sales[0]!.price - state.avgCost * 2.6 * 0.99) < 1e-12, 'a gap up fills above the trigger');
  assert.ok(Math.abs(rungProceeds(state) - 1.25 * 10) < 1e-9, 'the ladder credits the rung at its trigger');
  assert.ok(realisedEff(state) >= 12.5);
  assert.ok(Math.abs(state.live / state.base - 0.5) < 1e-9);
  assert.equal(state.resting.some(rung => rung.id === 'r2_5'), false);
  assert.ok(Math.abs(share(state, 'r4') - 0.12) < 1e-9);
  // Reconciled on the next resting tick, then re-sized 5 s, 60 s and 5 min later.
  assert.deepEqual(state.replanAts, [T0 + MIN + 15_000 + 5_000, T0 + MIN + 15_000 + 60_000, T0 + MIN + 15_000 + 300_000]);
  // A gap through several rungs fills each crossed rung, lowest first.
  const gap = onPrint(state, T0 + 2 * MIN, state.avgCost * 7.5, FILLS, OWNER);
  assert.deepEqual(gap.map(sale => sale.rungId), ['r4', 'r7']);
});

test('the profit lock arms at 1.15x, trails 15% under the high, never under 1.1x cost, and sells what is above the ticket', () => {
  const state = open(10, NO_COSTS);
  hold(state, T0 + 2 * MIN, state.avgCost * 1.1);
  assert.equal(state.lock.stop, null, 'not armed under 1.15x');
  hold(state, T0 + 4 * MIN, state.avgCost * 1.3);
  assert.ok(state.lock.stop !== null && Math.abs(state.lock.stop - state.avgCost * 1.105) < 1e-9, String(state.lock.stop));
  hold(state, T0 + 6 * MIN, state.avgCost * 1.6);
  assert.ok(Math.abs(state.lock.stop! - state.avgCost * 1.36) < 1e-9, 'ratcheted to 0.85 x the high');
  hold(state, T0 + 8 * MIN, state.avgCost * 1.5);
  assert.ok(Math.abs(state.lock.stop! - state.avgCost * 1.36) < 1e-9, 'never lowered');
  const sales = onPrint(state, T0 + 9 * MIN, state.avgCost * 1.35, NO_COSTS, OWNER);
  assert.equal(sales.length, 1);
  assert.equal(sales[0]!.reason, 'profit lock');
  assert.ok(Math.abs(state.live / state.base - 0.1) < 1e-9, 'the ticket rides');
});

test('the stop protects only once placed: not on a print before the next resting tick, nor on a late print older than it', () => {
  const state = open(10, NO_COSTS);
  const lockOf = (s: EngineState): EngineState['lock'] => s.lock;
  onAssess(state, T0 + 15_000, 1.3, null, NO_COSTS, OWNER); // seeds only
  assert.equal(lockOf(state).pending, null, 'the first assess of a holding only seeds');
  onAssess(state, T0 + 30_000, 1.3, null, NO_COSTS, OWNER);
  const pending = lockOf(state).pending;
  assert.ok(pending !== null && lockOf(state).stop === null, 'armed, waiting for placement');
  const stop = pending!.stop;
  assert.deepEqual(onPrint(state, T0 + 35_000, stop * 0.98, NO_COSTS, OWNER), [], 'not yet resting at the venue');
  onAssess(state, T0 + 45_000, 1.3, null, NO_COSTS, OWNER);
  assert.equal(state.lock.stop, stop);
  // A print stamped before the stop rested, applied late, cannot fill it; nor does it move the spot back.
  state.lastSpot = 1.3; state.lastSpotAt = T0 + 44_000;
  assert.deepEqual(onPrint(state, T0 + 40_000, stop * 0.9, NO_COSTS, OWNER), []);
  assert.equal(state.lastSpot, 1.3);
  assert.equal(onPrint(state, T0 + 50_000, stop * 0.98, NO_COSTS, OWNER)[0]?.reason, 'profit lock');
});

test('with the owner\'s trailing stops off, neither the profit lock nor the runner trail ever sells', () => {
  // A run to 1.6x and a fall to 1.3x: Hopper's lock would sell 90% at its 1.36x stop; off, nothing sells.
  const state = open(10, NO_COSTS);
  for (let at = T0 + 15_000; at <= T0 + 3 * MIN; at += 15_000) onAssess(state, at, 1.6, null, NO_COSTS, NO_TRAILING);
  assert.equal(state.lock.stop, null);
  assert.equal(state.lock.pending, null);
  assert.deepEqual(onPrint(state, T0 + 3 * MIN + 5_000, 1.3, NO_COSTS, NO_TRAILING), []);
  // Cost back through the 2.5x rung, an hour on, then -55% on both legs for minutes: no trail step.
  const trail = open(10, NO_COSTS);
  onPrint(trail, T0 + MIN, 2.5, NO_COSTS, NO_TRAILING);
  for (let at = T0 + 15_000; at <= T0 + 61 * MIN; at += 15_000) onAssess(trail, at, 3, dexAt(at, 3), NO_COSTS, NO_TRAILING);
  let sold = 0;
  for (let at = T0 + 61 * MIN + 15_000; at <= T0 + 70 * MIN; at += 15_000) sold += onAssess(trail, at, 1.35, dexAt(at, 1.35), NO_COSTS, NO_TRAILING).filter(sale => sale.reason.startsWith('trail')).length;
  assert.equal(sold, 0);
  assert.equal(trail.trail, null);
  // A lock armed while it was on is withdrawn once it is off.
  const armed = open(10, NO_COSTS);
  for (let at = T0 + 15_000; at <= T0 + MIN; at += 15_000) onAssess(armed, at, 1.5, null, NO_COSTS, OWNER);
  assert.ok(armed.lock.stop !== null);
  onAssess(armed, T0 + MIN + 15_000, 1.5, null, NO_COSTS, NO_TRAILING);
  assert.equal(armed.lock.stop, null);
  assert.deepEqual(onPrint(armed, T0 + MIN + 20_000, 1.2, NO_COSTS, NO_TRAILING), []);
  // The card says so, and shows no lock stop.
  const text = positionCard(cardOf(state, { owner: { timeStopMultiple: 2, timeStopMinutes: 180, stopLossPct: 40, profitLock: false, runnerTrail: false } })).text;
  assert.match(text, /no trailing stops/);
  assert.doesNotMatch(text, /lock/);
});

test('a ratchet of a resting stop moves it at once (updateOrder); a tick that ratcheted does not re-size', () => {
  const state = open(10, NO_COSTS);
  for (let at = T0 + 15_000; at <= T0 + MIN; at += 15_000) onAssess(state, at, 1.3, null, NO_COSTS, OWNER);
  assert.ok(Math.abs(state.lock.stop! - 1.105) < 1e-9);
  onAssess(state, T0 + MIN + 15_000, 2, null, NO_COSTS, OWNER);
  assert.ok(Math.abs(state.lock.stop! - 1.7) < 1e-9, 'moved within the tick');
  assert.equal(onPrint(state, T0 + MIN + 20_000, 1.5, NO_COSTS, OWNER)[0]?.reason, 'profit lock', 'the raised stop sells the fall at once');
});

test('rows are placed on the next resting tick, and a cancelled row can still fill until its cancel lands', () => {
  const state = open(10, NO_COSTS);
  // Opened at T0 (a resting-tick boundary): the ladder rests from T0 + 15 s.
  assert.ok(state.resting.every(rung => rung.placedAt === T0 + 15_000));
  assert.deepEqual(onPrint(state, T0 + 10_000, 2.6, NO_COSTS, OWNER), [], 'not yet at the venue');
  assert.equal(onPrint(state, T0 + 16_000, 2.6, NO_COSTS, OWNER)[0]?.rungId, 'r2_5');
  // A switch cancels the old play's rungs on the next resting tick and places the new ones then.
  const switched = open(10, NO_COSTS);
  switchMode(switched, 'conviction', 1.5, T0 + 20_000);
  const r4 = switched.resting.find(rung => rung.id === 'r4')!;
  assert.equal(r4.leaveAt, T0 + 30_000);
  assert.equal(onPrint(switched, T0 + 25_000, 4.1, NO_COSTS, OWNER).some(sale => sale.rungId === 'r4'), true, 'the old rung still rests until its cancel lands');
  const c5 = switched.resting.find(rung => rung.id === 'c5')!;
  assert.equal(c5.placedAt, T0 + 30_000);
});

test('the owner\'s time rule is judged while the play is normal: a play switched back to normal after the window is sold then', () => {
  const state = open();
  noLock(state);
  switchMode(state, 'conviction', 1, T0 + MIN);
  for (let at = T0 + 15_000; at <= T0 + 62 * MIN; at += 15_000) onAssess(state, at, 1.2, null, FILLS, OWNER);
  assert.equal(state.closed, false, 'conviction is exempt');
  switchMode(state, 'normal', 1.2, T0 + 62 * MIN);
  const sales = onAssess(state, T0 + 62 * MIN + 15_000, 1.2, null, FILLS, OWNER);
  assert.match(sales[sales.length - 1]!.reason, /1 h without 2x/);
  assert.equal(state.closed, true);
});

test('DUMP fails its gates when buys or sells are unknown; a conviction drain needs the tenth-of-the-bag probe too', () => {
  const sample = (at: number, liquidityUsd: number, buys: number | null): DexSample => ({
    at, priceUsd: 1, liquidityUsd, vol5mUsd: 2_000, vol1hUsd: 7_500, buys5m: buys, sells5m: 20, priceChange5m: -30, pairAddress: 'P', constantProduct: true,
  });
  const state = open(10, NO_COSTS);
  onAssess(state, T0 + 15_000, 1, null, NO_COSTS, OWNER);
  onAssess(state, T0 + 30_000, 1, sample(T0 + 30_000, 10_000, null), NO_COSTS, OWNER);
  onAssess(state, T0 + 45_000, 1, sample(T0 + 45_000, 9_000, null), NO_COSTS, OWNER);
  assert.deepEqual(onAssess(state, T0 + 75_000, 1, sample(T0 + 75_000, 8_000, null), NO_COSTS, OWNER), []);
  assert.equal(state.dump.candidateAt, null);
  // Conviction: the whole bag quotes 2/3 of the print but a tenth of it quotes 0.95: not draining; the tail holds.
  const conviction = openPosition({ at: T0, callPrice: 1, tokens: 50, mode: 'conviction', venue: { reserveBase: 100, reserveQuoteUsd: null } }, NO_COSTS);
  conviction.realisedNet = conviction.costUsd; // cost back: the secure-cost plan holds the tail
  for (let at = T0 + 15_000; at <= T0 + 2 * MIN; at += 15_000) onAssess(conviction, at, 3, null, NO_COSTS, OWNER);
  assert.deepEqual(onAssess(conviction, T0 + 2 * MIN + 15_000, 1.4, null, NO_COSTS, OWNER), []);
});

test('a switch to conviction leaves an armed stop resting, frozen at its price and size; back to normal it ratchets again', () => {
  const state = open(10, NO_COSTS);
  for (let at = T0 + 15_000; at <= T0 + 2 * MIN; at += 15_000) onAssess(state, at, 1.5, null, NO_COSTS, OWNER);
  const stop = state.lock.stop!;
  assert.ok(Math.abs(stop - 1.275) < 1e-9);
  switchMode(state, 'conviction', 1.5, T0 + 2 * MIN);
  assert.equal(state.lock.frozen, true);
  for (let at = T0 + 2 * MIN + 15_000; at <= T0 + 4 * MIN; at += 15_000) onAssess(state, at, 2.2, null, NO_COSTS, OWNER);
  assert.equal(state.lock.stop, stop, 'no ratchet while frozen');
  switchMode(state, 'normal', 2.2, T0 + 4 * MIN);
  for (let at = T0 + 4 * MIN + 15_000; at <= T0 + 5 * MIN; at += 15_000) onAssess(state, at, 2.2, null, NO_COSTS, OWNER);
  assert.ok(Math.abs(state.lock.stop! - 0.85 * 2.2) < 1e-9, 'ratchets from where it rested');
  // Frozen under conviction it still fires, selling the tokens it was sized for (not the whole bag).
  const frozen = open(10, NO_COSTS);
  for (let at = T0 + 15_000; at <= T0 + 2 * MIN; at += 15_000) onAssess(frozen, at, 1.5, null, NO_COSTS, OWNER);
  switchMode(frozen, 'conviction', 1.5, T0 + 2 * MIN);
  const sale = onPrint(frozen, T0 + 3 * MIN, 1.2, NO_COSTS, OWNER);
  assert.equal(sale[0]?.reason, 'profit lock');
  assert.ok(Math.abs(sale[0]!.tokens - frozen.base * 0.9) < 1e-9);
});

test('a normal play that never prints 2x within the hour is sold whole at the hour; one that did is kept', () => {
  const state = open();
  onPrint(state, T0 + 5 * MIN, 1.5, FILLS, OWNER);
  // The lock armed at 1.5x would fire on a fall; keep the price flat so only the hour acts.
  const sales = hold(state, T0 + 60 * MIN, 1.5);
  const last = sales[sales.length - 1]!;
  assert.match(last.reason, /1 h without 2x/);
  assert.equal(state.closed, true);
  const runner = open();
  onPrint(runner, T0 + 30 * MIN, 2.05, FILLS, OWNER);
  hold(runner, T0 + 61 * MIN, 2.05);
  assert.equal(runner.closed, false);
  assert.equal(runner.timeStopDone, true);
  assert.ok(runner.hit2xAt !== null);
});

test('every play sells whatever rides on a print 40% under the call, at that print', () => {
  const state = open();
  assert.deepEqual(onPrint(state, T0 + MIN, 0.61, FILLS, OWNER), [], 'not at -39%');
  const sales = onPrint(state, T0 + 2 * MIN, 0.55, FILLS, OWNER);
  assert.equal(sales.length, 1);
  assert.equal(sales[0]!.reason, 'stop loss -40%');
  assert.ok(Math.abs(sales[0]!.price - 0.55 * 0.99) < 1e-12, 'gapped through: filled at the print less slippage');
  assert.equal(state.closed, true);
  // A conviction play keeps the stop until its cost is back; after that the tail rides (the owner's rule).
  const early = openPosition({ at: T0, callPrice: 1, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
  assert.deepEqual(onPrint(early, T0 + MIN, 0.6, NO_COSTS, OWNER).map(sale => sale.reason), ['stop loss -40%']);
  const conviction = openPosition({ at: T0, callPrice: 1, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
  onPrint(conviction, T0 + MIN, 3, NO_COSTS, OWNER);
  assert.ok(conviction.realisedNet >= conviction.costUsd);
  assert.deepEqual(onPrint(conviction, T0 + 9 * MIN, 0.6, NO_COSTS, OWNER), []);
  assert.equal(conviction.closed, false);
  // A normal play with its cost back exits via profit floor rather than holding indefinitely like conviction.
  const normal = open(10, NO_COSTS);
  onPrint(normal, T0 + MIN, 2.5, NO_COSTS, OWNER);
  noLock(normal);
  assert.deepEqual(onPrint(normal, T0 + 9 * MIN, 0.6, NO_COSTS, OWNER).map(sale => sale.reason), ['post-2.5x profit floor']);
  assert.equal(normal.closed, true);
  // Off when the owner sets it to zero.
  const off = open();
  assert.deepEqual(onPrint(off, T0 + MIN, 0.3, FILLS, { ...OWNER, stopLoss: 0 }), []);
});

test('the owner\'s size: 2% of the recorded supply, bought whole at the call price plus slippage and fee', () => {
  const supply = supplyOf('961839356913297', 6)!;
  assert.ok(Math.abs(supply - 961_839_356.913297) < 1e-3);
  const want = supply * 0.02;
  const spend = spendForTokens(want, 1.0372e-5, FILLS);
  const state = openPosition({ at: T0, callPrice: 1.0372e-5, spendUsd: spend }, FILLS);
  assert.ok(Math.abs(state.base / want - 1) < 1e-12, 'exactly the wanted tokens');
  assert.ok(Math.abs(spend - want * 1.0372e-5 * 1.01 / 0.99) < 1e-9);
  assert.ok(Math.abs(spendForTokens(20_000_000, 1e-5, NO_COSTS) - 200) < 1e-9);
  for (const [raw, decimals] of [[null, 6], ['12', null], ['-5', 6], ['1e9', 6], ['0', 6]] as const) assert.equal(supplyOf(raw, decimals), null, String(raw));
});

test('fills carry the pool\'s constant-product impact for the size: dearer to buy, cheaper to sell, capped at the real quote', () => {
  // REF-like pool: 378M tokens on the pricing side; 30.8M bought is about 8.9% over the price.
  const venue = { reserveBase: 378_000_000, reserveQuoteUsd: 4_000 };
  const tokens = 30_800_000;
  const state = openPosition({ at: T0, callPrice: 1.5e-5, tokens, venue }, FILLS);
  assert.ok(Math.abs(state.base - tokens) < 1e-6);
  assert.ok(Math.abs(state.avgCost / 1.5e-5 - (378 / (378 - 30.8)) * 1.01 / 0.99) < 1e-9);
  // The same spend buys the same tokens back through openPosition's constant-product solve.
  const again = openPosition({ at: T0, callPrice: 1.5e-5, spendUsd: state.costUsd, venue }, FILLS);
  assert.ok(Math.abs(again.base / tokens - 1) < 1e-9);
  // Selling the whole bag at the price: B / (B + bag) less slippage and fee.
  const value = markValue(state, 1.5e-5, FILLS);
  assert.ok(Math.abs(value - tokens * 1.5e-5 * (378 / (378 + 30.8)) * 0.99 * 0.99) < 1e-9);
  // A sale never takes more than the pool's real quote.
  const capped = openPosition({ at: T0, callPrice: 1.5e-5, tokens, venue: { reserveBase: 378_000_000, reserveQuoteUsd: 100 } }, FILLS);
  assert.ok(markValue(capped, 1.5e-5, FILLS) <= 100);
});

test('a crash whose whole-bag quote is under 75% of the print is a draining pool: everything sells', () => {
  // A bag of half the pool's base side: selling it all gets 2/3 of the print.
  const state = openPosition({ at: T0, callPrice: 1, tokens: 50, venue: { reserveBase: 100, reserveQuoteUsd: null } }, NO_COSTS);
  noLock(state);
  for (let at = T0 + 15_000; at <= T0 + 2 * MIN; at += 15_000) onAssess(state, at, 3, null, NO_COSTS, OWNER);
  const sales = onAssess(state, T0 + 2 * MIN + 15_000, 1.4, null, NO_COSTS, OWNER);
  assert.equal(sales[0]?.reason, 'crash: pool draining');
  assert.equal(state.closed, true);
});

test('after an engine sale, rungs are cancelled from the top to fit the balance (landing on the next resting tick) and re-sized at 5 s, 60 s and 5 min', () => {
  const state = open(10, NO_COSTS);
  noLock(state);
  for (let at = T0 + 15_000; at <= T0 + 2 * MIN; at += 15_000) onAssess(state, at, 2.2, null, NO_COSTS, OWNER);
  const at = T0 + 2 * MIN + 15_000;
  const sales = onAssess(state, at, 1.05, null, NO_COSTS, OWNER);
  assert.match(sales[0]!.reason, /crash: secure cost/);
  const standingTokens = state.resting.filter(rung => rung.leaveAt === null).reduce((sum, rung) => sum + rung.tokens, 0);
  assert.ok(standingTokens <= state.live - state.base * 0.1 + 1e-9, 'what keeps resting fits above the ticket');
  assert.equal(state.resting.find(rung => rung.id === 'r20')?.leaveAt, at + 15_000, 'the highest rung is cancelled first, landing on the next resting tick');
  assert.deepEqual(state.replanAts, [at + 5_000, at + 60_000, at + 300_000]);
});

test('a print wakes the position on a 10% fall from the high, again only 5% lower and at least 10 s later; a new high resets', () => {
  const state = open(10, NO_COSTS);
  assert.equal(wakeOn(state, T0 + 1_000, 2), false);
  assert.equal(wakeOn(state, T0 + 2_000, 1.85), false);
  assert.equal(wakeOn(state, T0 + 3_000, 1.79), true);
  assert.equal(wakeOn(state, T0 + 4_000, 1.75), false);
  assert.equal(wakeOn(state, T0 + 5_000, 1.70), false, 'under the 10 s floor');
  assert.equal(wakeOn(state, T0 + 14_000, 1.69), true);
  assert.equal(wakeOn(state, T0 + 15_000, 2.5), false, 'a new high');
  assert.equal(wakeOn(state, T0 + 16_000, 2.2), true, '10% under the new high');
  assert.equal(wakeOn(state, T0 - 1_000, 0.5), false, 'a print older than the last assess never wakes');
});

test('with the owner\'s 3-hour window: a 2x print at 2.5 h keeps the play, none by 3 h sells it whole at 3 h', () => {
  const THREE = { ...OWNER, timeStopMs: 180 * MIN };
  const late = open();
  noLock(late);
  onPrint(late, T0 + 150 * MIN, 2.05, FILLS, THREE);
  for (let at = late.lastAssessAt + RULES.assessMs; at <= T0 + 181 * MIN; at += RULES.assessMs) onAssess(late, at, 2.05, null, FILLS, THREE);
  assert.equal(late.closed, false);
  const never = open();
  noLock(never);
  onPrint(never, T0 + 5 * MIN, 1.5, FILLS, THREE);
  let sold: ReturnType<typeof onAssess> = [];
  for (let at = never.lastAssessAt + RULES.assessMs; at <= T0 + 179 * MIN; at += RULES.assessMs) sold.push(...onAssess(never, at, 1.5, null, FILLS, THREE));
  assert.equal(never.closed, false, 'still held at 2 h 59 min');
  sold = [];
  for (let at = never.lastAssessAt + RULES.assessMs; at <= T0 + 181 * MIN; at += RULES.assessMs) sold.push(...onAssess(never, at, 1.5, null, FILLS, THREE));
  assert.equal(never.closed, true);
  assert.equal(sold[sold.length - 1]!.reason, '3 h without 2x');
  assert.equal(sold[sold.length - 1]!.at, T0 + 180 * MIN);
});

test('a conviction play is exempt from the time rule', () => {
  const state = open();
  switchMode(state, 'conviction', 1, T0);
  hold(state, T0 + 61 * MIN, 1.2);
  assert.equal(state.closed, false);
});

test('switching to conviction after the 2.5x rung filled credits what it sold and never sells on the switch', () => {
  const state = open(10, NO_COSTS);
  onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, OWNER);
  const live = state.live;
  assert.equal(switchMode(state, 'conviction', state.avgCost * 2.5, T0 + MIN), true);
  assert.equal(state.live, live, 'no sale on the switch');
  const progress = ladderProgress(state, CONVICTION);
  // c3 (3x) is not spent by a 2.5x fill; the 50% sold pays c3's 36.67%, c5's 10% and a third of c10.
  assert.equal(progress.sizeBps.get('c3'), 0);
  assert.equal(progress.sizeBps.get('c5'), 0);
  assert.equal(progress.sizeBps.get('c10'), 667);
  assert.equal(progress.sizeBps.get('c20'), 1_000);
  // The cost is back (1.25x >= 1.1x): c3 owes nothing and is not armed.
  assert.deepEqual(ids(state), ['c10', 'c20', 'c40', 'c80']);
  assert.equal(state.lock.stop, null);
  assert.equal(state.trail, null);
  // Back to normal: 2.5x is spent, the rest of the normal ladder rests again.
  switchMode(state, 'normal', state.avgCost * 2.5, T0 + MIN);
  assert.deepEqual(ids(state), ['r4', 'r7', 'r12', 'r20']);
});

test('a crash of more than 50% under the 5-minute high sells everything when the bag is under its cost', () => {
  const state = open(10, NO_COSTS);
  hold(state, T0 + 2 * MIN, state.avgCost * 1.05);
  const sales = hold(state, T0 + 2 * MIN + 15_000, state.avgCost * 0.5);
  assert.equal(sales.length, 1);
  assert.match(sales[0]!.reason, /crash: under cost/);
  assert.equal(state.closed, true);
});

test('a crash on a bag in profit only sells the shortfall; conviction with its cost back holds', () => {
  const state = open(10, NO_COSTS);
  hold(state, T0 + 2 * MIN, state.avgCost * 3.2);
  // The lock armed at 3.2x would fire on the print; this tests the crash plan, so take it out.
  noLock(state);
  const sales = hold(state, T0 + 2 * MIN + 15_000, state.avgCost * 1.5);
  assert.equal(sales.length, 1);
  assert.match(sales[0]!.reason, /crash: secure cost/);
  assert.ok(Math.abs(realisedEff(state) - 10 / 0.95) < 1e-6 || realisedEff(state) >= 10, String(realisedEff(state)));
  const conviction = openPosition({ at: T0, callPrice: 1, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
  onPrint(conviction, T0 + MIN, conviction.avgCost * 3, NO_COSTS, OWNER);
  hold(conviction, T0 + 3 * MIN, conviction.avgCost * 3.5);
  const held = hold(conviction, T0 + 3 * MIN + 15_000, conviction.avgCost * 1.7);
  assert.equal(held.length, 0, 'the tail holds once the cost is back');
});

test('the trail arms after an hour with the cost back, then sells half of what is free at -50% held 3 minutes', () => {
  const state = armedTrail();
  const low = state.avgCost * 3 * 0.45;
  const free = state.live - state.base * 0.1;
  let sold = 0;
  for (let at = state.lastAssessAt + RULES.assessMs; at <= T0 + 61 * MIN + 2 * MIN; at += RULES.assessMs) sold += onAssess(state, at, low, dexAt(at, low), NO_COSTS, OWNER).length;
  assert.equal(sold, 0, 'not before three minutes under the line');
  const sales = [];
  for (let at = state.lastAssessAt + RULES.assessMs; at <= T0 + 61 * MIN + 4 * MIN; at += RULES.assessMs) sales.push(...onAssess(state, at, low, dexAt(at, low), NO_COSTS, OWNER));
  // The sudden drop is also a crash; with the cost banked it is held, which does not stop the trail (monitor.ts:504).
  assert.equal(sales.some(sale => sale.reason.startsWith('crash')), false);
  const trail = sales.filter(sale => sale.reason.startsWith('trail'));
  assert.equal(trail.length, 1);
  assert.ok(Math.abs(trail[0]!.tokens - free / 2) < 1e-9);
});

test('the trail never fires on a tick without a Dex price; such ticks only carry the evidence of a joint candidate', () => {
  const isTrail = (sale: { reason: string }): boolean => sale.reason.startsWith('trail');
  // The venue under the line for ten minutes with no Dex price at all: never a candidate.
  const blind = armedTrail();
  const low = blind.avgCost * 3 * 0.45;
  let fired = 0;
  for (let at = blind.lastAssessAt + RULES.assessMs; at <= T0 + 71 * MIN; at += RULES.assessMs) fired += onAssess(blind, at, low, null, NO_COSTS, OWNER).filter(isTrail).length;
  assert.equal(fired, 0);
  assert.equal(blind.trail!.confirms.length, 0);
  // One joint candidate, then Dex-less ticks: nothing fires on them, and the next Dex tick finds the evidence kept.
  const carried = armedTrail();
  let at = carried.lastAssessAt + RULES.assessMs;
  onAssess(carried, at, low, dexAt(at, low), NO_COSTS, OWNER);
  const first = at;
  for (at += RULES.assessMs; at <= first + 4 * MIN; at += RULES.assessMs) assert.equal(onAssess(carried, at, low, null, NO_COSTS, OWNER).some(isTrail), false, `tick at +${(at - first) / 1000}s`);
  assert.equal(carried.trail!.belowSince, first);
  assert.equal(onAssess(carried, at, low, dexAt(at, low), NO_COSTS, OWNER).filter(isTrail).length, 1);
});

test('DUMP measures liquidity against the sample before its first candidate, and the post-sale lockout blocks it', () => {
  const sample = (at: number, liquidityUsd: number): DexSample => ({
    at, priceUsd: 1, liquidityUsd, vol5mUsd: 2_000, vol1hUsd: 7_500, buys5m: 3, sells5m: 20, priceChange5m: -12, pairAddress: 'P', constantProduct: true,
  });
  const run = (lockedOut: boolean): { sales: ReturnType<typeof onAssess>; state: EngineState } => {
    const state = open(10, NO_COSTS);
    onAssess(state, T0 + 15_000, 1, null, NO_COSTS, OWNER); // the first assess only seeds
    onAssess(state, T0 + 30_000, 1, { ...sample(T0 + 30_000, 10_000), vol5mUsd: 0, priceChange5m: 0 }, NO_COSTS, OWNER);
    // -35% liquidity with the price -12% over 5 minutes: a liquidity break, first candidate.
    assert.deepEqual(onAssess(state, T0 + 45_000, 1, sample(T0 + 45_000, 6_500), NO_COSTS, OWNER), []);
    if (lockedOut) state.exitLockoutUntil = T0 + 10 * MIN;
    // Up 1.5% on the previous sample but still -34% on the anchor: confirmed 30 s later.
    return { sales: onAssess(state, T0 + 75_000, 1, sample(T0 + 75_000, 6_600), NO_COSTS, OWNER), state };
  };
  const fired = run(false);
  assert.equal(fired.sales.length, 1);
  assert.equal(fired.sales[0]!.reason, 'dump: liquidity break');
  assert.equal(fired.state.closed, true);
  const blocked = run(true);
  assert.deepEqual(blocked.sales, []);
  assert.equal(blocked.state.closed, false);
});

test('a switch never arms a rung the market is already past, and never sells', () => {
  const state = open(10, NO_COSTS);
  const spot = state.avgCost * 6;
  state.lastSpot = spot;
  const live = state.live;
  switchMode(state, 'conviction', spot, T0);
  assert.deepEqual(ids(state), ['c10', 'c20', 'c40', 'c80']);
  switchMode(state, 'normal', spot, T0);
  assert.deepEqual(ids(state), ['r7', 'r12', 'r20']);
  assert.ok(state.resting.filter(rung => rung.leaveAt === null).every(rung => rung.trigger > spot));
  assert.equal(state.live, live);
});

test('only the owner, in the owner\'s private chat, is heard', () => {
  const OWNER_ID = 123456789;
  assert.deepEqual(acceptUpdate({ update_id: 1, message: { message_id: 5, chat: { id: OWNER_ID }, from: { id: OWNER_ID }, text: '/paper' } }, OWNER_ID), { kind: 'message', text: '/paper', messageId: 5 });
  assert.equal(acceptUpdate({ update_id: 2, message: { message_id: 6, chat: { id: -1001234 }, from: { id: OWNER_ID }, text: '/paper' } }, OWNER_ID), undefined, 'the owner in a group');
  assert.equal(acceptUpdate({ update_id: 3, message: { message_id: 7, chat: { id: 555 }, from: { id: 555 }, text: '/paper' } }, OWNER_ID), undefined, 'a stranger');
  assert.equal(acceptUpdate({ update_id: 4, callback_query: { id: 'q', from: { id: 555 }, data: 'pp:1:cv', message: { message_id: 9, chat: { id: OWNER_ID } } } }, OWNER_ID), undefined, 'a stranger pressing');
  assert.equal(acceptUpdate({ update_id: 5, callback_query: { id: 'q', from: { id: OWNER_ID }, data: 'pp:1:cv', message: { message_id: 9, chat: { id: -1001234 } } } }, OWNER_ID), undefined, 'a button outside the owner chat');
  assert.deepEqual(acceptUpdate({ update_id: 6, callback_query: { id: 'q', from: { id: OWNER_ID }, data: 'pp:1:cv', message: { message_id: 9, chat: { id: OWNER_ID } } } }, OWNER_ID), { kind: 'callback', id: 'q', data: 'pp:1:cv', messageId: 9 });
  assert.equal(acceptUpdate({ update_id: 7 }, OWNER_ID), undefined);
});

test('Hopper number formats: subscript prices, SOL-first values, 30-column blocks', () => {
  assert.equal(price(0.000004305), '$0.0₅4305');
  assert.equal(price(0.005482), '$0.005482');
  assert.equal(price(1234.5), '$1,235');
  assert.equal(solValue(190, 100), '1.90 SOL');
  assert.equal(solValue(19, 100), '0.190 SOL');
  assert.equal(solValue(-0.5, 100), '−0.0050 SOL');
  assert.equal(solCompact(1234.5, 1), '1,235 SOL');
  assert.equal(solCompact(84.2, 100), '0.842 SOL');
  assert.equal(solValue(10, null), '— SOL');
  // The USD column goes before anything wraps; long values are cut at the edge.
  assert.equal(table([{ label: 'Total', cells: ['1,234.56 SOL', '$123,456.78'] }, { label: 'Cash', cells: ['1.00 SOL', '$100.00'] }]), '<pre>Total  1,234.56 SOL\nCash       1.00 SOL</pre>');
  assert.equal(kvBlock([['Held', 'x'.repeat(40)], null, ['Empty', '']]), `<pre>Held   ${'x'.repeat(22)}…</pre>`);
  assert.equal(kvBlock([['A', '<b>']]), '<pre>A      &lt;b&gt;</pre>');
});

/** A card's input for a position bought at a call of $1 with 9000 supply. */
function cardOf(state: EngineState, over: Partial<CardPanel> = {}): CardPanel {
  return {
    epoch: 'e1a2', id: 3, symbol: 'AAS', name: 'Agentic', mint: 'Mint111', state, supply: 9_000, entryMcap: 9_000, lastPrice: 1,
    figures: bagFigures(state, markValue(state, 1, FILLS), FILLS.feeBps), solUsd: 100, liquidityUsd: 5_000,
    owner: { timeStopMultiple: 2, timeStopMinutes: 180, stopLossPct: 40, profitLock: false, runnerTrail: false }, pendingMode: null, closeReason: null, ...over,
  };
}

test('the position card reads like Hopper’s token card', () => {
  const state = open();
  hold(state, T0 + 30_000, 1);
  const { text, keyboard } = positionCard(cardOf(state));
  assert.match(text, /^<b>AAS<\/b> · Agentic · Solana · PAPER #3\n<pre>Price  \$1 ● 0\.0%\nMCap   \$9,000 · Liq \$5,000\nCall   \$1 · \$9,000<\/pre>/);
  assert.match(text, /<pre>Held   9\.41 @ \$0\.9801\nEntry  \$1\.02 \(\+2\.0%\)\nExit   0\.0922 SOL\nCost   0\.096 SOL\nFees   0\.00096 SOL\nPnL    ▼ 0\.003774 SOL \(−3\.9%\)\n/);
  // The ladder rests as Hopper's TP rows, cheapest first, then the owner's stop loss and the play.
  assert.match(text, /TP     \$2\.551 50%\nTP     \$4\.081 12%\nTP     \$7\.141 12%\nTP     \$12\.24 8%\nTP     \$20\.4 8%\n/);
  assert.match(text, /SL     \$0\.6 all\nPlay   Normal · 2\.5×–20×<\/pre>/);
  assert.match(text, /Radar auto-sell · DUMP\/CRASH sell this bag\nNormal: sold whole at 3 h unless 2× the call by then · SL −40% from the call · no trailing stops/);
  assert.match(text, /<code>Mint111<\/code> · <a href="https:\/\/gmgn\.ai\/sol\/token\/Mint111">GMGN<\/a>$/m);
  assert.doesNotMatch(text, /dexscreener\.com|solscan\.io/);
  // Hopper's play chip names the play and switches to the other; a pending switch shows at once.
  assert.deepEqual(keyboard, [[{ text: 'Play: Normal', callback_data: 'pp:e1a2:3:cv' }, { text: '⟳ Refresh', callback_data: 'pk:e1a2:3' }], [{ text: '‹ Positions', callback_data: 'pl:e1a2' }]]);
  const pending = positionCard(cardOf(state, { pendingMode: 'conviction' }));
  assert.equal(pending.keyboard[0]![0]!.text, 'Play: Conviction');
  assert.match(pending.text, /Play   Normal → Conviction<\/pre>/);
  // A conviction play whose cost is back has no stop loss row: the tail rides.
  const conviction = open(10, NO_COSTS);
  switchMode(conviction, 'conviction', 1, T0 + 1_000);
  hold(conviction, T0 + 30_000, 1, NO_COSTS);
  onPrint(conviction, T0 + MIN, 3.2, NO_COSTS, NO_TRAILING);
  hold(conviction, T0 + 2 * MIN, 3.2, NO_COSTS);
  assert.ok(conviction.realisedNet >= conviction.costUsd);
  const tail = positionCard(cardOf(conviction, { lastPrice: 3.2, figures: bagFigures(conviction, markValue(conviction, 3.2, NO_COSTS), 0) })).text;
  assert.doesNotMatch(tail, /\nSL {5}/);
  assert.match(tail, /Sold   37% · 0\.1173 SOL\n/);
  assert.match(tail, /Conviction: SL −40% from the call until the cost is back, then the tail rides/);
  // A closed card shows what came back, and only the way to the panel.
  const closed = open();
  onPrint(closed, T0 + 15_000, 0.5, FILLS, OWNER);
  assert.equal(closed.closed, true);
  const shut = positionCard(cardOf(closed, { closeReason: 'stop loss -40%' }));
  assert.match(shut.text, /<pre>Closed stop loss -40%\nBack   0\.0[0-9]+ SOL\nCost   0\.096 SOL\nPnL    ▼ 0\.0[0-9]+ SOL \(−5[0-9]\.[0-9]%\)<\/pre>/);
  assert.deepEqual(shut.keyboard, [[{ text: '‹ Positions', callback_data: 'pl:e1a2' }]]);
  // A creator's name cannot inject markup.
  assert.match(positionCard(cardOf(state, { name: '<i>x</i>' })).text, /· &lt;i&gt;x&lt;\/i&gt; ·/);
});

test('the positions panel reads like Hopper’s', () => {
  const a = open(190, FILLS);
  const b = open(292, FILLS);
  const bags = [
    { id: 2, symbol: 'Samsol', figures: bagFigures(a, markValue(a, 0.77, FILLS), FILLS.feeBps) },
    { id: 3, symbol: 'INK', figures: bagFigures(b, markValue(b, 1.68, FILLS), FILLS.feeBps) },
  ];
  const { text, keyboard } = positionsPanel({ epoch: 'e1a2', cashUsd: 518, bags, solUsd: 100, ageMs: 12_000 });
  const lines = text.split('\n');
  assert.equal(lines[0], '<b>Positions</b> · Paper · as of 12s');
  assert.match(lines[1]!, /^<pre>Total  \d+\.\d\d SOL +\$[\d,]+$/);
  assert.equal(lines[2], 'Cash    5.18 SOL $518.00');
  assert.match(text, /<b>PnL<\/b> ▲ [\d.]+ SOL \(\+[\d.]+%\) unrealised/);
  assert.match(text, /<pre>Samsol [\d.]+ SOL ▼ [\d.]+%\nINK    [\d.]+ SOL ▲ [\d.]+%<\/pre>/);
  assert.match(text, /not market marks\.$/);
  assert.equal(keyboard.length, 2);
  assert.match(keyboard[0]![0]!.text, /^Samsol [\d.]+ SOL ▼ [\d.]+%$/);
  assert.equal(keyboard[0]![1]!.callback_data, 'pk:e1a2:3');
  assert.deepEqual(keyboard[1], [{ text: '⟳ Refresh', callback_data: 'pl:e1a2' }]);
  // Without a SOL price the figures stand in USD alone.
  assert.match(positionsPanel({ epoch: 'e1a2', cashUsd: 518, bags, solUsd: null }).text, /<pre>Total +\$[\d,]+\nCash +\$518\.00\n/);
  assert.match(positionsPanel({ epoch: 'e1a2', cashUsd: 1000, bags: [], solUsd: 100 }).text, /No open paper positions\./);
});

test('panel buttons parse strictly and carry the ledger epoch', () => {
  assert.deepEqual(parsePanelButton('pp:e1a2:3:cv'), { kind: 'play', epoch: 'e1a2', id: 3, mode: 'conviction' });
  assert.deepEqual(parsePanelButton('pk:e1a2:3'), { kind: 'card', epoch: 'e1a2', id: 3 });
  assert.deepEqual(parsePanelButton('pl:e1a2'), { kind: 'list', epoch: 'e1a2' });
  for (const bad of ['pp:3:cv', 'pp:E1:3:cv', 'pp:e1:3:cv:x', 'pp:e1:-3:nm', 'pp:e1:3:xx', 'xpp:e1:3:nm', 'pk:e1', 'pk:e1:3:x', 'pl:', 'pl:e1:3']) assert.equal(parsePanelButton(bad), undefined, bad);
});

test('sale and close lines', () => {
  const state = open();
  const sale = onPrint(state, T0 + MIN, state.avgCost * 2.5, FILLS, OWNER)[0]!;
  assert.match(saleText('AAS', sale, state), /^SOLD 50\.0% of AAS · 2\.5x rung/);
  assert.equal(clean('A‮B\nC\u0007D', 16), 'A B C D');
  assert.equal(clean('⁦⁩', 16), '?');
  assert.equal(clean('ABCDEFGHIJKLMNOPQRST', 8), 'ABCDEFG…');
  const closed = open();
  onAssess(closed, T0 + 15_000, 0.5, null, FILLS, OWNER);
  onAssess(closed, T0 + 30_000, 0.2, null, FILLS, OWNER);
  assert.match(closeText('AAS', closed, 300), /^CLOSED AAS · \$/);
  assert.equal(isConstantProduct('pumpswap', []), true);
  assert.equal(isConstantProduct('raydium', ['CLMM']), false);
  assert.equal(isConstantProduct('meteora', []), false);
});

test('paper command menu and routing: clean vocabulary shared with Hopper, zero redundant duplicates', () => {
  assert.deepEqual(PAPER_MENU_COMMANDS.map(c => c.command), ['positions', 'stats', 'help']);
  assert.equal(routePaperCommand('/start'), 'panel');
  assert.equal(routePaperCommand('/start@RevivalPaperBot'), 'panel');
  assert.equal(routePaperCommand('/positions'), 'panel');
  assert.equal(routePaperCommand('/STATS@RevivalPaperBot'), 'stats');
  assert.equal(routePaperCommand('/help'), 'help');
  // Redundant duplicates (/paper, /status) are pruned cleanly; non-slash text is ignored.
  assert.equal(routePaperCommand('/paper'), 'unknown');
  assert.equal(routePaperCommand('/status'), 'unknown');
  assert.equal(routePaperCommand('hello there'), 'ignore');
  assert.match(HELP, /\/positions/);
  assert.match(HELP, /\/stats/);
  assert.doesNotMatch(HELP, /\/paper|\/status/);
});

test('30m dead-tape invalidation: position meeting peak < 1.15x, netFlow < 0, spot < -8% closes at +30m', () => {
  const state = open(10, NO_COSTS);
  // Post-call tape prints: net flow negative (-$250)
  onPrint(state, T0 + 5 * MIN, 0.98, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 100 });
  onPrint(state, T0 + 6 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 350 });
  assert.equal(state.netFlow, -250);
  assert.ok(state.peak < 1.15 * state.callPrice);

  // At 29m: criteria met, but 30m window has not elapsed -> stays open
  const sales29m = hold(state, T0 + 29 * MIN, 0.90, NO_COSTS);
  assert.equal(sales29m.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
  assert.equal(state.closed, false);
  assert.equal(state.deadTapeDone, false);

  // At 30m: spot = 0.90 (callPrice = 1.0, 0.90 <= 0.92, netFlow = -250 < 0, peak < 1.15) -> market exit
  const sales30m = hold(state, T0 + 30 * MIN, 0.90, NO_COSTS);
  assert.equal(state.closed, true);
  assert.equal(state.deadTapeDone, true);
  assert.equal(state.live, 0);
  const exit = sales30m.find(s => s.reason === '30m dead-tape invalidation');
  assert.ok(exit !== undefined, 'closed with 30m dead-tape invalidation');
});

test('30m dead-tape invalidation: position with peak >= 1.15x is NOT cut at +30m', () => {
  const state = open(10, NO_COSTS);
  onPrint(state, T0 + 5 * MIN, 1.20, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 100 });
  onPrint(state, T0 + 6 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 350 });
  assert.ok(state.netFlow < 0);
  assert.ok(state.peak >= 1.15 * state.callPrice);

  const sales = hold(state, T0 + 30 * MIN, 0.90, NO_COSTS);
  assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
  assert.equal(state.closed, false);
  assert.equal(state.deadTapeDone, true);
});

test('30m dead-tape invalidation: position with positive net flow is NOT cut at +30m', () => {
  const state = open(10, NO_COSTS);
  onPrint(state, T0 + 5 * MIN, 0.91, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 500 });
  onPrint(state, T0 + 6 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 200 });
  assert.ok(state.netFlow > 0);

  const sales = hold(state, T0 + 30 * MIN, 0.90, NO_COSTS);
  assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
  assert.equal(state.closed, false);
  assert.equal(state.deadTapeDone, true);
});

test('30m dead-tape invalidation: position with spot >= -8% is NOT cut at +30m and one-shot evaluation preserves position', () => {
  const state = open(10, NO_COSTS);
  onPrint(state, T0 + 5 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 200 });
  assert.ok(state.netFlow < 0);

  // Spot is 0.95 (loss is -5%, not <= -8%)
  const sales = hold(state, T0 + 30 * MIN, 0.95, NO_COSTS);
  assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
  assert.equal(state.closed, false);
  assert.equal(state.deadTapeDone, true);

  // At 35m, spot falls to 0.85; one-shot rule does not re-fire
  const sales35m = hold(state, T0 + 35 * MIN, 0.85, NO_COSTS);
  assert.equal(sales35m.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
});

test('30m dead-tape invalidation: conviction mode is exempt', () => {
  const conviction = openPosition({ at: T0, callPrice: 1, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
  onPrint(conviction, T0 + 5 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });
  const sales = hold(conviction, T0 + 30 * MIN, 0.90, NO_COSTS);
  assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
  assert.equal(conviction.closed, false);
});

test('post-2.5x profit floor: drops to 1.10x cost trigger market exit of remaining bag onPrint and onAssess', () => {
  // onPrint execution:
  const state = open(10, NO_COSTS);
  const fillSales = onPrint(state, T0 + MIN, state.avgCost * 2.55, NO_COSTS, NO_TRAILING);
  assert.equal(fillSales.length, 1);
  assert.equal(fillSales[0]!.rungId, 'r2_5');
  assert.ok(state.rungFills.some(r => r.multiple >= 2.5));
  const remainingTokens = state.live;
  assert.ok(remainingTokens > 0);

  // Pullback above floor: no exit
  assert.deepEqual(onPrint(state, T0 + 5 * MIN, state.avgCost * 1.30, NO_COSTS, NO_TRAILING), []);
  assert.equal(state.closed, false);

  // Print drops to floor (1.08x avgCost <= 1.10x floor): sells remaining balance with reason 'post-2.5x profit floor'
  const floorSales = onPrint(state, T0 + 10 * MIN, state.avgCost * 1.08, NO_COSTS, NO_TRAILING);
  assert.equal(floorSales.length, 1);
  assert.equal(floorSales[0]!.reason, 'post-2.5x profit floor');
  assert.equal(floorSales[0]!.tokens, remainingTokens);
  assert.equal(state.closed, true);
  assert.equal(state.live, 0);

  // onAssess execution:
  const assessState = open(10, NO_COSTS);
  onAssess(assessState, T0 + 15_000, 1.0, null, NO_COSTS, NO_TRAILING);
  onPrint(assessState, T0 + MIN, assessState.avgCost * 2.6, NO_COSTS, NO_TRAILING);
  assert.ok(assessState.rungFills.some(r => r.multiple >= 2.5));
  const assessSales = onAssess(assessState, T0 + 15 * MIN, assessState.avgCost * 1.08, null, NO_COSTS, NO_TRAILING);
  const floorSale = assessSales.find(s => s.reason === 'post-2.5x profit floor');
  assert.ok(floorSale !== undefined);
  assert.equal(assessState.closed, true);
  assert.equal(assessState.live, 0);
});

test('post-2.5x profit floor: does not sell before 2.5x fills, and allows higher rungs to fill normally', () => {
  // Sub-case 1: Price reached 2.0x (below 2.5x), drops to 1.05x -> floor does NOT fire
  const preRung = open(10, NO_COSTS);
  onPrint(preRung, T0 + MIN, preRung.avgCost * 2.0, NO_COSTS, NO_TRAILING);
  assert.equal(preRung.rungFills.length, 0);
  const salesBelow = onPrint(preRung, T0 + 5 * MIN, preRung.avgCost * 1.05, NO_COSTS, NO_TRAILING);
  assert.equal(salesBelow.filter(s => s.reason === 'post-2.5x profit floor').length, 0);
  assert.equal(preRung.closed, false);

  // Sub-case 2: Price fills 2.5x, holds above 1.10x, fills 4x and 7x rungs, then falls to floor
  const runner = open(10, NO_COSTS);
  onPrint(runner, T0 + MIN, runner.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  assert.ok(runner.rungFills.some(r => r.id === 'r2_5'));
  // Pullback to 1.40x: rides
  assert.deepEqual(onPrint(runner, T0 + 5 * MIN, runner.avgCost * 1.40, NO_COSTS, NO_TRAILING), []);
  // Surge to 4.2x: fills r4
  const r4Sales = onPrint(runner, T0 + 10 * MIN, runner.avgCost * 4.2, NO_COSTS, NO_TRAILING);
  assert.ok(r4Sales.some(s => s.rungId === 'r4'));
  // Surge to 7.2x: fills r7
  const r7Sales = onPrint(runner, T0 + 15 * MIN, runner.avgCost * 7.2, NO_COSTS, NO_TRAILING);
  assert.ok(r7Sales.some(s => s.rungId === 'r7'));
  // Price crashes from 7x down to 1.05x cost: floor cuts remaining live tokens
  const remainingAfterRungs = runner.live;
  const crashSales = onPrint(runner, T0 + 20 * MIN, runner.avgCost * 1.05, NO_COSTS, NO_TRAILING);
  const floorSale = crashSales.find(s => s.reason === 'post-2.5x profit floor');
  assert.ok(floorSale !== undefined);
  assert.equal(floorSale!.tokens, remainingAfterRungs);
  assert.equal(runner.closed, true);
});

test('post-2.5x profit floor: conviction mode is exempt and precedence over -40% stop loss', () => {
  // Conviction mode exempt even after 3x rung fills
  const conviction = openPosition({ at: T0, callPrice: 1, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
  onPrint(conviction, T0 + MIN, conviction.avgCost * 3.1, NO_COSTS, NO_TRAILING);
  assert.ok(conviction.rungFills.some(r => r.id === 'c3'));
  // Price drops to 1.05x cost: tail holds, no post-2.5x floor
  const convSales = onPrint(conviction, T0 + 10 * MIN, conviction.avgCost * 1.05, NO_COSTS, NO_TRAILING);
  assert.equal(convSales.filter(s => s.reason === 'post-2.5x profit floor').length, 0);
  assert.equal(conviction.closed, false);

  // Precedence over stop loss: gap down to 0.50x callPrice attributes to profit floor
  const gapState = open(10, NO_COSTS);
  onPrint(gapState, T0 + MIN, gapState.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  const gapSales = onPrint(gapState, T0 + 10 * MIN, gapState.callPrice * 0.50, NO_COSTS, NO_TRAILING);
  assert.equal(gapSales.length, 1);
  assert.equal(gapSales[0]!.reason, 'post-2.5x profit floor');
  assert.equal(gapState.closed, true);
});
