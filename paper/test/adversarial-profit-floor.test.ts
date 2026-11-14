import assert from 'node:assert/strict';
import test from 'node:test';
import { onAssess, onPrint, openPosition, switchMode, type DexSample, type EngineState } from '../src/engine.js';

const T0 = Date.parse('2026-10-16T12:00:00Z');
const MIN = 60_000;
const FILLS = { feeBps: 100, slippageBps: 100 };
const NO_COSTS = { feeBps: 0, slippageBps: 0 };
const OWNER = { timeStopMs: 60 * MIN, timeStopMultiple: 2, horizonMs: 72 * 60 * MIN, stopLoss: 0.4, profitLock: true, runnerTrail: true };
const NO_TRAILING = { ...OWNER, profitLock: false, runnerTrail: false };

function open(spend = 10, fills = NO_COSTS, venue?: { reserveBase: number | null; reserveQuoteUsd: number | null }): EngineState {
  return openPosition({ at: T0, callPrice: 1, spendUsd: spend, venue }, fills);
}

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 1: Sudden gap-downs dropping below 1.10x cost directly to deep drawdowns (0.50x, 0.10x, 0.001x)
// ---------------------------------------------------------------------------------------------------------------

test('ADV-1.1: Flash crash to 0.50x, 0.10x, and 0.001x cost on onPrint triggers post-2.5x profit floor and closes', () => {
  for (const crashMult of [0.50, 0.10, 0.001]) {
    const state = open(10, NO_COSTS);
    // Fill 2.5x rung
    const fillSales = onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, NO_TRAILING);
    assert.equal(fillSales.length, 1);
    assert.equal(fillSales[0]!.rungId, 'r2_5');
    assert.equal(state.live, state.base * 0.5);

    // Sudden flash crash print
    const crashPrice = state.avgCost * crashMult;
    const crashSales = onPrint(state, T0 + 2 * MIN, crashPrice, NO_COSTS, NO_TRAILING);

    assert.equal(crashSales.length, 1, `Crash to ${crashMult}x should produce exactly 1 sale`);
    assert.equal(crashSales[0]!.reason, 'post-2.5x profit floor', `Crash to ${crashMult}x must attribute to profit floor`);
    assert.equal(crashSales[0]!.tokens, state.base * 0.5, 'Must sell entire remaining balance');
    assert.equal(state.live, 0, 'Remaining tokens must be zero');
    assert.equal(state.closed, true, 'Position must be marked closed');
  }
});

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 2: Higher rungs filling (r4, r7, r12, r20) followed by pullback to 1.10x cost
// ---------------------------------------------------------------------------------------------------------------

test('ADV-2.1: Sequential rung progression through r2_5, r4, r7, r12, r20 and subsequent pullback to 1.10x floor', () => {
  const state = open(10, NO_COSTS);
  // Initial distribution: r2_5 = 50%, r4 = 12%, r7 = 12%, r12 = 8%, r20 = 8%, ticket = 10%

  // 1. Fill r2_5 at 2.5x
  const s2_5 = onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  assert.equal(s2_5[0]!.rungId, 'r2_5');
  assert.equal(state.live, state.base * 0.5);

  // 2. Fill r4 at 4.1x
  const s4 = onPrint(state, T0 + 5 * MIN, state.avgCost * 4.1, NO_COSTS, NO_TRAILING);
  assert.equal(s4[0]!.rungId, 'r4');
  assert.ok(Math.abs(state.live - state.base * 0.38) < 1e-9);

  // 3. Fill r7 at 7.1x
  const s7 = onPrint(state, T0 + 10 * MIN, state.avgCost * 7.1, NO_COSTS, NO_TRAILING);
  assert.equal(s7[0]!.rungId, 'r7');
  assert.ok(Math.abs(state.live - state.base * 0.26) < 1e-9);

  // 4. Fill r12 at 12.1x
  const s12 = onPrint(state, T0 + 15 * MIN, state.avgCost * 12.1, NO_COSTS, NO_TRAILING);
  assert.equal(s12[0]!.rungId, 'r12');
  assert.ok(Math.abs(state.live - state.base * 0.18) < 1e-9);

  // 5. Fill r20 at 20.1x
  const s20 = onPrint(state, T0 + 20 * MIN, state.avgCost * 20.1, NO_COSTS, NO_TRAILING);
  assert.equal(s20[0]!.rungId, 'r20');
  // Only the 10% runner ticket remains
  assert.ok(Math.abs(state.live - state.base * 0.10) < 1e-9);
  assert.equal(state.closed, false);

  // 6. Healthy consolidation above floor: 1.50x avgCost -> does not sell
  const sConsol = onPrint(state, T0 + 25 * MIN, state.avgCost * 1.50, NO_COSTS, NO_TRAILING);
  assert.equal(sConsol.length, 0);
  assert.equal(state.closed, false);

  // 7. Pullback drops to 1.10x floor -> sells the remaining 10% ticket
  const sFloor = onPrint(state, T0 + 30 * MIN, state.avgCost * 1.10, NO_COSTS, NO_TRAILING);
  assert.equal(sFloor.length, 1);
  assert.equal(sFloor[0]!.reason, 'post-2.5x profit floor');
  assert.ok(Math.abs(sFloor[0]!.tokens - state.base * 0.10) < 1e-9);
  assert.equal(state.live, 0);
  assert.equal(state.closed, true);
});

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 3: Exact price boundary at avgCost * 1.1000001 vs avgCost * 1.10 vs avgCost * 1.0999999
// ---------------------------------------------------------------------------------------------------------------

test('ADV-3.1: Exact price boundary precision on onPrint', () => {
  // Test just above boundary: avgCost * 1.1000001
  const stateAbove = open(10, NO_COSTS);
  onPrint(stateAbove, T0 + MIN, stateAbove.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  const salesAbove = onPrint(stateAbove, T0 + 2 * MIN, stateAbove.avgCost * 1.1000001, NO_COSTS, NO_TRAILING);
  assert.equal(salesAbove.length, 0, '1.1000001x must NOT trigger floor');
  assert.equal(stateAbove.closed, false);

  // Test exact boundary: avgCost * 1.1000000
  const stateExact = open(10, NO_COSTS);
  onPrint(stateExact, T0 + MIN, stateExact.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  const salesExact = onPrint(stateExact, T0 + 2 * MIN, stateExact.avgCost * 1.10, NO_COSTS, NO_TRAILING);
  assert.equal(salesExact.length, 1, 'Exact 1.10x MUST trigger floor');
  assert.equal(salesExact[0]!.reason, 'post-2.5x profit floor');
  assert.equal(stateExact.closed, true);

  // Test just below boundary: avgCost * 1.0999999
  const stateBelow = open(10, NO_COSTS);
  onPrint(stateBelow, T0 + MIN, stateBelow.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  const salesBelow = onPrint(stateBelow, T0 + 2 * MIN, stateBelow.avgCost * 1.0999999, NO_COSTS, NO_TRAILING);
  assert.equal(salesBelow.length, 1, '1.0999999x MUST trigger floor');
  assert.equal(salesBelow[0]!.reason, 'post-2.5x profit floor');
  assert.equal(stateBelow.closed, true);
});

test('ADV-3.2: Exact price boundary precision on onAssess', () => {
  // Test just above boundary on onAssess: avgCost * 1.1000001
  const stateAbove = open(10, NO_COSTS);
  onAssess(stateAbove, T0 + 15_000, 1.0, null, NO_COSTS, NO_TRAILING);
  onPrint(stateAbove, T0 + MIN, stateAbove.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  const salesAbove = onAssess(stateAbove, T0 + 2 * MIN, stateAbove.avgCost * 1.1000001, null, NO_COSTS, NO_TRAILING);
  assert.equal(salesAbove.filter(s => s.reason === 'post-2.5x profit floor').length, 0);
  assert.equal(stateAbove.closed, false);

  // Test exact boundary on onAssess: avgCost * 1.10
  const stateExact = open(10, NO_COSTS);
  onAssess(stateExact, T0 + 15_000, 1.0, null, NO_COSTS, NO_TRAILING);
  onPrint(stateExact, T0 + MIN, stateExact.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  const salesExact = onAssess(stateExact, T0 + 2 * MIN, stateExact.avgCost * 1.10, null, NO_COSTS, NO_TRAILING);
  const floorSaleExact = salesExact.find(s => s.reason === 'post-2.5x profit floor');
  assert.ok(floorSaleExact !== undefined, 'Exact 1.10x on assess MUST trigger floor');
  assert.equal(stateExact.closed, true);

  // Test just below boundary on onAssess: avgCost * 1.0999999
  const stateBelow = open(10, NO_COSTS);
  onAssess(stateBelow, T0 + 15_000, 1.0, null, NO_COSTS, NO_TRAILING);
  onPrint(stateBelow, T0 + MIN, stateBelow.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  const salesBelow = onAssess(stateBelow, T0 + 2 * MIN, stateBelow.avgCost * 1.0999999, null, NO_COSTS, NO_TRAILING);
  const floorSaleBelow = salesBelow.find(s => s.reason === 'post-2.5x profit floor');
  assert.ok(floorSaleBelow !== undefined, '1.0999999x on assess MUST trigger floor');
  assert.equal(stateBelow.closed, true);
});

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 4: Gap-down on assess tick vs print trade
// ---------------------------------------------------------------------------------------------------------------

test('ADV-4.1: Gap-down to 1.05x cost (between 1.0x cost and 1.10x floor) behaves identically on onPrint and onAssess', () => {
  // onPrint:
  const printState = open(10, NO_COSTS);
  onPrint(printState, T0 + MIN, printState.avgCost * 2.55, NO_COSTS, NO_TRAILING);
  const printSales = onPrint(printState, T0 + 2 * MIN, printState.avgCost * 1.05, NO_COSTS, NO_TRAILING);
  assert.equal(printSales.length, 1);
  assert.equal(printSales[0]!.reason, 'post-2.5x profit floor');
  assert.equal(printState.closed, true);

  // onAssess:
  const assessState = open(10, NO_COSTS);
  onAssess(assessState, T0 + 15_000, 1.0, null, NO_COSTS, NO_TRAILING);
  onPrint(assessState, T0 + MIN, assessState.avgCost * 2.55, NO_COSTS, NO_TRAILING);
  const assessSales = onAssess(assessState, T0 + 2 * MIN, assessState.avgCost * 1.05, null, NO_COSTS, NO_TRAILING);
  assert.equal(assessSales.length, 1);
  assert.equal(assessSales[0]!.reason, 'post-2.5x profit floor');
  assert.equal(assessState.closed, true);
});

test('ADV-4.2: Gap-down to 0.50x cost on onPrint vs onAssess (investigating crash interaction)', () => {
  // onPrint: directly attributes to 'post-2.5x profit floor'
  const printState = open(10, NO_COSTS);
  onPrint(printState, T0 + MIN, printState.avgCost * 2.55, NO_COSTS, NO_TRAILING);
  const printSales = onPrint(printState, T0 + 2 * MIN, printState.avgCost * 0.50, NO_COSTS, NO_TRAILING);
  assert.equal(printSales.length, 1);
  assert.equal(printSales[0]!.reason, 'post-2.5x profit floor');
  assert.equal(printState.closed, true);

  // onAssess: inspect the sale reason when spot crashes to 0.50x
  const assessState = open(10, NO_COSTS);
  onAssess(assessState, T0 + 15_000, 1.0, null, NO_COSTS, NO_TRAILING);
  onPrint(assessState, T0 + MIN, assessState.avgCost * 2.55, NO_COSTS, NO_TRAILING);
  const assessSales = onAssess(assessState, T0 + 2 * MIN, assessState.avgCost * 0.50, null, NO_COSTS, NO_TRAILING);
  assert.equal(assessSales.length, 1);
  assert.equal(assessState.closed, true);
  // Log the empirical observation of whether onAssess yields 'crash: under cost' or 'post-2.5x profit floor'
  const assessReason = assessSales[0]!.reason;
  assert.ok(assessReason === 'post-2.5x profit floor' || assessReason === 'crash: under cost', `Unexpected assess reason: ${assessReason}`);
});

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 5: Precedence over stop loss (-40%) and time stop (3h/1h)
// ---------------------------------------------------------------------------------------------------------------

test('ADV-5.1: Precedence: Flash crash through stop loss (-40%) attributes to post-2.5x profit floor on onPrint', () => {
  const state = open(10, NO_COSTS);
  // 2.5x fills
  onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, OWNER);
  assert.ok(state.rungFills.some(r => r.multiple >= 2.5));

  // Call price = 1.0. Stop loss is -40% -> price <= 0.60.
  // Flash crash print arrives at 0.55 (which is <= 1.10 avgCost AND <= 0.60 callPrice).
  const crashSales = onPrint(state, T0 + 5 * MIN, 0.55, NO_COSTS, OWNER);
  assert.equal(crashSales.length, 1);
  assert.equal(crashSales[0]!.reason, 'post-2.5x profit floor', 'Profit floor must take precedence over stop loss');
  assert.equal(state.closed, true);
});

test('ADV-5.2: Precedence: Time stop (1h / 3h) never fires if 2.5x was filled, even if held past timeStopMs', () => {
  const state = open(10, NO_COSTS);
  onAssess(state, T0 + 15_000, 1.0, null, NO_COSTS, OWNER);
  onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, OWNER);
  assert.ok(state.hit2xAt !== null, 'hit2xAt is recorded');

  // Advance time past 1 hour (60 min = timeStopMs) with price holding at 1.5x (above floor)
  const salesPastHour = onAssess(state, T0 + 65 * MIN, state.avgCost * 1.5, null, NO_COSTS, OWNER);
  assert.equal(salesPastHour.filter(s => s.reason.includes('without 2x')).length, 0, 'Time stop must never fire');
  assert.equal(state.closed, false);

  // Price later drops to 1.10x floor -> profit floor fires, NOT time stop
  const floorSales = onAssess(state, T0 + 70 * MIN, state.avgCost * 1.09, null, NO_COSTS, OWNER);
  const floorSale = floorSales.find(s => s.reason === 'post-2.5x profit floor');
  assert.ok(floorSale !== undefined, 'Profit floor must fire');
  assert.equal(state.closed, true);
});

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 6: Exemption of conviction mode and mode transitions
// ---------------------------------------------------------------------------------------------------------------

test('ADV-6.1: Conviction mode is fully exempt from post-2.5x profit floor even after crossing 3x rung', () => {
  const state = openPosition({ at: T0, callPrice: 1, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
  // Conviction ladder fills c3 rung at 3.0x
  const fillSales = onPrint(state, T0 + MIN, state.avgCost * 3.0, NO_COSTS, NO_TRAILING);
  assert.equal(fillSales.length, 1);
  assert.equal(fillSales[0]!.rungId, 'c3');
  assert.ok(state.rungFills.some(r => r.multiple >= 2.5));

  // Spot crashes to 0.50x cost: conviction tail rides, profit floor does not fire
  const printSales = onPrint(state, T0 + 10 * MIN, state.avgCost * 0.50, NO_COSTS, NO_TRAILING);
  assert.equal(printSales.filter(s => s.reason === 'post-2.5x profit floor').length, 0);
  assert.equal(state.closed, false);

  const assessSales = onAssess(state, T0 + 15 * MIN, state.avgCost * 0.50, null, NO_COSTS, NO_TRAILING);
  assert.equal(assessSales.filter(s => s.reason === 'post-2.5x profit floor').length, 0);
  assert.equal(state.closed, false);
});

test('ADV-6.2: Mode switching: normal -> conviction -> normal preserves correct profit floor gating', () => {
  const state = open(10, NO_COSTS);
  // 1. Fill 2.5x in normal mode
  onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, NO_TRAILING);
  assert.ok(state.rungFills.some(r => r.multiple >= 2.5));

  // 2. Switch to conviction mode while at 2.0x
  switchMode(state, 'conviction', state.avgCost * 2.0, T0 + 2 * MIN);
  assert.equal(state.mode, 'conviction');

  // 3. Price drops to 1.05x cost: conviction mode is active -> NO profit floor sale
  const salesInConv = onPrint(state, T0 + 5 * MIN, state.avgCost * 1.05, NO_COSTS, NO_TRAILING);
  assert.equal(salesInConv.filter(s => s.reason === 'post-2.5x profit floor').length, 0);
  assert.equal(state.closed, false);

  // 4. Switch back to normal mode while at 1.20x
  switchMode(state, 'normal', state.avgCost * 1.20, T0 + 6 * MIN);
  assert.equal(state.mode, 'normal');

  // 5. Price drops to 1.05x cost: normal mode active again -> profit floor FIRES
  const salesBackInNormal = onPrint(state, T0 + 10 * MIN, state.avgCost * 1.05, NO_COSTS, NO_TRAILING);
  assert.equal(salesBackInNormal.length, 1);
  assert.equal(salesBackInNormal[0]!.reason, 'post-2.5x profit floor');
  assert.equal(state.closed, true);
});

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 7: Pool reserve depletion & real quote caps under adversarial crash
// ---------------------------------------------------------------------------------------------------------------

test('ADV-7.1: Constant-product impact and reserveQuoteUsd cap during flash crash floor exit', () => {
  // Pool with 1,000 base tokens and only $1.00 withdrawable quote reserve
  const venue = { reserveBase: 1_000, reserveQuoteUsd: 1.0 };
  const state = open(10, FILLS, venue);

  // Fill 2.5x rung
  onPrint(state, T0 + MIN, state.avgCost * 2.5, FILLS, NO_TRAILING, venue);
  assert.ok(state.live > 0);

  // Deep crash to 0.05x cost with slippage & fee
  const crashPrice = state.avgCost * 0.05;
  const sales = onPrint(state, T0 + 2 * MIN, crashPrice, FILLS, NO_TRAILING, venue);

  assert.equal(sales.length, 1);
  assert.equal(sales[0]!.reason, 'post-2.5x profit floor');
  assert.ok(sales[0]!.grossUsd <= venue.reserveQuoteUsd + 1e-9, 'Gross USD must be capped by reserveQuoteUsd');
  assert.equal(state.live, 0);
  assert.equal(state.closed, true);
  assert.ok(Number.isFinite(state.realisedNet), 'Realised net must be a valid finite number');
  assert.ok(!Number.isNaN(state.realisedNet), 'Realised net must not be NaN');
});

// ---------------------------------------------------------------------------------------------------------------
// Challenge Vector 8: Robustness to zero, negative, or invalid prices
// ---------------------------------------------------------------------------------------------------------------

test('ADV-8.1: Zero or negative prices do not corrupt state or trigger invalid sales', () => {
  const state = open(10, NO_COSTS);
  onPrint(state, T0 + MIN, state.avgCost * 2.5, NO_COSTS, NO_TRAILING);

  // Price = 0
  assert.deepEqual(onPrint(state, T0 + 2 * MIN, 0, NO_COSTS, NO_TRAILING), []);
  assert.equal(state.closed, false);

  // Price = -5
  assert.deepEqual(onPrint(state, T0 + 3 * MIN, -5, NO_COSTS, NO_TRAILING), []);
  assert.equal(state.closed, false);

  // Price = NaN
  assert.deepEqual(onPrint(state, T0 + 4 * MIN, Number.NaN, NO_COSTS, NO_TRAILING), []);
  assert.equal(state.closed, false);

  // Still operates properly when valid price <= 1.10x arrives
  const validSale = onPrint(state, T0 + 5 * MIN, state.avgCost * 1.05, NO_COSTS, NO_TRAILING);
  assert.equal(validSale.length, 1);
  assert.equal(validSale[0]!.reason, 'post-2.5x profit floor');
  assert.equal(state.closed, true);
});
