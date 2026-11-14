import test from 'node:test';
import assert from 'node:assert/strict';
import { openPosition, onPrint, onAssess, switchMode, RULES, type EngineState, type FillModel, type OwnerRules } from '../src/engine.js';
import type { Print } from '../src/feed.js';

const T0 = Date.parse('2026-11-12T12:00:00Z');
const MIN = 60_000;
const NO_COSTS: FillModel = { feeBps: 0, slippageBps: 0 };
const OWNER: OwnerRules = {
  timeStopMs: 60 * MIN,
  timeStopMultiple: 2,
  horizonMs: 72 * 60 * MIN,
  stopLoss: 0.4,
  profitLock: true,
  runnerTrail: true,
};

function hold(state: EngineState, until: number, spot: number): ReturnType<typeof onAssess> {
  const sales = [];
  for (let at = state.lastAssessAt + RULES.assessMs; at <= until; at += RULES.assessMs) {
    sales.push(...onAssess(state, at, spot, null, NO_COSTS, OWNER));
  }
  return sales;
}

test('ADVERSARIAL: precise spot boundary - 0.92000001 vs 0.92 vs 0.9199999', () => {
  // Case A: spot = 0.92000001 (loss is slightly less than 8%, 7.999999%) -> MUST NOT CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 5 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 100 });
    assert.equal(state.netFlow, -100);
    assert.ok(state.peak < 1.15);

    const sales = hold(state, T0 + 30 * MIN, 0.92000001);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0, '0.92000001 must not trigger dead tape cut');
    assert.equal(state.closed, false, 'position must remain open');
    assert.equal(state.deadTapeDone, true, 'deadTapeDone must be one-shot true');

    // Subsequent tick drops further to 0.85 -> dead tape rule must NOT fire retrospectively
    const salesLater = hold(state, T0 + 35 * MIN, 0.85);
    assert.equal(salesLater.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
  }

  // Case B: spot = 0.92000000 (loss is exactly 8.000000%) -> MUST CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 5 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 100 });

    const sales = hold(state, T0 + 30 * MIN, 0.92);
    const deadTapeSales = sales.filter(s => s.reason === '30m dead-tape invalidation');
    assert.equal(deadTapeSales.length, 1, '0.92 exact boundary must trigger dead tape cut');
    assert.equal(state.closed, true, 'position must close');
    assert.equal(state.live, 0);
  }

  // Case C: spot = 0.91999990 (loss is 8.00001% > 8%) -> MUST CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 5 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 100 });

    const sales = hold(state, T0 + 30 * MIN, 0.9199999);
    const deadTapeSales = sales.filter(s => s.reason === '30m dead-tape invalidation');
    assert.equal(deadTapeSales.length, 1, '0.9199999 must trigger dead tape cut');
    assert.equal(state.closed, true);
  }

  // Case D: micro-cap call price scaling (e.g. 0.00004523 USD)
  {
    const callPrice = 0.00004523;
    const threshold = callPrice * 0.92;

    // Spot just above threshold
    const stateAbove = openPosition({ at: T0, callPrice, spendUsd: 10 }, NO_COSTS);
    onPrint(stateAbove, T0 + 5 * MIN, callPrice * 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 50 });
    const salesAbove = hold(stateAbove, T0 + 30 * MIN, threshold + 1e-11);
    assert.equal(salesAbove.filter(s => s.reason === '30m dead-tape invalidation').length, 0);

    // Spot exactly at threshold
    const stateExact = openPosition({ at: T0, callPrice, spendUsd: 10 }, NO_COSTS);
    onPrint(stateExact, T0 + 5 * MIN, callPrice * 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 50 });
    const salesExact = hold(stateExact, T0 + 30 * MIN, threshold);
    assert.equal(salesExact.filter(s => s.reason === '30m dead-tape invalidation').length, 1);
  }
});

test('ADVERSARIAL: peak boundary - 1.14999 vs 1.15000 vs 1.15001', () => {
  // Case A: peak = 1.14999x (strictly < 1.15) -> MUST CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 1.14999, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 200 });
    onPrint(state, T0 + 4 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 400 });
    assert.equal(state.peak, 1.14999);
    assert.ok(state.netFlow < 0);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 1, '1.14999 peak must trigger cut');
    assert.equal(state.closed, true);
  }

  // Case B: peak = 1.15000x (exactly 1.15) -> MUST NOT CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 1.15000, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 200 });
    onPrint(state, T0 + 4 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 400 });
    assert.equal(state.peak, 1.15);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0, '1.15000 peak must not trigger cut');
    assert.equal(state.closed, false);
  }

  // Case C: peak = 1.15001x (strictly > 1.15) -> MUST NOT CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 1.15001, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 200 });
    onPrint(state, T0 + 4 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 400 });
    assert.equal(state.peak, 1.15001);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0, '1.15001 peak must not trigger cut');
    assert.equal(state.closed, false);
  }

  // Case D: peak set via assess tick vs print tick
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 300 });
    // An assess tick samples spot = 1.15
    onAssess(state, T0 + 10 * MIN, 1.15, null, NO_COSTS, OWNER);
    assert.ok(state.peak >= 1.15);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0, 'peak sampled on assess must spare position');
  }
});

test('ADVERSARIAL: net flow boundary - 0 vs -0.0001 vs +0.0001 and quiet tapes', () => {
  // Case A: netFlow = 0 exactly (e.g. $500 buy, $500 sell) -> MUST NOT CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 500 });
    onPrint(state, T0 + 4 * MIN, 0.91, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });
    assert.equal(state.netFlow, 0);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0, 'netFlow = 0 must not cut');
    assert.equal(state.closed, false);
  }

  // Case B: quiet tape with zero trades post-call (netFlow = 0) -> MUST NOT CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    assert.equal(state.netFlow, 0);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0, 'zero-volume quiet tape must not cut');
    assert.equal(state.closed, false);
  }

  // Case C: netFlow = -0.0001 (slightly negative) -> MUST CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 100.0000 });
    onPrint(state, T0 + 4 * MIN, 0.91, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 100.0001 });
    assert.ok(state.netFlow < 0, `netFlow is negative: ${state.netFlow}`);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 1, 'netFlow = -0.0001 must cut');
    assert.equal(state.closed, true);
  }

  // Case D: netFlow = +0.0001 (slightly positive) -> MUST NOT CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 100.0001 });
    onPrint(state, T0 + 4 * MIN, 0.91, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 100.0000 });
    assert.ok(state.netFlow > 0, `netFlow is positive: ${state.netFlow}`);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0, 'netFlow = +0.0001 must not cut');
    assert.equal(state.closed, false);
  }

  // Case E: massive volume flows (e.g. $10,000,000 buy vs $10,000,001 sell)
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 10_000_000 });
    onPrint(state, T0 + 4 * MIN, 0.91, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 10_000_001 });
    assert.equal(state.netFlow, -1);

    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 1, 'whale flows correctly cut');
  }
});

test('ADVERSARIAL: timing boundary - 29m59s vs 30m00s vs 30m01s and one-shot execution', () => {
  // Case A: 29m59s (1,799,000 ms from T0) -> MUST NOT CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    // Seed state at T0 + 15s
    onAssess(state, T0 + 15_000, 1.0, null, NO_COSTS, OWNER);
    assert.equal(state.seeded, true);

    onPrint(state, T0 + 2 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });

    // Assess at 29m 59s
    const sales29m59 = onAssess(state, T0 + 30 * MIN - 1000, 0.90, null, NO_COSTS, OWNER);
    assert.equal(sales29m59.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
    assert.equal(state.closed, false);
    assert.equal(state.deadTapeDone, false, 'deadTapeDone must remain false before 30m');

    // 1 second later at 30m 00s -> MUST CUT
    const sales30m00 = onAssess(state, T0 + 30 * MIN, 0.90, null, NO_COSTS, OWNER);
    assert.equal(sales30m00.filter(s => s.reason === '30m dead-tape invalidation').length, 1);
    assert.equal(state.closed, true);
    assert.equal(state.deadTapeDone, true);
  }

  // Case B: position seeded at inception; first assess after 30m is at 30m01s (delayed assess) -> MUST CUT
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    // Initial assess tick seeds the state
    onAssess(state, T0 + 15_000, 1.0, null, NO_COSTS, OWNER);
    assert.equal(state.seeded, true);

    onPrint(state, T0 + 2 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });

    // Assess at 30m 01s
    const sales30m01 = onAssess(state, T0 + 30 * MIN + 1000, 0.90, null, NO_COSTS, OWNER);
    assert.equal(sales30m01.filter(s => s.reason === '30m dead-tape invalidation').length, 1);
    assert.equal(state.closed, true);
    assert.equal(state.deadTapeDone, true);
  }

  // Case C: one-shot gate strictly locks state against re-firing
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 2 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });

    // Hold through 30m with spot = 0.93 (loss is 7% < 8%, spared)
    const sales30m = hold(state, T0 + 30 * MIN, 0.93);
    assert.equal(sales30m.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
    assert.equal(state.closed, false);
    assert.equal(state.deadTapeDone, true);

    // Later at 32m, spot collapses to 0.85 -> dead tape rule must NOT fire
    const sales32m = hold(state, T0 + 32 * MIN, 0.85);
    assert.equal(sales32m.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
    assert.equal(state.closed, false);
  }
});

test('ADVERSARIAL: interaction with missing flow, empty prints, and invalid sides', () => {
  const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);

  // 1. Trade before openedAt (should be ignored for netFlow)
  onPrint(state, T0 - 1000, 0.99, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 10_000 });
  assert.equal(state.netFlow, 0, 'trades before openedAt must not affect netFlow');

  // 2. Print with undefined flow
  onPrint(state, T0 + 1 * MIN, 0.98, NO_COSTS, OWNER);
  assert.equal(state.netFlow, 0);

  // 3. Print with quoteUsd === 0 or negative
  onPrint(state, T0 + 2 * MIN, 0.97, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: 0 });
  onPrint(state, T0 + 3 * MIN, 0.96, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: -50 });
  assert.equal(state.netFlow, 0);

  // 4. Print with quoteUsd === null or undefined
  onPrint(state, T0 + 4 * MIN, 0.95, NO_COSTS, OWNER, undefined, { side: 1, quoteUsd: null });
  onPrint(state, T0 + 5 * MIN, 0.94, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: undefined });
  assert.equal(state.netFlow, 0);

  // 5. Print with side === 0 or unknown
  onPrint(state, T0 + 6 * MIN, 0.93, NO_COSTS, OWNER, undefined, { side: 0, quoteUsd: 500 });
  onPrint(state, T0 + 7 * MIN, 0.92, NO_COSTS, OWNER, undefined, { side: 99, quoteUsd: 500 });
  assert.equal(state.netFlow, 0);

  // 6. Legitimate negative trade -> netFlow updates cleanly
  onPrint(state, T0 + 8 * MIN, 0.91, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 150 });
  assert.equal(state.netFlow, -150);

  // Verify at 30m invalidation succeeds cleanly without NaN contamination
  const sales = hold(state, T0 + 30 * MIN, 0.90);
  assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 1);
  assert.equal(state.closed, true);
});

test('ADVERSARIAL: mode switching and cross-rule interactions', () => {
  // 1. Conviction play: completely exempt at 30m
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
    onPrint(state, T0 + 5 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });
    const sales = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
    assert.equal(state.closed, false);
  }

  // 2. Normal switched to conviction at 25m: exempt at 30m
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10, mode: 'normal' }, NO_COSTS);
    onPrint(state, T0 + 5 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });
    hold(state, T0 + 24 * MIN, 0.90);

    // Switch to conviction at 25m
    switchMode(state, 'conviction', 0.90, T0 + 25 * MIN);
    assert.equal(state.mode, 'conviction');

    // Run past 30m
    const sales30m = hold(state, T0 + 30 * MIN, 0.90);
    assert.equal(sales30m.filter(s => s.reason === '30m dead-tape invalidation').length, 0);
    assert.equal(state.closed, false);
  }

  // 3. Conviction switched back to normal at 35m: evaluated upon return to normal
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10, mode: 'conviction' }, NO_COSTS);
    onPrint(state, T0 + 5 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });
    hold(state, T0 + 34 * MIN, 0.90);
    assert.equal(state.deadTapeDone, false);

    // Owner switches back to normal at 35m
    switchMode(state, 'normal', 0.90, T0 + 35 * MIN);
    assert.equal(state.mode, 'normal');

    // Assess tick at 35m triggers dead tape rule
    const sales = onAssess(state, T0 + 35 * MIN, 0.90, null, NO_COSTS, OWNER);
    assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 1);
    assert.equal(state.closed, true);
    assert.equal(state.deadTapeDone, true);
  }

  // 4. Stop loss precedence: crash to -40% at 20m closes position before 30m
  {
    const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
    onPrint(state, T0 + 5 * MIN, 0.90, NO_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });

    // Print drops to 0.59 at 20m (callPrice = 1.0, stopLoss = 0.40 -> stop at 0.60)
    const slSales = onPrint(state, T0 + 20 * MIN, 0.59, NO_COSTS, OWNER);
    assert.equal(slSales.length, 1);
    assert.equal(slSales[0]!.reason, 'stop loss -40%');
    assert.equal(state.closed, true);

    // Assess at 30m must be a no-op since position is already closed
    const sales30m = hold(state, T0 + 30 * MIN, 0.50);
    assert.equal(sales30m.length, 0);
  }
});

test('ADVERSARIAL: fee, slippage, and realised proceeds on 30m dead-tape exit', () => {
  const FILLS_WITH_COSTS: FillModel = { feeBps: 100, slippageBps: 100 }; // 1% fee, 1% slippage
  const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 100 }, FILLS_WITH_COSTS);
  hold(state, T0 + 15_000, 1.0);

  onPrint(state, T0 + 5 * MIN, 0.90, FILLS_WITH_COSTS, OWNER, undefined, { side: -1, quoteUsd: 500 });
  const liveBefore = state.live;
  assert.ok(liveBefore > 0);

  // Spot is 0.90 at 30m
  const sales = onAssess(state, T0 + 30 * MIN, 0.90, null, FILLS_WITH_COSTS, OWNER);
  const exitSale = sales.find(s => s.reason === '30m dead-tape invalidation');
  assert.ok(exitSale !== undefined, 'exit sale generated');

  // Check economics:
  assert.equal(exitSale!.tokens, liveBefore);
  // Slippage is 1%, so fill price = 0.90 * (1 - 0.01) = 0.891
  assert.ok(Math.abs(exitSale!.price - 0.891) < 1e-6);
  // Gross = tokens * fill price
  assert.ok(Math.abs(exitSale!.grossUsd - (liveBefore * 0.891)) < 1e-6);
  // Fee = gross * 1%
  assert.ok(Math.abs(exitSale!.feeUsd - (exitSale!.grossUsd * 0.01)) < 1e-6);
  // Net = gross - fee
  assert.ok(Math.abs(exitSale!.netUsd - (exitSale!.grossUsd - exitSale!.feeUsd)) < 1e-6);
  assert.equal(state.closed, true);
  assert.equal(state.live, 0);
  assert.ok(state.realisedNet > 0);

  // After position is closed, any further prints or assesses MUST be strict no-ops
  const laterPrint = onPrint(state, T0 + 31 * MIN, 2.0, FILLS_WITH_COSTS, OWNER);
  assert.equal(laterPrint.length, 0);
  const laterAssess = onAssess(state, T0 + 32 * MIN, 2.0, null, FILLS_WITH_COSTS, OWNER);
  assert.equal(laterAssess.length, 0);
});

test('ADVERSARIAL: main.ts print flow extraction pipeline integration', () => {
  const state = openPosition({ at: T0, callPrice: 1.0, spendUsd: 10 }, NO_COSTS);
  hold(state, T0 + 15_000, 1.0);

  // Simulate tape prints processed as in main.ts lines 265-268:
  const prints: Print[] = [
    { at: T0 + 1 * MIN, sig: 'sig1', price: 0.98, source: 'tape', side: 1, quoteUsd: 250, reserveBase: null, reserveQuoteUsd: null },
    { at: T0 + 2 * MIN, sig: 'sig2', price: 0.95, source: 'tape', side: -1, quoteUsd: 600, reserveBase: null, reserveQuoteUsd: null },
    // Missing quoteUsd (null) -> must not poison netFlow
    { at: T0 + 3 * MIN, sig: 'sig3', price: 0.93, source: 'tape', side: 1, quoteUsd: null, reserveBase: null, reserveQuoteUsd: null },
    // Dex fallback print -> no side / quoteUsd
    { at: T0 + 4 * MIN, sig: 'dex:1', price: 0.91, source: 'dex', reserveBase: null, reserveQuoteUsd: null },
  ];

  for (const print of prints) {
    const flow = print.side !== undefined && print.quoteUsd !== undefined && print.quoteUsd !== null
      ? { side: print.side, quoteUsd: print.quoteUsd }
      : undefined;
    onPrint(state, print.at, print.price, NO_COSTS, OWNER, undefined, flow);
  }

  // Net flow should be 250 - 600 = -350
  assert.equal(state.netFlow, -350);
  assert.equal(state.peak, 1.0);

  // Evaluate at 30m
  const sales = onAssess(state, T0 + 30 * MIN, 0.90, null, NO_COSTS, OWNER);
  assert.equal(sales.filter(s => s.reason === '30m dead-tape invalidation').length, 1);
  assert.equal(state.closed, true);
});

