import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import {
  effectiveProfile,
  onAssess,
  onPrint,
  openPosition,
  type FillModel,
  type OwnerRules,
  type Venue,
} from '../src/engine.js';
import { isSweetSpotCall, KintsugiReader, type SweetSpotRule } from '../src/feed.js';
import { bagFigures, positionCard } from '../src/screens.js';
import { evTierMultiplier, sizeCall, type SizingRule } from '../src/sizing.js';

const FILLS: FillModel = { feeBps: 100, slippageBps: 100 };
const INFINITE_VENUE: Venue = { reserveBase: null, reserveQuoteUsd: null };

const BASE_OWNER: OwnerRules = {
  timeStopMs: 180 * 60_000,
  timeStopMultiple: 2,
  stopLoss: 0.4,
  horizonMs: 72 * 3600_000,
  profitLock: false,
  runnerTrail: false,
};

test('fixed 1.9x partial cost-derisk rung locks profit on LUCKY (2.46x) and Froggy (2.05x) instead of -40% SL', () => {
  const t0 = 1_700_000_000_000;
  const callPrice = 0.00001;
  const earlyRung = { multiple: 1.9, shareBps: 4_000 };

  for (const peakMult of [2.05, 2.46]) {
    const state = openPosition(
      { at: t0, callPrice, spendUsd: 500, venue: INFINITE_VENUE, earlyRung },
      FILLS,
    );
    const prof = effectiveProfile(state);
    assert.equal(prof.rungs[0]!.id, 'r1_9');
    assert.equal(prof.rungs[0]!.multiple, 1.9);
    assert.equal(prof.rungs[1]!.id, 'r2_5');

    // Verify initial resting allocation: 40% at 1.9x, 19.6% at 2.5x (0.40*1.9 + 0.196*2.5 = 1.25x cost)
    const r19 = state.resting.find(r => r.id === 'r1_9');
    const r25 = state.resting.find(r => r.id === 'r2_5');
    assert.ok(r19 && r25);
    assert.ok(Math.abs(r19.tokens / state.base - 0.4) < 1e-6);
    assert.ok(Math.abs(r25.tokens / state.base - 0.196) < 1e-6);

    // Move past first resting tick (15s) and print peakMult (below 2.5x)
    const peakAt = t0 + 30_000;
    const peakSales = onPrint(state, peakAt, state.avgCost * peakMult, FILLS, BASE_OWNER);
    assert.equal(peakSales.length, 1);
    assert.equal(peakSales[0]!.rungId, 'r1_9');
    assert.ok(Math.abs(state.live / state.base - 0.6) < 1e-6);

    // Post-2.5x profit floor must NOT trigger yet since r2_5 never filled
    const midSales = onPrint(state, peakAt + 20_000, state.avgCost * 1.05, FILLS, BASE_OWNER);
    assert.equal(midSales.length, 0);

    // Now simulate full round-trip crash to -40% stop loss (0.60 * callPrice)
    const slSales = onPrint(state, peakAt + 60_000, callPrice * 0.59, FILLS, BASE_OWNER);
    assert.equal(slSales.length, 1);
    assert.equal(state.closed, true);

    // Net PnL is POSITIVE (saved from -40% loss -> net profit!)
    assert.ok(
      state.realisedNet > state.costUsd,
      `Expected net profit for peak ${peakMult}x, got realised=${state.realisedNet.toFixed(2)} vs cost=${state.costUsd}`,
    );
  }
});

test('r1_9 + r2_5 combined recover 1.25x cost and still arm post-2.5x 1.10x profit floor', () => {
  const t0 = 1_700_000_000_000;
  const callPrice = 0.00001;
  const state = openPosition(
    { at: t0, callPrice, spendUsd: 500, venue: INFINITE_VENUE, earlyRung: { multiple: 1.9, shareBps: 4_000 } },
    FILLS,
  );

  // Fill r1_9 cleanly at 1.9x
  const s1 = onPrint(state, t0 + 30_000, state.avgCost * 1.9, FILLS, BASE_OWNER);
  assert.equal(s1.length, 1);
  assert.equal(s1[0]!.rungId, 'r1_9');

  // Re-plan after fill (+20s) and verify r2_5 remains sized at 19.6% (no double-counting owed cost)
  onAssess(state, t0 + 60_000, state.avgCost * 2.1, null, FILLS, BASE_OWNER);
  const r25After = state.resting.find(r => r.id === 'r2_5' && r.leaveAt === null);
  assert.ok(r25After);
  assert.ok(Math.abs(r25After.tokens / state.base - 0.196) < 1e-4);

  // Fill r2_5 at 2.5x -> ~40.4% of bag remains riding and post-2.5x profit floor is now armed
  const s2 = onPrint(state, t0 + 90_000, state.avgCost * 2.5, FILLS, BASE_OWNER);
  assert.equal(s2.length, 1);
  assert.equal(s2[0]!.rungId, 'r2_5');
  assert.ok(Math.abs(state.live / state.base - 0.404) < 1e-3);

  // Drop to 1.10x avgCost -> post-2.5x profit floor closes remaining 40.4%
  const s3 = onPrint(state, t0 + 120_000, state.avgCost * 1.09, FILLS, BASE_OWNER);
  assert.equal(s3.length, 1);
  assert.equal(s3[0]!.reason, 'post-2.5x profit floor');
  assert.equal(state.closed, true);
  assert.ok(state.realisedNet > state.costUsd * 1.6);
});

test('15m DOA invalidation cuts bleeder at +15m with peak < 1.08x and preserves tokens peaking >= 1.08x', () => {
  const t0 = 1_700_000_000_000;
  const callPrice = 0.00001;
  const doaOwner: OwnerRules = {
    ...BASE_OWNER,
    doaMinutes: 15,
    doaMaxPeakMult: 1.08,
  };

  // Bleeder: peak 1.05x (< 1.08x), negative netFlow, spot 0.90x (<= 0.92x)
  const bleeder = openPosition({ at: t0, callPrice, spendUsd: 500, venue: INFINITE_VENUE }, FILLS);
  onAssess(bleeder, t0 + 15_000, callPrice * 1.05, null, FILLS, doaOwner); // seeds peak = 1.05x
  onPrint(bleeder, t0 + 60_000, callPrice * 0.90, FILLS, doaOwner, INFINITE_VENUE, { side: -1, quoteUsd: 250 });

  // At 14m59s: NOT cut yet
  const before = onAssess(bleeder, t0 + 15 * 60_000 - 1_000, callPrice * 0.90, null, FILLS, doaOwner);
  assert.equal(before.length, 0);
  assert.equal(bleeder.closed, false);

  // At 15m00s: cut with '15m dead-tape invalidation'
  const at15m = onAssess(bleeder, t0 + 15 * 60_000, callPrice * 0.90, null, FILLS, doaOwner);
  assert.equal(at15m.length, 1);
  assert.equal(at15m[0]!.reason, '15m dead-tape invalidation');
  assert.equal(bleeder.closed, true);

  // Token with peak 1.09x (>= 1.08x): NOT cut at 15m
  const alive = openPosition({ at: t0, callPrice, spendUsd: 500, venue: INFINITE_VENUE }, FILLS);
  onAssess(alive, t0 + 15_000, callPrice * 1.09, null, FILLS, doaOwner);
  onPrint(alive, t0 + 60_000, callPrice * 0.90, FILLS, doaOwner, INFINITE_VENUE, { side: -1, quoteUsd: 250 });
  const at15mAlive = onAssess(alive, t0 + 15 * 60_000, callPrice * 0.90, null, FILLS, doaOwner);
  assert.equal(at15mAlive.length, 0);
  assert.equal(alive.closed, false);
});

test('3h green-flow time-stop grace extends +90m one-shot and saves grinding winner reaching 2x', () => {
  const t0 = 1_700_000_000_000;
  const callPrice = 0.00001;
  const extOwner: OwnerRules = {
    ...BASE_OWNER,
    timeStopExtendMinGainPct: 20,
  };

  // Grinding winner: +25% with positive netFlow at 3h -> extended +90m, then hits 2.05x at 3h30m
  const grinder = openPosition({ at: t0, callPrice, spendUsd: 500, venue: INFINITE_VENUE }, FILLS);
  onAssess(grinder, t0 + 15_000, callPrice * 1.25, null, FILLS, extOwner);
  onPrint(grinder, t0 + 120 * 60_000, callPrice * 1.25, FILLS, extOwner, INFINITE_VENUE, { side: 1, quoteUsd: 400 });

  const at3h = onAssess(grinder, t0 + 180 * 60_000, callPrice * 1.25, null, FILLS, extOwner);
  assert.equal(at3h.length, 0);
  assert.equal(grinder.closed, false);
  assert.equal(grinder.timeStopExtended, true);

  // Hits 2.05x during the +90m grace window -> marks hit2xAt and survives past 4h30m!
  onPrint(grinder, t0 + 210 * 60_000, callPrice * 2.05, FILLS, extOwner);
  assert.ok(grinder.hit2xAt !== null);
  const at4h30m = onAssess(grinder, t0 + 270 * 60_000, callPrice * 1.8, null, FILLS, extOwner);
  assert.equal(at4h30m.length, 0);
  assert.equal(grinder.closed, false);

  // Extended grinder that NEVER hits 2x closes at 4h30m (one-shot extension only!)
  const staller = openPosition({ at: t0, callPrice, spendUsd: 500, venue: INFINITE_VENUE }, FILLS);
  onAssess(staller, t0 + 15_000, callPrice * 1.30, null, FILLS, extOwner);
  onPrint(staller, t0 + 120 * 60_000, callPrice * 1.30, FILLS, extOwner, INFINITE_VENUE, { side: 1, quoteUsd: 300 });
  onAssess(staller, t0 + 180 * 60_000, callPrice * 1.30, null, FILLS, extOwner);
  assert.equal(staller.timeStopExtended, true);
  assert.equal(staller.closed, false);
  const closeAt270m = onAssess(staller, t0 + 270 * 60_000, callPrice * 1.30, null, FILLS, extOwner);
  assert.equal(closeAt270m.length, 1);
  assert.equal(staller.closed, true);
});

test('evTierMultiplier downweights coiled and mid-cap revivals while keeping 1.0x on sub-$9k revivals', () => {
  assert.equal(evTierMultiplier({ setupType: 'revival', entryMcap: 6_500 }), 1.0);
  assert.equal(evTierMultiplier({ setupType: 'revival', entryMcap: 9_000 }), 1.0);
  assert.equal(evTierMultiplier({ setupType: 'revival', entryMcap: 12_000 }), 0.5);
  assert.equal(evTierMultiplier({ setupType: 'revival', entryMcap: 14_500 }), 0.5);
  assert.equal(evTierMultiplier({ setupType: 'revival', entryMcap: 18_000 }), 0.35);
  assert.equal(evTierMultiplier({ setupType: 'coiled_breakout', entryMcap: 20_000 }), 0.4);
  assert.equal(evTierMultiplier({ setupType: 'coiled_breakout', entryMcap: 7_500 }), 0.4);

  const baseRule: SizingRule = { callUsd: 500, supplyPct: 2.5, maxSupplyPct: 2.5, cashGate: true };
  const coiledRule: SizingRule = {
    ...baseRule,
    callUsd: Math.round(baseRule.callUsd * evTierMultiplier({ setupType: 'coiled_breakout', entryMcap: 20_000 }) * 100) / 100,
  };
  const coiledSize = sizeCall({ callPrice: 0.00002, supply: 1_000_000_000 }, INFINITE_VENUE, 20_000, coiledRule, FILLS);
  assert.equal(coiledSize.skip, null);
  assert.equal(coiledSize.spendUsd, 200);
});

test('isSweetSpotCall allows monotonic 81+ scores for v7.0+ while preserving <=80.9 cap on v2-v6.8 rows', () => {
  const legacyRule: SweetSpotRule = {
    organicOnly: true,
    includeCoiled: true,
    includeStealth: false,
    minScore: 64.0,
    maxScore: 80.9,
  };
  // Legacy v6.8 row > 80.9 stays blocked
  assert.equal(
    isSweetSpotCall({ catalystEcho: false, totalScore: 84.5, setupType: 'revival', scoreVersion: 'v6.8' }, legacyRule),
    false,
  );
  // v7.0+ row > 80.9 passes monotonically without clipping at 80.9!
  assert.equal(
    isSweetSpotCall({ catalystEcho: false, totalScore: 88.2, setupType: 'revival', scoreVersion: 'v7.0' }, legacyRule),
    true,
  );
  // v7.0+ row below minScore still blocked
  assert.equal(
    isSweetSpotCall({ catalystEcho: false, totalScore: 63.9, setupType: 'revival', scoreVersion: 'v7.0' }, legacyRule),
    false,
  );
  // v7.0+ row with legacy totalScore < 64.0 but boosted qualityScore >= 64.0 MUST PASS!
  assert.equal(
    isSweetSpotCall(
      { catalystEcho: false, totalScore: 60.5, qualityScore: 71.2, setupType: 'revival', scoreVersion: 'v7.0' },
      legacyRule,
    ),
    true,
  );
});

test('KintsugiReader loads quality_score for v7.0 rows and positionCard displays effective 1.9x-20x ladder span', () => {
  const path = join(mkdtempSync(join(tmpdir(), 'kintsugi-v7-quality-')), 'kintsugi.sqlite');
  const db = new DatabaseSync(path);
  db.exec(`
    CREATE TABLE alert_call_log (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      mint TEXT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      alerted_at REAL NOT NULL,
      score_version TEXT NOT NULL DEFAULT 'v7.0',
      total_score REAL NOT NULL,
      quality_score REAL,
      conviction_label TEXT NOT NULL DEFAULT '',
      mcap_usd REAL NOT NULL,
      usd_price REAL,
      liquidity_usd REAL,
      catalyst_echo INTEGER NOT NULL DEFAULT 0,
      dispatched INTEGER NOT NULL DEFAULT 1,
      setup_type TEXT NOT NULL DEFAULT 'revival',
      source_tag TEXT NOT NULL DEFAULT 'birdeye_screener:volume_5m_usd',
      chain TEXT NOT NULL DEFAULT 'solana'
    );
    INSERT INTO alert_call_log (mint, symbol, name, alerted_at, score_version, total_score, quality_score, conviction_label, mcap_usd, usd_price, liquidity_usd, catalyst_echo, dispatched, setup_type)
    VALUES ('V7QualMint111111111111111111111111111111111', 'ALPHA', 'Alpha Gem', 1795570000.0, 'v7.0', 60.5, 72.4, 'STRONG ORGANIC REVIVAL', 6800.0, 0.0000068, 4500.0, 0, 1, 'revival');
  `);
  db.close();

  const reader = new KintsugiReader(path);
  const calls = reader.callsAfter(0);
  reader.close();
  assert.equal(calls.length, 1);
  assert.equal(calls[0]!.qualityScore, 72.4);
  assert.equal(
    isSweetSpotCall(calls[0]!, { organicOnly: true, includeCoiled: true, minScore: 64.0, maxScore: 80.9 }),
    true,
  );

  // Verify positionCard displays `1.9×–20×` instead of hardcoded `2.5×–20×` when earlyRung is active
  const state = openPosition(
    { at: 1_700_000_000_000, callPrice: 0.00001, spendUsd: 500, venue: INFINITE_VENUE, earlyRung: { multiple: 1.9, shareBps: 4_000 } },
    FILLS,
  );
  const view = positionCard({
    epoch: 'abc123',
    id: 1,
    symbol: 'ALPHA',
    name: 'Alpha Gem',
    mint: 'V7QualMint111111111111111111111111111111111',
    state,
    supply: 1_000_000_000,
    entryMcap: 10_000,
    lastPrice: 0.00001,
    figures: bagFigures(state, 490, 100),
    solUsd: 150,
    liquidityUsd: 4_500,
    owner: { timeStopMultiple: 2, timeStopMinutes: 180, stopLossPct: 40, profitLock: false, runnerTrail: false },
    pendingMode: null,
    closeReason: null,
    lane: 'strong organic',
  });
  assert.ok(view.text.includes('Normal · 1.9×–20×'), `Expected 1.9×–20× span in card, got:\n${view.text}`);
});
