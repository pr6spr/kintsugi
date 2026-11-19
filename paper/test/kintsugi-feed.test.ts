import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { markValue, onAssess, onPrint, openPosition, RULES } from '../src/engine.js';
import { dexSamples, estimateVenue, incrementalFlow, isConstantProduct, isMeteoraDex, isSweetSpotCall, KintsugiReader, type SweetSpotRule } from '../src/feed.js';
import { laneOf } from '../src/lane.js';
import { boughtText } from '../src/screens.js';
import { openSize, sizeCall, type SizingRule } from '../src/sizing.js';

const SWEET_SPOT: SweetSpotRule = { organicOnly: true, minScore: 64.0, maxScore: 80.9 };
const KINTSUGI_SIZING: SizingRule = { callUsd: 0, supplyPct: 2.5, cashGate: true };
const FILLS = { feeBps: 100, slippageBps: 100 };
const OWNER = {
  timeStopMs: 180 * 60_000,
  timeStopMultiple: 2,
  horizonMs: 72 * 3_600_000,
  stopLoss: 0.4,
  profitLock: false,
  runnerTrail: false,
};

test('sweet-spot gate trades ONLY 64.0-80.9 Organic calls and rejects Catalyst or 81+ blowoffs', () => {
  // Exact quoted sweet-spot winners from Kintsugi audit:
  const accepted = [
    { symbol: 'BOND', totalScore: 64.0, catalystEcho: false },
    { symbol: 'Poly', totalScore: 67.1, catalystEcho: false },
    { symbol: 'CYBERWAR', totalScore: 67.5, catalystEcho: false },
    { symbol: 'DOGCOIN', totalScore: 69.0, catalystEcho: false },
    { symbol: 'Theo', totalScore: 72.3, catalystEcho: false },
    { symbol: 'PREDICTOOR', totalScore: 73.4, catalystEcho: false },
    { symbol: 'TLM', totalScore: 79.6, catalystEcho: false },
    { symbol: 'Bluehaven', totalScore: 80.3, catalystEcho: false },
    { symbol: 'Tired', totalScore: 80.7, catalystEcho: false },
    { symbol: 'YOUNGIN$', totalScore: 80.9, catalystEcho: false },
  ];
  for (const call of accepted) {
    assert.equal(isSweetSpotCall(call, SWEET_SPOT), true, `${call.symbol} (${call.totalScore}) must pass`);
  }

  // Catalyst calls (even inside 64-80) and 81+ Organic blowoffs must be rejected:
  const rejected = [
    { symbol: 'Bubblegum', totalScore: 64.0, catalystEcho: true },
    { symbol: 'Fine', totalScore: 75.9, catalystEcho: true },
    { symbol: 'Shoe', totalScore: 77.3, catalystEcho: true },
    { symbol: 'LowOrg', totalScore: 63.9, catalystEcho: false },
    { symbol: 'EdgeHigh', totalScore: 81.0, catalystEcho: false },
    { symbol: 'DELCAB', totalScore: 82.1, catalystEcho: false },
    { symbol: 'GROKBIT', totalScore: 82.9, catalystEcho: false },
    { symbol: 'HULKED', totalScore: 83.2, catalystEcho: false },
    { symbol: 'ODDME', totalScore: 86.4, catalystEcho: false },
  ];
  for (const call of rejected) {
    assert.equal(isSweetSpotCall(call, SWEET_SPOT), false, `${call.symbol} (${call.totalScore}, cat=${call.catalystEcho}) must be rejected`);
  }
});

test('KintsugiReader reads only dispatched=1 rows from alert_call_log and derives exact supply', () => {
  const path = join(mkdtempSync(join(tmpdir(), 'kintsugi-paper-')), 'kintsugi.sqlite');
  const db = new DatabaseSync(path);
  db.exec(`
    CREATE TABLE alert_call_log (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      mint TEXT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      alerted_at REAL NOT NULL,
      total_score REAL NOT NULL,
      conviction_label TEXT NOT NULL DEFAULT '',
      mcap_usd REAL NOT NULL,
      usd_price REAL,
      liquidity_usd REAL,
      catalyst_echo INTEGER NOT NULL DEFAULT 0,
      dispatched INTEGER NOT NULL DEFAULT 1
    );
    INSERT INTO alert_call_log (mint, symbol, name, alerted_at, total_score, conviction_label, mcap_usd, usd_price, liquidity_usd, catalyst_echo, dispatched) VALUES
      ('DogMintpump', 'DOGCOIN', 'Dogcoin', 1794600000.5, 69.0, 'STRONG ORGANIC REVIVAL', 8899.692134, 8.899692134e-6, 4598.83, 0, 1),
      ('SuppMintpump', 'SUPP', 'Suppressed', 1794600010.0, 72.0, 'HIGH CONVICTION REVIVAL', 7000.0, 7e-6, 3000.0, 0, 0),
      ('TlmMintpump', 'TLM', 'TLM', 1794600020.0, 79.6, 'HIGH CONVICTION REVIVAL', 5376.386444, 5.682252641e-6, 1445.49, 0, 1),
      ('CatMintpump', 'Fine', 'This Is Fine', 1794600030.0, 75.9, 'HIGH CONVICTION CATALYST', 16343.68, 1.782708e-5, 20478.88, 1, 1);
  `);
  db.close();

  const reader = new KintsugiReader(path);
  assert.equal(reader.maxAlertId(), 4);
  const calls = reader.callsAfter(0);
  // Suppressed row (id=2, dispatched=0) is never surfaced:
  assert.deepEqual(calls.map(c => c.alertId), [1, 3, 4]);
  assert.equal(calls[0]!.at, 1794600000500);
  assert.ok(Math.abs(calls[0]!.supply! - 1_000_000_000) < 1, `DOGCOIN 1B supply: ${calls[0]!.supply}`);
  assert.ok(Math.abs(calls[1]!.supply! - 946_171_663) < 10, `TLM burned supply: ${calls[1]!.supply}`);
  assert.equal(laneOf(calls[0]!.convictionLabel, calls[0]!.totalScore), 'strong organic');
  assert.equal(laneOf(calls[1]!.convictionLabel, calls[1]!.totalScore), 'high conviction');

  const sweetCalls = calls.filter(c => isSweetSpotCall(c, SWEET_SPOT));
  assert.deepEqual(sweetCalls.map(c => c.symbol), ['DOGCOIN', 'TLM']);
  reader.close();
});

test('Kintsugi Paper skips COILED BREAKOUT and STEALTH ACCUMULATION calls by default (PAPER_INCLUDE_COILED=0, PAPER_INCLUDE_STEALTH=0) and maps them cleanly when enabled', () => {
  const path = join(mkdtempSync(join(tmpdir(), 'kintsugi-coiled-paper-')), 'kintsugi.sqlite');
  const db = new DatabaseSync(path);
  db.exec(`
    CREATE TABLE alert_call_log (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      mint TEXT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      alerted_at REAL NOT NULL,
      total_score REAL NOT NULL,
      conviction_label TEXT NOT NULL DEFAULT '',
      mcap_usd REAL NOT NULL,
      usd_price REAL,
      liquidity_usd REAL,
      catalyst_echo INTEGER NOT NULL DEFAULT 0,
      dispatched INTEGER NOT NULL DEFAULT 1,
      setup_type TEXT NOT NULL DEFAULT 'revival'
    );
    INSERT INTO alert_call_log (mint, symbol, name, alerted_at, total_score, conviction_label, mcap_usd, usd_price, liquidity_usd, catalyst_echo, dispatched, setup_type) VALUES
      ('RevMintpump', 'REV', 'Revival Coin', 1794600100.0, 71.2, 'HIGH CONVICTION REVIVAL', 9200.0, 9.2e-6, 4800.0, 0, 1, 'revival'),
      ('Coiled165kMint', 'KINTSU', 'Kintsugi Gold', 1794600200.0, 74.5, 'COILED BREAKOUT', 165000.0, 0.000165, 32400.0, 0, 1, 'coiled_breakout'),
      ('Stealth24kMint', 'QUIET', 'Quiet Floor', 1794600300.0, 72.4, 'STEALTH ACCUMULATION', 24000.0, 0.000024, 6800.0, 0, 1, 'stealth_accum');
  `);
  db.close();

  const reader = new KintsugiReader(path);
  const calls = reader.callsAfter(0);
  assert.equal(calls.length, 3);
  assert.equal(calls[1]!.setupType, 'coiled_breakout');
  assert.equal(laneOf(calls[1]!.convictionLabel, calls[1]!.totalScore), 'coiled breakout');
  assert.equal(calls[2]!.setupType, 'stealth_accum');
  assert.equal(laneOf(calls[2]!.convictionLabel, calls[2]!.totalScore), 'stealth accumulation');

  // Default PAPER_INCLUDE_COILED=0 & PAPER_INCLUDE_STEALTH=0 skips both accumulation lanes:
  const defaultFiltered = calls.filter(c => isSweetSpotCall(c, SWEET_SPOT));
  assert.deepEqual(defaultFiltered.map(c => c.symbol), ['REV']);

  // Opt-in PAPER_INCLUDE_COILED=1 includes Coiled while keeping Stealth isolated:
  const coiledFiltered = calls.filter(c => isSweetSpotCall(c, { ...SWEET_SPOT, includeCoiled: true }));
  assert.deepEqual(coiledFiltered.map(c => c.symbol), ['REV', 'KINTSU']);

  // Opt-in PAPER_INCLUDE_STEALTH=1 includes Stealth cleanly (including 81-84.9 high-conviction Stealth scores and copycat-matched Stealth/Coiled setups):
  const v6Rule: SweetSpotRule = { organicOnly: true, includeCoiled: true, includeStealth: true, minScore: 64.0, maxScore: 84.9 };
  const stealthFiltered = calls.filter(c => isSweetSpotCall(c, { ...SWEET_SPOT, includeStealth: true }));
  assert.deepEqual(stealthFiltered.map(c => c.symbol), ['REV', 'QUIET']);
  assert.equal(isSweetSpotCall({ totalScore: 83.4, catalystEcho: true, setupType: 'stealth_accum', convictionLabel: 'STEALTH ACCUMULATION' }, v6Rule), true);
  assert.equal(isSweetSpotCall({ totalScore: 74.2, catalystEcho: true, setupType: 'coiled_breakout', convictionLabel: 'COILED BREAKOUT' }, v6Rule), true);
  assert.equal(isSweetSpotCall({ totalScore: 74.2, catalystEcho: true, setupType: 'revival', convictionLabel: 'HIGH CONVICTION CATALYST' }, v6Rule), false);
  assert.equal(isSweetSpotCall({ totalScore: 82.5, catalystEcho: false, setupType: 'revival', convictionLabel: 'HIGH CONVICTION REVIVAL' }, v6Rule), false);
  reader.close();
});

test('v6.0 $20,000 cash-gated $500 ticket trades both Stealth Accumulation and Coiled Breakout upgrade independently on the same mint', () => {
  const V6_RULE: SweetSpotRule = { organicOnly: true, includeCoiled: true, includeStealth: true, minScore: 64.0, maxScore: 84.9 };
  const V6_SIZING: SizingRule = { callUsd: 500, supplyPct: 2.5, cashGate: true };
  let cash = 20_000;

  const stealthCall = { alertId: 3101, callPrice: 0.000024, supply: 1_000_000_000, totalScore: 82.1, catalystEcho: true, setupType: 'stealth_accum', convictionLabel: 'STEALTH ACCUMULATION' };
  const coiledCall = { alertId: 3102, callPrice: 0.000032, supply: 1_000_000_000, totalScore: 73.8, catalystEcho: true, setupType: 'coiled_breakout', convictionLabel: 'COILED BREAKOUT' };

  assert.equal(isSweetSpotCall(stealthCall, V6_RULE), true);
  assert.equal(isSweetSpotCall(coiledCall, V6_RULE), true);

  const venueStealth = estimateVenue({ priceUsd: stealthCall.callPrice, liquidityUsd: 7_200, dexId: 'pumpswap', mint: 'QuietMint', mcapUsd: 24_000, solUsd: 80 });
  const sz1 = sizeCall(stealthCall, venueStealth, cash, V6_SIZING, FILLS);
  assert.equal(sz1.skip, null);
  assert.equal(sz1.by, 'ticket');
  assert.equal(sz1.spendUsd, 500);
  cash -= sz1.spendUsd;

  const venueCoiled = estimateVenue({ priceUsd: coiledCall.callPrice, liquidityUsd: 9_600, dexId: 'pumpswap', mint: 'QuietMint', mcapUsd: 32_000, solUsd: 80 });
  const sz2 = sizeCall(coiledCall, venueCoiled, cash, V6_SIZING, FILLS);
  assert.equal(sz2.skip, null);
  assert.equal(sz2.spendUsd, 500);
  cash -= sz2.spendUsd;
  assert.equal(cash, 19_000);

  // Cash gate skips when available cash drops below the $500 ticket:
  const shortSz = sizeCall(coiledCall, venueCoiled, 450, V6_SIZING, FILLS);
  assert.equal(shortSz.skip, 'cash');
});

test('2.5% supply sizing on $10,000 capital models pump.fun virtual curve impact at entry and PumpSwap depth after graduation', () => {
  const startCash = 10_000;
  const solUsd = 69.68;
  const callPrice = 8.899692134e-6;
  const entryMcap = 8899.692134;
  const supply = entryMcap / callPrice; // 1,000,000,000

  // Entry on ungraduated pump.fun curve:
  const entryVenue = estimateVenue({
    priceUsd: callPrice,
    liquidityUsd: 4598.83,
    dexId: 'pumpfun',
    mint: 'DogMintpump',
    mcapUsd: entryMcap,
    solUsd,
  });
  assert.ok(entryVenue.reserveBase !== null && entryVenue.reserveBase > 490_000_000 && entryVenue.reserveBase < 520_000_000, `virtual base: ${entryVenue.reserveBase}`);
  assert.ok(entryVenue.reserveQuoteUsd !== null && entryVenue.reserveQuoteUsd > 2200 && entryVenue.reserveQuoteUsd < 2500, `real quote: ${entryVenue.reserveQuoteUsd}`);

  const size = sizeCall({ callPrice, supply }, entryVenue, startCash, KINTSUGI_SIZING, FILLS);
  assert.equal(size.skip, null);
  assert.equal(size.by, 'supply');
  assert.ok(Math.abs(size.tokens - 25_000_000) < 1e-3, '2.5% of 1B = 25M tokens');
  assert.ok(size.spendUsd > 230 && size.spendUsd < 250, `realistic curve cost ~$239: ${size.spendUsd}`);

  const T0 = Date.parse('2026-11-14T20:00:00Z');
  const state = openPosition({ at: T0, callPrice, ...openSize(size), venue: entryVenue }, FILLS);
  const cashAfterBuy = startCash - state.costUsd;
  assert.ok(cashAfterBuy > 9750 && cashAfterBuy < 9770);

  const line = boughtText({
    symbol: 'DOGCOIN',
    tokens: state.base,
    ticketUsd: null,
    supplyPct: 2.5,
    costUsd: state.costUsd,
    avgCost: state.avgCost,
    callPrice,
    solUsd,
    poolImpact: true,
    slippageBps: 100,
    feeBps: 100,
  });
  assert.match(line, /^BOUGHT DOGCOIN · 25M tokens \(2\.5% of supply\)/);

  // Seed assess tick at +15s so resting rungs (2.5x, 4x, 7x, 12x, 20x) are placed:
  onAssess(state, T0 + RULES.assessMs, callPrice, null, FILLS, OWNER);

  // DOGCOIN graduates onto PumpSwap and runs 22.37x ($199k MCap, $42k AMM liquidity):
  const peakPrice = callPrice * 22.37;
  const gradVenue = estimateVenue({
    priceUsd: peakPrice,
    liquidityUsd: 42_000,
    dexId: 'pumpswap',
    mint: 'DogMintpump',
    mcapUsd: peakPrice * supply,
    solUsd,
  });
  assert.equal(gradVenue.reserveQuoteUsd, 21_000);

  const sales = onPrint(state, T0 + 10 * 60_000, peakPrice, FILLS, OWNER, gradVenue);
  assert.deepEqual(sales.map(s => s.rungId), ['r2_5', 'r4', 'r7', 'r12', 'r20']);
  const equityAfterRun = cashAfterBuy + state.realisedNet + markValue(state, peakPrice, FILLS);
  assert.ok(equityAfterRun > 11_800, `equity compounds cleanly above $11.8k: ${equityAfterRun}`);
});

test('cash gate skips a 2.5% supply buy when available cash is below the required spend', () => {
  const venue = estimateVenue({ priceUsd: 1.5e-5, liquidityUsd: 12_000, dexId: 'pumpswap', mint: 'MintApump', mcapUsd: 15_000, solUsd: 70 });
  const short = sizeCall({ callPrice: 1.5e-5, supply: 1_000_000_000 }, venue, 150, KINTSUGI_SIZING, FILLS);
  assert.equal(short.skip, 'cash');
});

test('non-pump launchpad bonding curves (meteoradbc, launchlab, letsbonk, pre-Dex vanity mints) price on virtual curve reserves instead of tiny real curve SOL', () => {
  // Exact live reproduction of #2 patchbay (`HRa8h3NnN2tHLW3ndcnsrcATtMGH2i6Q54xiPaTcHbay`):
  // DexScreener returned `dexId: 'meteoradbc'` with `liquidityUsd: null`, so `main.ts` fell back to Jupiter's
  // real curve SOL liquidity ($1,846.63) at $9,050.56 MCap. Before Fix #1 this charged $284.11 (+25.5% impact)!
  const callPrice = 9.050558581775055e-6;
  const entryMcap = 9050.558581775055;
  const supply = 1_000_000_000;
  const solUsd = 69.68;

  for (const dexId of ['meteoradbc', 'launchlab', 'raydium-launchlab', 'letsbonk', 'boop', 'moonit', null]) {
    if (dexId !== null) assert.equal(isConstantProduct(dexId, []), true, `${dexId} is constant-product`);
    const venue = estimateVenue({
      priceUsd: callPrice,
      liquidityUsd: 1846.63,
      dexId,
      mint: 'HRa8h3NnN2tHLW3ndcnsrcATtMGH2i6Q54xiPaTcHbay',
      mcapUsd: entryMcap,
      solUsd,
    });
    assert.ok(venue.reserveBase !== null && venue.reserveBase > 490_000_000 && venue.reserveBase < 510_000_000, `${dexId}: virtual base ${venue.reserveBase}`);
    assert.ok(venue.reserveQuoteUsd !== null && venue.reserveQuoteUsd > 2350 && venue.reserveQuoteUsd < 2500, `${dexId}: real quote ${venue.reserveQuoteUsd}`);
    const sized = sizeCall({ callPrice, supply }, venue, 10_000, KINTSUGI_SIZING, FILLS);
    assert.equal(sized.skip, null);
    assert.ok(sized.spendUsd > 238 && sized.spendUsd < 246, `${dexId}: realistic ~$243 curve spend (not $284.11): ${sized.spendUsd}`);
  }

  // Subsequent 5s DexScreener live tick on meteoradbc where `liquidityUsd === null` must still retain virtual curve reserves:
  const liveTickVenue = estimateVenue({
    priceUsd: callPrice * 1.25,
    liquidityUsd: null,
    dexId: 'meteoradbc',
    mint: 'HRa8h3NnN2tHLW3ndcnsrcATtMGH2i6Q54xiPaTcHbay',
    mcapUsd: entryMcap * 1.25,
    solUsd,
  });
  assert.ok(liveTickVenue.reserveBase !== null && liveTickVenue.reserveBase > 430_000_000);
  assert.ok(liveTickVenue.reserveQuoteUsd !== null && liveTickVenue.reserveQuoteUsd > 2800);
});

test('incrementalFlow integrates sell-heavy 5m windows into negative netFlow for 30m dead-tape invalidation', () => {
  const T0 = Date.parse('2026-11-14T21:00:00Z');
  const state = openPosition({ at: T0, callPrice: 1e-5, tokens: 25_000_000 }, FILLS);
  onAssess(state, T0 + RULES.assessMs, 1e-5, null, FILLS, OWNER);

  // Simulate 5-second ticks over 30 minutes of a slow sell-heavy bleed (-10% price, 20% buys / 80% sells):
  let spot = 1e-5;
  for (let at = T0 + 5_000; at <= T0 + 30 * 60_000; at += 5_000) {
    spot = 1e-5 * (1 - 0.10 * ((at - T0) / (30 * 60_000)));
    const flow = incrementalFlow({ at, vol5mUsd: 600, buys5m: 2, sells5m: 8 }, state.lastSpotAt);
    onPrint(state, at, spot, FILLS, OWNER, undefined, flow);
  }
  assert.ok(state.netFlow < -2_000, `negative cumulative netFlow: ${state.netFlow}`);
  const sales = onAssess(state, T0 + 30 * 60_000 + RULES.assessMs, spot, null, FILLS, OWNER);
  assert.equal(sales.length, 1);
  assert.equal(sales[0]!.reason, '30m dead-tape invalidation');
  assert.equal(state.closed, true);
});

test('isMeteoraDex identifies Meteora DBC/DAMM/DLMM pool dexIds while preserving Pump/Raydium venues', () => {
  for (const id of ['meteora', 'meteoradbc', 'meteora-damm-v2', 'meteora-dlmm', 'METEORA']) {
    assert.equal(isMeteoraDex(id), true, `${id} must be flagged as Meteora`);
  }
  for (const id of ['pumpfun', 'pumpswap', 'raydium', 'launchlab', 'raydium-launchlab', 'letsbonk', null, undefined, '']) {
    assert.equal(isMeteoraDex(id), false, `${String(id)} must NOT be flagged as Meteora`);
  }
});

test('dexSamples refreshes liquidityUsd===null bonding-curve quotes via Jupiter and drops unverified stale curve caches on Jupiter timeout (Holden graduation bug)', async () => {
  const holdenMint = '9M6mXY89WSMj9g68rTirN2FiCqM9RfbCFeJpGxzLpump';
  const gtaviMint = '3fsDbE55AJJZSdjHmujYWV7VRTJR55EPRN1ebeqspump';
  const origFetch = globalThis.fetch;
  let jupShouldFail = false;

  globalThis.fetch = (async (input: string | URL | Request) => {
    const url = String(input);
    if (url.includes('api.dexscreener.com')) {
      // Holden has a stale pre-graduation pumpfun curve quote ($0.0000108, liquidity undefined)
      // while GTAVI has a live PumpSwap AMM pool ($0.000048, $22k liquidity):
      return new Response(
        JSON.stringify([
          {
            baseToken: { address: holdenMint },
            priceUsd: '0.0000108',
            dexId: 'pumpfun',
            pairAddress: 'CurvePairHolden',
            volume: { m5: 3800, h1: 5200 },
            txns: { m5: { buys: 22, sells: 6 } },
            priceChange: { m5: 193.6 },
          },
          {
            baseToken: { address: gtaviMint },
            priceUsd: '0.000048',
            liquidity: { usd: 22_400 },
            dexId: 'pumpswap',
            pairAddress: 'PumpSwapGtavi',
            volume: { m5: 14_000, h1: 35_000 },
            txns: { m5: { buys: 40, sells: 18 } },
            priceChange: { m5: 120 },
          },
        ]),
        { status: 200, headers: { 'content-type': 'application/json' } },
      );
    }
    if (url.includes('api.jup.ag/tokens/v2/search')) {
      assert.ok(url.includes(holdenMint), 'Holden (liquidityUsd===null) must be queried on Jupiter');
      assert.ok(!url.includes(gtaviMint), 'GTAVI ($22.4k AMM liquidity) does NOT need Jupiter fallback');
      if (jupShouldFail) {
        return new Response('upstream timeout', { status: 503 });
      }
      return new Response(
        JSON.stringify([
          {
            id: holdenMint,
            usdPrice: 0.0000692,
            liquidity: 10_815,
            graduatedPool: '4KGkH5uLN1JGfF77vJ2XLn9u8uEyug8gyRWmmQwCMiT5',
            stats5m: { buyVolume: 18_500, sellVolume: 4_200, numBuys: 64, numSells: 19, priceChange: 250 },
          },
        ]),
        { status: 200, headers: { 'content-type': 'application/json' } },
      );
    }
    throw new Error(`unexpected URL: ${url}`);
  }) as typeof fetch;

  try {
    // 1) Normal tick: Holden's stale 1.08e-5 DexScreener curve price is replaced by Jupiter's live 6.92e-5 PumpSwap price!
    const samples = await dexSamples([holdenMint, gtaviMint], 1_794_796_475_865, 'dummy-jup-key');
    const holden = samples.get(holdenMint);
    assert.ok(holden, 'Holden sample present');
    assert.equal(holden.priceUsd, 0.0000692);
    assert.equal(holden.liquidityUsd, 10_815);
    assert.equal(holden.dexId, 'pumpswap');

    const gtavi = samples.get(gtaviMint);
    assert.ok(gtavi);
    assert.equal(gtavi.priceUsd, 0.000048);
    assert.equal(gtavi.liquidityUsd, 22_400);

    // 2) Degraded Jupiter tick mid-graduation: stale `liquidityUsd===null` DexScreener row is dropped (never triggers -40% SL!)
    jupShouldFail = true;
    const degraded = await dexSamples([holdenMint, gtaviMint], 1_794_796_480_865, 'dummy-jup-key');
    assert.equal(degraded.has(holdenMint), false, 'Unverified liquidityUsd===null curve row must be omitted when Jupiter fails');
    assert.equal(degraded.has(gtaviMint), true, 'Liquid AMM pool remains available');
  } finally {
    globalThis.fetch = origFetch;
  }
});
