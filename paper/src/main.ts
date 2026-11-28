/**
 * Kintsugi Paper-Trade Bot:
 * - Attached read-only to Kintsugi (`data/kintsugi.sqlite`, `alert_call_log` where `dispatched = 1`).
 * - Trades ONLY the Organic sweet spot (`catalyst_echo == 0` and `64.0 <= total_score <= 80.9`).
 * - Targets `2.5%` of each call's token supply (`PAPER_CALL_USD = 0`, `PAPER_SUPPLY_PCT = 2.5`) on `$10,000`
 *   starting capital (`PAPER_START_USD = 10000`), cash-gated on its own SQLite ledger (`data/kintsugi-paper.sqlite`).
 * - Runs Hopper-agent's exact Normal / Conviction exit plays on 5 s live market samples and serves interactive
 *   cards & panels exclusively in the owner's private Telegram DM.
 */
import { randomBytes } from 'node:crypto';
import { existsSync } from 'node:fs';
import { createServer } from 'node:http';
import { acceptUpdate } from './auth.js';
import { paperConfig as cfg } from './config.js';
import {
  duration,
  markValue,
  onAssess,
  onPrint,
  openPosition,
  RULES,
  switchMode,
  wakeOn,
  type DexSample,
  type EngineState,
  type Mode,
  type Sale,
} from './engine.js';
import {
  dexSamples,
  estimateVenue,
  fetchSolUsd,
  incrementalFlow,
  isMeteoraDex,
  isSweetSpotCall,
  KintsugiReader,
  sweetSpotSkipReason,
  type CallRow,
  type LiveSample,
  type SweetSpotRule,
} from './feed.js';
import { laneOf } from './lane.js';
import { bagFigures, boughtText, parsePanelButton, positionCard, positionsPanel, type BagFigures } from './screens.js';
import { evTierMultiplier, openSize, sizeCall, sizedBy } from './sizing.js';
import { MAX_CATCH_UP, PaperStore, startRefusal, type PositionRow } from './store.js';
import { errorText, sleep, TelegramApi, TelegramRefusal, type InlineKeyboard } from './telegram.js';
import { clean, closeText, HELP, PAPER_MENU_COMMANDS, routePaperCommand, saleText, skipText, statusReport, switchText, ticket, usd } from './text.js';

const log = (event: Record<string, unknown>): void => {
  console.log(JSON.stringify({ t: new Date().toISOString(), ...event }));
};

const LEDGER_VERSION = '3';
const SOL_REFRESH_MS = 60_000;
/** Hopper's DUMP wake: a fresh tape at or under -25% over 5 minutes wakes the position, at most every 20 s. */
const DUMP_WAKE = { priceChange5m: -25, everyMs: 20_000 };

const store = new PaperStore(cfg.dbPath);
const scanner = new KintsugiReader(cfg.scannerDbPath);
const tg = new TelegramApi(cfg.telegramBotToken, log);
const fills = { feeBps: cfg.feeBps, slippageBps: cfg.slippageBps };
const sizing = {
  callUsd: cfg.callUsd,
  supplyPct: cfg.supplyPct,
  maxSupplyPct: cfg.maxSupplyPct,
  cashGate: cfg.cashGate,
};
const sweetSpot: SweetSpotRule = {
  organicOnly: cfg.organicOnly,
  includeCoiled: cfg.includeCoiled,
  includeVerified: cfg.includeVerified,
  includeStealth: cfg.includeStealth,
  includeAlpha: cfg.includeAlpha,
  minScore: cfg.minScore,
  maxScore: cfg.maxScore,
};
const owner = {
  timeStopMs: cfg.timeStopMs,
  timeStopMultiple: cfg.timeStopMultiple,
  horizonMs: cfg.horizonMs,
  stopLoss: cfg.stopLossPct / 100,
  profitLock: cfg.profitLock,
  runnerTrail: cfg.runnerTrail,
  earlyRungMultiple: cfg.earlyRungMultiple,
  earlyRungShareBps: cfg.earlyRungShareBps,
  doaMinutes: cfg.doaMinutes,
  doaMaxPeakMult: cfg.doaMaxPeakMult,
  timeStopExtendMinGainPct: cfg.timeStopExtendMinGainPct,
};
const earlyRung =
  cfg.earlyRungMultiple > 1 && cfg.earlyRungMultiple < 2.5 && cfg.earlyRungShareBps > 0
    ? { multiple: cfg.earlyRungMultiple, shareBps: cfg.earlyRungShareBps }
    : null;
const ownerText = {
  timeStopMultiple: cfg.timeStopMultiple,
  timeStopMinutes: Math.round(cfg.timeStopMs / 60_000),
  stopLossPct: cfg.stopLossPct,
  profitLock: cfg.profitLock,
  runnerTrail: cfg.runnerTrail,
};

const dex = new Map<string, LiveSample>();
let dexAt = 0;
let solSpotUsd: number | null = null;
let solAt = 0;
let epoch = '';
const health = {
  startedAt: Date.now(),
  lastTickAt: 0,
  lastPollOkAt: 0,
  pollError: '',
  lastError: '',
  calls: 0,
  filteredOut: 0,
  sales: 0,
  switches: 0,
  ignoredUpdates: 0,
  outbox: 0,
  sendFailures: 0,
};

/** Every change to the ledger (a tick, a button press) runs one at a time; Telegram sends happen outside it. */
let chain: Promise<unknown> = Promise.resolve();
function exclusive<T>(work: () => Promise<T>): Promise<T> {
  const next = chain.then(work, work);
  chain = next.catch(() => undefined);
  return next;
}

const stateOf = (row: PositionRow): EngineState => row.state as unknown as EngineState;

const poolOf = (venue: { reserveBase: number | null; reserveQuoteUsd: number | null }): { reserveBase: number | null; reserveQuoteUsd: number | null } =>
  cfg.poolImpact ? venue : { reserveBase: null, reserveQuoteUsd: null };

function equity(): number {
  return store.cash() + store.openPositions().reduce((sum, row) => sum + markValue(stateOf(row), row.lastPrice, fills), 0);
}

function solUsd(): number | null {
  return solSpotUsd;
}

function figuresOf(row: PositionRow): BagFigures {
  const state = stateOf(row);
  return bagFigures(state, state.closed ? 0 : markValue(state, row.lastPrice, fills), cfg.feeBps);
}

interface QueuedSwitch {
  mode: Mode;
  at: number;
}

function card(row: PositionRow): { text: string; keyboard: InlineKeyboard } {
  const entryMcap = Number(row.state.entryMcap);
  const supply = Number(row.state.supply);
  const queued = row.state.pendingSwitch as QueuedSwitch | undefined;
  const fallbackLiq = Number(row.state.entryLiquidityUsd);
  const liveLiq = dex.get(row.mint)?.liquidityUsd ?? (Number.isFinite(fallbackLiq) && fallbackLiq > 0 ? fallbackLiq : null);
  return positionCard({
    epoch,
    id: row.id,
    symbol: row.symbol,
    name: row.name,
    mint: row.mint,
    state: stateOf(row),
    supply: Number.isFinite(supply) && supply > 0 ? supply : null,
    entryMcap: Number.isFinite(entryMcap) && entryMcap > 0 ? entryMcap : null,
    lastPrice: row.lastPrice,
    figures: figuresOf(row),
    solUsd: solUsd(),
    liquidityUsd: liveLiq,
    owner: ownerText,
    pendingMode: queued?.mode ?? null,
    closeReason: row.closeReason,
    lane: typeof row.state.lane === 'string' ? row.state.lane : null,
  });
}

function panel(): { text: string; keyboard: InlineKeyboard } {
  const bags = store
    .openPositions()
    .map(row => ({ id: row.id, symbol: row.symbol, figures: figuresOf(row) }))
    .sort((a, b) => b.figures.exitUsd - a.figures.exitUsd);
  return positionsPanel({
    epoch,
    cashUsd: store.cash(),
    bags,
    solUsd: solUsd(),
    ...(health.lastTickAt > 0 ? { ageMs: Math.max(0, Date.now() - health.lastTickAt) } : {}),
  });
}

// ---- outbox: one sender, about one message a second, never inside the ledger lock -----------------------------

type Outgoing =
  | { kind: 'text'; text: string; replyToPosition?: number }
  | { kind: 'panel'; messageId?: number }
  | { kind: 'card'; positionId: number }
  | { kind: 'edit'; positionId: number; messageId?: number };

const outbox: Outgoing[] = [];
const cardQueued = new Set<number>();

function enqueue(item: Outgoing): void {
  if (item.kind === 'card') {
    if (cardQueued.has(item.positionId)) return;
    cardQueued.add(item.positionId);
  }
  if (item.kind === 'edit' && outbox.some(queued => queued.kind === 'edit' && queued.positionId === item.positionId && queued.messageId === item.messageId)) return;
  if (item.kind === 'panel' && item.messageId !== undefined && outbox.some(queued => queued.kind === 'panel' && queued.messageId === item.messageId)) return;
  outbox.push(item);
  health.outbox = outbox.length;
}

async function deliver(item: Outgoing): Promise<void> {
  if (item.kind === 'text') {
    const replyTo = item.replyToPosition === undefined ? undefined : store.position(item.replyToPosition)?.cardMessageId ?? undefined;
    await tg.send(cfg.chatId, item.text, undefined, replyTo);
    return;
  }
  if (item.kind === 'panel') {
    const view = panel();
    if (item.messageId !== undefined) await tg.editText(cfg.chatId, item.messageId, view.text, view.keyboard, true);
    else await tg.send(cfg.chatId, view.text, view.keyboard, undefined, true);
    return;
  }
  const row = store.position(item.positionId);
  if (!row) return;
  const view = card(row);
  if (item.kind === 'edit' && item.messageId !== undefined) {
    await tg.editText(cfg.chatId, item.messageId, view.text, view.keyboard, true);
    return;
  }
  if (item.kind === 'card') {
    cardQueued.delete(row.id);
    if (row.cardMessageId !== null) return;
    const messageId = await tg.send(cfg.chatId, view.text, view.keyboard, undefined, true);
    await exclusive(async () => {
      const fresh = store.position(row.id);
      if (fresh) {
        fresh.cardMessageId = messageId;
        store.updatePosition(fresh);
      }
    });
    return;
  }
  if (row.cardMessageId !== null) await tg.editText(cfg.chatId, row.cardMessageId, view.text, view.keyboard, true);
}

async function sender(): Promise<void> {
  for (;;) {
    const item = outbox.shift();
    health.outbox = outbox.length;
    if (!item) {
      await sleep(500);
      continue;
    }
    try {
      await deliver(item);
    } catch (error) {
      health.sendFailures += 1;
      if (item.kind === 'card') {
        const timedOut = /timed out/i.test(errorText(error));
        await exclusive(async () => {
          const row = store.position(item.positionId);
          if (row) {
            row.state = { ...row.state, cardAttempts: timedOut ? 99 : Number(row.state.cardAttempts ?? 0) + 1 };
            store.updatePosition(row);
          }
        });
      }
      log({ type: 'paper-send-error', kind: item.kind, error: errorText(error) });
    }
    await sleep(1_000);
  }
}

// ---- calls ----------------------------------------------------------------------------------------------------

function takeCall(call: CallRow, now: number, entrySample?: LiveSample): void {
  if (store.hasAlert(call.alertId)) return;
  const skipReason = sweetSpotSkipReason(call, sweetSpot);
  if (skipReason !== null) {
    health.filteredOut += 1;
    log({
      type: 'paper-filter-skip',
      alertId: call.alertId,
      mint: call.mint,
      symbol: call.symbol,
      score: call.totalScore,
      label: call.convictionLabel,
      catalystEcho: call.catalystEcho,
      reason: skipReason,
    });
    return;
  }
  if (isMeteoraDex(entrySample?.dexId)) {
    health.filteredOut += 1;
    log({
      type: 'paper-filter-skip',
      alertId: call.alertId,
      mint: call.mint,
      symbol: call.symbol,
      dexId: entrySample?.dexId ?? null,
      reason: 'meteora_pool',
    });
    return;
  }
  if (existsSync(cfg.pausedFlag)) {
    log({ type: 'paper-skip', alertId: call.alertId, reason: 'paused' });
    enqueue({ kind: 'text', text: `PAPER skipped ${clean(call.symbol, 16)}: buying is paused (${cfg.pausedFlag}).` });
    return;
  }

  const callPrice = call.entryPrice ?? 0;
  const venue = poolOf(
    estimateVenue({
      priceUsd: callPrice,
      liquidityUsd: entrySample?.liquidityUsd ?? call.liquidityUsd,
      dexId: entrySample?.dexId ?? null,
      mint: call.mint,
      mcapUsd: call.entryMcap,
      solUsd: solUsd(),
    }),
  );
  const cash = store.cash();
  const callSizing =
    cfg.evTierSizing && sizing.callUsd > 0
      ? { ...sizing, callUsd: Math.round(sizing.callUsd * evTierMultiplier(call) * 100) / 100 }
      : sizing;
  const size = sizeCall({ callPrice, supply: call.supply }, venue, cash, callSizing, fills);
  if (size.skip !== null) {
    log({
      type: 'paper-skip',
      alertId: call.alertId,
      symbol: call.symbol,
      reason: size.skip,
      by: size.by,
      wantTokens: size.tokens,
      spend: size.spendUsd,
      reserveBase: venue.reserveBase,
      cash,
    });
    enqueue({ kind: 'text', text: skipText(call.symbol, size, { reserveBase: venue.reserveBase, cash, supplyPct: cfg.supplyPct }) });
    return;
  }

  const state = openPosition({ at: call.at, callPrice, ...openSize(size), venue, earlyRung }, fills);
  const lane = laneOf(call.convictionLabel, call.totalScore, call.setupType);
  const row: Omit<PositionRow, 'id'> = {
    alertId: call.alertId,
    mint: call.mint,
    symbol: call.symbol,
    name: call.name,
    openedAt: call.at,
    entryPrice: callPrice,
    costUsd: state.costUsd,
    tokens: state.base,
    mode: 'normal',
    status: 'open',
    closedAt: null,
    closeReason: null,
    proceedsUsd: 0,
    cardMessageId: null,
    alertMessageId: null,
    cursorAt: call.at,
    cursorSig: '',
    lastPrice: callPrice,
    lastPriceAt: call.at,
    state: {
      ...state,
      entryMcap: call.entryMcap,
      entryLiquidityUsd: entrySample?.liquidityUsd ?? call.liquidityUsd,
      score: call.totalScore,
      convictionLabel: call.convictionLabel,
      supply: call.supply,
      lane,
      cardAttempts: 0,
    } as unknown as Record<string, unknown>,
  };

  const id = store.batch(() => {
    store.setCash(cash - state.costUsd);
    const positionId = store.insertPosition(row);
    store.insertFill({
      positionId,
      at: call.at,
      side: 'buy',
      reason: 'call',
      tokens: state.base,
      price: (state.costUsd * (1 - cfg.feeBps / 10_000)) / state.base,
      usd: state.costUsd,
      feeUsd: (state.costUsd * cfg.feeBps) / 10_000,
    });
    return positionId;
  });

  health.calls += 1;
  enqueue({ kind: 'card', positionId: id });
  enqueue({
    kind: 'text',
    text: boughtText({
      symbol: call.symbol,
      tokens: state.base,
      ticketUsd: size.by === 'ticket' ? size.spendUsd : null,
      supplyPct: cfg.supplyPct,
      costUsd: state.costUsd,
      avgCost: state.avgCost,
      callPrice,
      solUsd: solUsd(),
      poolImpact: cfg.poolImpact,
      slippageBps: cfg.slippageBps,
      feeBps: cfg.feeBps,
    }),
    replyToPosition: id,
  });
  log({
    type: 'paper-open',
    id,
    alertId: call.alertId,
    mint: call.mint,
    symbol: call.symbol,
    score: call.totalScore,
    lane,
    by: size.by,
    spend: state.costUsd,
    tokens: state.base,
    callPrice,
    avgCost: state.avgCost,
    reserveBase: venue.reserveBase,
    reserveQuoteUsd: venue.reserveQuoteUsd,
    cashAfter: cash - state.costUsd,
    lagMs: now - call.at,
  });
}

// ---- prices and exits ------------------------------------------------------------------------------------------

function assessUntil(state: EngineState, until: number, now: number, sample: DexSample | undefined): Sale[] {
  const sales: Sale[] = [];
  if (!(state.nextTickAt > 0)) state.nextTickAt = state.lastAssessAt + RULES.assessMs;
  while (state.nextTickAt <= until && !state.closed) {
    const at = state.nextTickAt;
    state.nextTickAt += RULES.assessMs;
    sales.push(...onAssess(state, at, state.lastSpot, liveSample(sample, at, now), fills, owner));
  }
  return sales;
}

function liveSample(sample: DexSample | undefined, at: number, now: number): DexSample | null {
  return sample !== undefined && now - at <= 30_000 && Math.abs(sample.at - at) <= 30_000 ? sample : null;
}

function advance(row: PositionRow, until: number, now: number): { from: Mode; to: Mode } | undefined {
  const state = stateOf(row);
  if (state.closed) return undefined;
  const sample = dex.get(row.mint);
  const supply = Number(row.state.supply);
  const sales: Sale[] = [];

  const applySample = (live: LiveSample, to: number): void => {
    const printAt = Math.max(state.lastAssessAt, Math.min(live.at, to));
    sales.push(...assessUntil(state, printAt, now, live));
    if (state.closed) return;
    const prevSpotAt = state.lastSpotAt;
    const venue = poolOf(
      estimateVenue({
        priceUsd: live.priceUsd,
        liquidityUsd: live.liquidityUsd,
        dexId: live.dexId,
        mint: row.mint,
        mcapUsd: Number.isFinite(supply) && supply > 0 ? live.priceUsd * supply : null,
        solUsd: solUsd(),
      }),
    );
    const flow = incrementalFlow({ ...live, at: printAt }, prevSpotAt);
    sales.push(...onPrint(state, printAt, live.priceUsd, fills, owner, venue, flow));
    if (!state.closed && wakeOn(state, printAt, live.priceUsd)) {
      sales.push(...onAssess(state, printAt, state.lastSpot, liveSample(live, printAt, now), fills, owner));
    }
    row.cursorAt = printAt;
    row.cursorSig = `dex:${live.at}`;
    if (printAt >= row.lastPriceAt) {
      row.lastPrice = state.lastSpot;
      row.lastPriceAt = printAt;
    }
  };

  let switched: { from: Mode; to: Mode } | undefined;
  const queued = row.state.pendingSwitch as QueuedSwitch | undefined;
  if (queued && queued.at <= until) {
    if (sample && sample.priceUsd > 0 && sample.at > state.lastSpotAt && sample.at <= queued.at) {
      applySample(sample, queued.at);
    }
    if (!state.closed) sales.push(...assessUntil(state, queued.at, now, sample));
    const from = state.mode;
    if (!state.closed && switchMode(state, queued.mode, state.lastSpot, queued.at)) {
      switched = { from, to: queued.mode };
      store.insertSwitch(row.id, queued.at, from, queued.mode, 'owner');
    }
    delete row.state.pendingSwitch;
  }

  const isStaleCurveMigrationQuote =
    sample !== undefined &&
    sample.liquidityUsd === null &&
    sample.at - row.openedAt <= 60_000 &&
    sample.priceUsd <= state.lastSpot * 0.65 &&
    (sample.priceChange5m === null || sample.priceChange5m > -20);

  if (
    !state.closed &&
    sample &&
    !isStaleCurveMigrationQuote &&
    sample.priceUsd > 0 &&
    sample.at > state.lastSpotAt &&
    sample.at > row.openedAt
  ) {
    applySample(sample, until);
  }
  if (!state.closed) sales.push(...assessUntil(state, until, now, sample));

  const dumpWakeAt = Number(row.state.dumpWakeAt ?? 0);
  if (
    !state.closed &&
    sample &&
    sample.priceChange5m !== null &&
    sample.priceChange5m <= DUMP_WAKE.priceChange5m &&
    until > state.lastAssessAt &&
    until - dumpWakeAt >= DUMP_WAKE.everyMs &&
    liveSample(sample, until, now)
  ) {
    row.state.dumpWakeAt = until;
    sales.push(...onAssess(state, until, state.lastSpot, sample, fills, owner));
  }

  if (state.closed) {
    row.status = 'closed';
    row.closedAt = sales[sales.length - 1]?.at ?? until;
    row.closeReason = sales[sales.length - 1]?.reason ?? 'closed';
  }
  row.proceedsUsd = state.realisedNet;
  row.mode = state.mode;
  const cash = store.cash() + sales.reduce((sum, sale) => sum + sale.netUsd, 0);
  store.batch(() => {
    for (const sale of sales) {
      store.insertFill({
        positionId: row.id,
        at: sale.at,
        side: 'sell',
        reason: sale.reason,
        tokens: sale.tokens,
        price: sale.price,
        usd: sale.netUsd,
        feeUsd: sale.feeUsd,
      });
    }
    store.setCash(cash);
    store.updatePosition(row);
  });

  if (row.cardMessageId === null && Number(row.state.cardAttempts ?? 0) < 5) enqueue({ kind: 'card', positionId: row.id });
  if (switched) {
    health.switches += 1;
    log({ type: 'paper-switch', id: row.id, ...switched, at: queued?.at });
    enqueue({
      kind: 'text',
      text: switchText(row.symbol, switched.to, state, cfg.timeStopMultiple, { profitLock: cfg.profitLock, runnerTrail: cfg.runnerTrail }),
      replyToPosition: row.id,
    });
  }
  if (sales.length === 0) {
    if (switched) enqueue({ kind: 'edit', positionId: row.id });
    return switched;
  }
  health.sales += sales.length;
  log({
    type: 'paper-sales',
    id: row.id,
    mint: row.mint,
    sales: sales.map(sale => ({ at: sale.at, reason: sale.reason, tokens: sale.tokens, price: sale.price, net: sale.netUsd })),
    closed: state.closed,
  });
  for (const sale of sales) enqueue({ kind: 'text', text: saleText(row.symbol, sale, state, now), replyToPosition: row.id });
  if (state.closed) enqueue({ kind: 'text', text: closeText(row.symbol, state, equity()), replyToPosition: row.id });
  enqueue({ kind: 'edit', positionId: row.id });
  return switched;
}

function advanceAll(until: number, now: number): void {
  for (const row of store.openPositions()) {
    try {
      advance(row, until, now);
    } catch (error) {
      log({ type: 'paper-advance-error', id: row.id, error: errorText(error) });
    }
  }
}

async function refreshSolIfDue(now: number): Promise<void> {
  if (solSpotUsd !== null && now - solAt < SOL_REFRESH_MS) return;
  const fresh = await fetchSolUsd();
  if (fresh !== null && fresh > 0) {
    solSpotUsd = fresh;
    solAt = now;
  }
}

async function refreshDex(): Promise<void> {
  const now = Date.now();
  await refreshSolIfDue(now);
  const open = [...new Set(store.openPositions().map(row => row.mint))];
  const dumping = open.filter(mint => (dex.get(mint)?.priceChange5m ?? 0) <= DUMP_WAKE.priceChange5m);
  const mints = now - dexAt >= cfg.dexEveryMs ? open : dumping;
  if (!mints.length) return;
  if (mints === open) dexAt = now;
  try {
    const samples = await dexSamples(mints, now, cfg.jupiterApiKey);
    for (const [mint, sample] of samples) dex.set(mint, sample);
  } catch (error) {
    log({ type: 'paper-dex-error', error: errorText(error) });
  }
}

async function tick(): Promise<void> {
  const now = Date.now();
  try {
    let cursor = Number(store.getKv('alertCursor') ?? '0');
    const pendingCalls = scanner.callsAfter(cursor);
    for (const call of pendingCalls) {
      advanceAll(Math.min(call.at, now), now);
      let entrySample = dex.get(call.mint);
      if (!entrySample && isSweetSpotCall(call, sweetSpot)) {
        try {
          await refreshSolIfDue(now);
          const fetched = await dexSamples([call.mint], call.at, cfg.jupiterApiKey);
          entrySample = fetched.get(call.mint);
          if (entrySample) dex.set(call.mint, entrySample);
        } catch {
          /* fallback to alert_call_log snapshot reserves */
        }
      }
      try {
        takeCall(call, now, entrySample);
      } catch (error) {
        log({ type: 'paper-call-error', alertId: call.alertId, error: errorText(error) });
      }
      cursor = call.alertId;
      store.setKv('alertCursor', String(cursor));
    }
    advanceAll(now, now);
    health.lastTickAt = now;
  } catch (error) {
    health.lastError = errorText(error);
    log({ type: 'paper-tick-error', error: health.lastError });
  }
}

// ---- the owner's chat ------------------------------------------------------------------------------------------

function statusText(): string {
  try {
    return status();
  } catch (error) {
    log({ type: 'paper-status-error', error: errorText(error) });
    return 'Paper bot: the ledger could not be read just now; try again shortly.';
  }
}

function status(): string {
  const totals = store.totals();
  return statusReport({
    ticketUsd: cfg.callUsd > 0 ? cfg.callUsd : null,
    cashGate: cfg.cashGate,
    startUsd: Number(store.getKv('startUsd') ?? cfg.startUsd),
    cashUsd: store.cash(),
    equityUsd: equity(),
    openCostUsd: totals.openCostUsd,
    closed: totals.closed,
    wins: totals.wins,
    realizedUsd: totals.realizedUsd,
    feesUsd: totals.feesUsd,
    meanReturn: totals.meanReturn,
    lanes: store.byLane(),
    timeStopMs: cfg.timeStopMs,
    open: store.openPositions().map(row => {
      const state = stateOf(row);
      const queued = row.state.pendingSwitch as QueuedSwitch | undefined;
      return {
        id: row.id,
        symbol: row.symbol,
        mode: row.mode,
        pendingMode: queued?.mode ?? null,
        priceMultiple: row.lastPrice / row.entryPrice,
        valueUsd: state.realisedNet + markValue(state, row.lastPrice, fills),
        costUsd: row.costUsd,
      };
    }),
  });
}

async function onCommand(text: string): Promise<void> {
  const action = routePaperCommand(text);
  if (action === 'panel') {
    enqueue({ kind: 'panel' });
    return;
  }
  if (action === 'stats') {
    enqueue({ kind: 'text', text: statusText() });
    return;
  }
  if (action === 'help') {
    enqueue({ kind: 'text', text: HELP });
    return;
  }
  if (action === 'unknown') {
    enqueue({ kind: 'text', text: 'Unknown command · use /help.' });
  }
}

async function onButton(callbackId: string, data: string, pressedMessageId: number | null): Promise<string> {
  const button = parsePanelButton(data);
  if (!button) return 'Unknown button.';
  if (button.epoch !== epoch) return 'That panel is from an older paper ledger.';
  if (button.kind === 'list') {
    if (pressedMessageId === null || store.isCardMessage(pressedMessageId)) enqueue({ kind: 'panel' });
    else enqueue({ kind: 'panel', messageId: pressedMessageId });
    return '';
  }
  const row = store.position(button.id);
  if (!row) return 'Unknown position.';
  if (button.kind === 'card') {
    enqueue(pressedMessageId === null ? { kind: 'edit', positionId: row.id } : { kind: 'edit', positionId: row.id, messageId: pressedMessageId });
    return '';
  }
  if (row.status !== 'open') return 'That position is closed.';
  const state = stateOf(row);
  const queued = row.state.pendingSwitch as QueuedSwitch | undefined;
  const effective = queued?.mode ?? state.mode;
  if (effective === button.mode) return `Already ${button.mode}.`;
  if (button.mode === state.mode) delete row.state.pendingSwitch;
  else row.state.pendingSwitch = { mode: button.mode, at: Date.now() } satisfies QueuedSwitch;
  store.updatePosition(row);
  log({ type: 'paper-switch-pressed', id: row.id, to: button.mode, callbackId });
  enqueue({ kind: 'edit', positionId: row.id });
  if (pressedMessageId !== null && pressedMessageId !== row.cardMessageId) enqueue({ kind: 'edit', positionId: row.id, messageId: pressedMessageId });
  return `${button.mode === 'conviction' ? 'Conviction' : 'Normal'} play from now; confirmed here within about 5 s.`;
}

async function pollTelegram(): Promise<void> {
  let offset = Number(store.getKv('tgOffset') ?? '0');
  let backoff = 3_000;
  let lastProblem = '';
  for (;;) {
    let updates;
    try {
      updates = await tg.updates(offset, 25);
      health.lastPollOkAt = Date.now();
      if (lastProblem) {
        log({ type: 'paper-poll-recovered' });
        lastProblem = '';
        health.pollError = '';
      }
      backoff = 3_000;
    } catch (error) {
      const text = errorText(error);
      const refused = error instanceof TelegramRefusal && (error.status === 409 || error.status === 401);
      if (text !== lastProblem) log({ type: 'paper-poll-error', error: text });
      lastProblem = text;
      health.pollError = text;
      await sleep(backoff);
      backoff = Math.min(60_000, refused ? backoff * 2 : 5_000);
      continue;
    }
    for (const update of updates) {
      offset = Math.max(offset, update.update_id + 1);
      store.setKv('tgOffset', String(offset));
      const accepted = acceptUpdate(update, cfg.ownerId);
      if (!accepted) {
        health.ignoredUpdates += 1;
        continue;
      }
      try {
        if (accepted.kind === 'message') await exclusive(() => onCommand(accepted.text));
        else {
          const reply = await exclusive(() => onButton(accepted.id, accepted.data, accepted.messageId));
          await tg.answer(accepted.id, reply);
        }
      } catch (error) {
        log({ type: 'paper-update-error', error: errorText(error) });
      }
    }
  }
}

// ---- start -----------------------------------------------------------------------------------------------------

async function start(): Promise<void> {
  const firstStart = store.getKv('alertCursor') === undefined;
  const catchUp =
    firstStart && cfg.startAfterAlertId > 0
      ? scanner.callsAfter(cfg.startAfterAlertId, 500).filter(call => isSweetSpotCall(call, sweetSpot)).length
      : 0;

  const refusal = startRefusal(
    { path: cfg.dbPath, firstStart, version: store.getKv('ledgerVersion'), sizing: store.getKv('sizing') },
    { version: LEDGER_VERSION, sizing: sizedBy(sizing), startAfterAlertId: cfg.startAfterAlertId, catchUpCalls: catchUp },
  );
  if (refusal !== null) throw new Error(refusal);
  if (!firstStart && store.getKv('sizing') === undefined) store.setKv('sizing', sizedBy(sizing));

  const type = await tg.chatType(cfg.chatId);
  if (type !== 'private') throw new Error(`PAPER_TELEGRAM_CHAT_ID is a ${type ?? 'unknown'} chat, not the owner's private chat`);
  await tg.scopeCommands(cfg.chatId, [...PAPER_MENU_COMMANDS]);
  await refreshSolIfDue(Date.now());

  if (firstStart) {
    const pending = await tg.updates(-1, 0);
    store.batch(() => {
      store.setKv('alertCursor', String(cfg.startAfterAlertId > 0 ? Math.min(cfg.startAfterAlertId, scanner.maxAlertId()) : scanner.maxAlertId()));
      store.setKv('startUsd', String(cfg.startUsd));
      store.setKv('ledgerVersion', LEDGER_VERSION);
      store.setKv('sizing', sizedBy(sizing));
      store.setKv('startedAt', String(Date.now()));
      store.setKv('epoch', randomBytes(4).toString('hex'));
      store.setKv('tgOffset', String(pending.length ? pending[pending.length - 1]!.update_id + 1 : 0));
      store.setCash(cfg.startUsd);
    });
  }

  epoch = store.getKv('epoch') ?? '';
  if (!epoch) {
    epoch = randomBytes(4).toString('hex');
    store.setKv('epoch', epoch);
  }
  void sender();
  for (const row of store.openPositions()) if (row.cardMessageId !== null) enqueue({ kind: 'edit', positionId: row.id });

  const filterDesc = `${cfg.includeStealth && cfg.includeCoiled ? '🧲 Stealth + 🏺 Coiled · ' : ''}score ${cfg.minScore.toFixed(1)}–${cfg.maxScore.toFixed(1)}`;
  if (firstStart) {
    enqueue({
      kind: 'text',
      text: [
        ...(cfg.callUsd > 0
          ? [
              `🏺 Kintsugi Paper v6.0 live with ${usd(cfg.startUsd)} capital and a ${ticket(cfg.callUsd)} per call (${cfg.cashGate ? 'cash-gated' : 'notional bankroll'}; new ledger — cards from any older ledger no longer act).`,
              `Trades both v6.0 accumulation lanes (${filterDesc}) independently for ${ticket(cfg.callUsd)} all-in per call so /stats compares Stealth vs. Coiled head-to-head.`,
            ]
          : [
              `🏺 Kintsugi Paper live with ${usd(cfg.startUsd)} capital (new ledger; cards from any older ledger no longer act).`,
              `Trades ONLY the sweet spot (${filterDesc}): targets ${cfg.supplyPct}% of each call's token supply, cash-gated against available cash. Hopper's Normal/Conviction exits run on 5 s live market samples.`,
            ]),
        `A normal play is sold whole after ${duration(cfg.timeStopMs)} unless it prints ${cfg.timeStopMultiple}× the call by then (plus 1.10× profit floor once 2.5× fills, and ${cfg.doaMinutes}m dead-tape cut). Stop loss −${cfg.stopLossPct}% from the call.`,
        'Each card has a Play chip that switches the bag between Normal and Conviction; /positions lists every bag and /stats shows equity & lane breakdown.',
        `Fills: ${cfg.poolImpact ? "the pool's constant-product price impact for the bag's size, plus " : ''}${cfg.slippageBps / 100}% slippage and a ${cfg.feeBps / 100}% fee per side.`,
      ].join('\n'),
    });
  }

  log({
    type: 'paper-start',
    firstStart,
    ledger: cfg.dbPath,
    scannerDb: cfg.scannerDbPath,
    callUsd: cfg.callUsd,
    supplyPct: cfg.supplyPct,
    sweetSpot,
    sizing: store.getKv('sizing'),
    catchUp,
    cash: store.cash(),
    open: store.openPositions().length,
    alertCursor: store.getKv('alertCursor'),
  });

  void pollTelegram();
  void (async () => {
    for (;;) {
      await refreshDex();
      await exclusive(tick);
      await sleep(cfg.tickMs);
    }
  })();

  createServer((request, response) => {
    const now = Date.now();
    let body: string;
    try {
      body = JSON.stringify({
        ...health,
        sweetSpot,
        callUsd: cfg.callUsd,
        cashGate: cfg.cashGate,
        supplyPct: cfg.supplyPct,
        paperV6: {
          earlyRung,
          doaMinutes: cfg.doaMinutes,
          doaMaxPeakMult: cfg.doaMaxPeakMult,
          timeStopExtendMinGainPct: cfg.timeStopExtendMinGainPct,
          evTierSizing: cfg.evTierSizing,
        },
        uptimeS: Math.round((now - health.startedAt) / 1000),
        cash: store.cash(),
        equity: equity(),
        open: store.openPositions().length,
        totals: store.totals(),
        byLane: store.byLane(),
        scannerTickAgeS: Math.round((now - scanner.scannerTickAt()) / 1000),
      });
    } catch (error) {
      body = JSON.stringify({ ...health, healthError: errorText(error) });
    }
    const ready = now - health.lastTickAt < 120_000 && now - health.lastPollOkAt < 120_000;
    response.writeHead(request.url === '/ready' && !ready ? 503 : 200, { 'content-type': 'application/json' });
    response.end(body);
  }).listen(cfg.healthPort, '127.0.0.1');

  const stop = (): void => {
    log({ type: 'paper-stop' });
    try {
      store.close();
      scanner.close();
    } catch {
      /* closing */
    }
    process.exit(0);
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
}

start().catch(error => {
  log({ type: 'paper-start-error', error: errorText(error) });
  process.exit(1);
});
