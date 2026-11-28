/**
 * Hopper-agent's automatic exits, re-implemented for simulated fills (Hopper-agent/hopper-ts, read 2026-10-16).
 * The numbers and the rules are Hopper's; only the venue is simulated. Sources:
 *   src/tp/ladder.ts         NORMAL_PROFILE, CONVICTION_PROFILE, ladderProgress (switch credit), owedCostRungs
 *   src/tp/auto.ts:486-829   how a ladder is armed: ticket floor, owed cost rung, owed+share rungs, crossed rungs,
 *                            resting rungs kept, re-sized rows cancelled and re-created
 *   src/tp/profit-lock.ts    DEFAULT_PROFIT_LOCK, nextStop; src/tp/lock-manager.ts (H3 first arm, H4 ratchet buffer,
 *                            venue ratchet by updateOrder, size fixed at arm and resized away from the stop, frozen
 *                            under conviction)
 *   src/tp/monitor.ts + flash/resting.ts + runtime.ts:1571-1631  the resting tick: a fixed 15 s timer that places
 *                            new ('arming') rows and sends cancels; resting orders fire on the venue's own feed and
 *                            exit at MARKET (a gap fills at the gap price)
 *   src/invalidation/sell.ts secureCostPlan (under cost: all; deep dump: free; flush slice; tail holds)
 *   src/invalidation/evaluate.ts + monitor.ts  CRASH (venue prints, whole-bag quote, pool draining, drain probe),
 *                            DUMP (DexScreener tape), runner trail, #unbackRestingRungs after an engine sale
 *   runtime.ts:213 + 1015-1053  rungs re-sized 5 s, 60 s and 5 min after a sale (after a reconciled venue fill)
 *   watchdog/order-scheduler.ts  drawdown wakes (10% from the high, again 5% lower at least 10 s later)
 * One price stream per position: the venue prints (the scanner's tape). DexScreener only feeds DUMP and the trail's
 * second leg, as in Hopper; it never becomes the venue price. Fills carry the pool's constant-product impact for the
 * bag's size (reserves from the tape), plus the replay lab's 1% slippage and 1% fee.
 * Deliberate differences: the $10 position-admission floor is not applied; the whole-bag CRASH quote is the
 * constant-product quote on the last print's reserves, so Hopper's "intact" outcome (an index print the pool does not
 * honour) cannot occur on executed trade prints; the resting tick is a 15 s grid on the clock. The 2x time rule, the
 * stop loss and the horizon close are the owner's, not Hopper's.
 */

export type Mode = 'normal' | 'conviction';
export type RungSizing = 'owed' | 'owed+share' | 'share';
export interface Rung { id: string; multiple: number; shareBps: number; sizing: RungSizing }
export interface EarlyRungConfig { multiple: number; shareBps: number }

export interface Profile {
  mode: Mode;
  label: 'Normal' | 'Conviction';
  rungs: readonly Rung[];
  ticketBps: number;
  trailDrops: readonly number[];
  trailPersistMs: number;
  deepDumpOfPeak: number;
  costBackMultiple: number;
  holdAfterCost: boolean;
  lpNetOfPrice: boolean;
  collapseRatio: number | null;
  /** Pool draining needs a tenth of the bag to quote under 75% of the print too (ladder.ts drainProbe). */
  drainProbe: boolean;
  /** The profit lock is on by default for this play (normal), opt-in otherwise (conviction). */
  lockByDefault: boolean;
}

export const NORMAL: Profile = Object.freeze({
  mode: 'normal', label: 'Normal',
  rungs: Object.freeze([
    { id: 'r2_5', multiple: 2.5, shareBps: 5_000, sizing: 'owed' as const },
    { id: 'r4', multiple: 4, shareBps: 1_200, sizing: 'owed+share' as const },
    { id: 'r7', multiple: 7, shareBps: 1_200, sizing: 'owed+share' as const },
    { id: 'r12', multiple: 12, shareBps: 800, sizing: 'owed+share' as const },
    { id: 'r20', multiple: 20, shareBps: 800, sizing: 'owed+share' as const },
  ]),
  ticketBps: 1_000, trailDrops: Object.freeze([0.5, 0.7]), trailPersistMs: 3 * 60_000, deepDumpOfPeak: 0.25,
  costBackMultiple: 1.25, holdAfterCost: false, lpNetOfPrice: false, collapseRatio: null, drainProbe: false, lockByDefault: true,
}) as Profile;

export const CONVICTION: Profile = Object.freeze({
  mode: 'conviction', label: 'Conviction',
  rungs: Object.freeze([
    { id: 'c3', multiple: 3, shareBps: 3_667, sizing: 'owed' as const },
    { id: 'c5', multiple: 5, shareBps: 1_000, sizing: 'owed+share' as const },
    { id: 'c10', multiple: 10, shareBps: 1_000, sizing: 'owed+share' as const },
    { id: 'c20', multiple: 20, shareBps: 1_000, sizing: 'owed+share' as const },
    { id: 'c40', multiple: 40, shareBps: 1_000, sizing: 'owed+share' as const },
    { id: 'c80', multiple: 80, shareBps: 1_000, sizing: 'owed+share' as const },
  ]),
  ticketBps: 1_000, trailDrops: Object.freeze([]), trailPersistMs: 0, deepDumpOfPeak: 0,
  costBackMultiple: 1.1, holdAfterCost: true, lpNetOfPrice: true, collapseRatio: 0.2, drainProbe: true, lockByDefault: false,
}) as Profile;

export function profileOf(mode: Mode): Profile { return mode === 'conviction' ? CONVICTION : NORMAL; }

function earlyRungId(multiple: number): string {
  return `r${String(Math.round(multiple * 100) / 100).replace('.', '_')}`;
}

/** Returns the effective ladder profile for `state`, prepending an optional fixed cost-derisk rung in Normal mode. */
export function effectiveProfile(state: Pick<EngineState, 'mode' | 'earlyRung'>): Profile {
  const base = profileOf(state.mode);
  const early = state.earlyRung;
  if (
    state.mode !== 'normal' ||
    !early ||
    !(early.multiple > 1 && early.multiple < 2.5) ||
    !(early.shareBps > 0 && early.shareBps <= 9_000)
  ) {
    return base;
  }
  const prepended: Rung = {
    id: earlyRungId(early.multiple),
    multiple: early.multiple,
    shareBps: Math.round(early.shareBps),
    sizing: 'share',
  };
  return { ...base, rungs: [prepended, ...base.rungs] };
}

/** Hopper's constants for the rules below (file:line in the header's sources). */
export const RULES = Object.freeze({
  dustRungBps: 25,
  lock: { armMultiple: 1.15, floorOfCost: 1.1, dropFromHigh: 0.15, minStepPct: 2, ratchetSpotBuffer: 0.95, shrinkPct: 0.25, growPct: 10, nearStop: 1.1 },
  trail: { minAgeMs: 60 * 60_000, confirms: 2, confirmGapMs: 20_000, cooldownMs: 15 * 60_000, evidenceMaxAgeMs: 10 * 60_000 },
  crash: { windowMs: 5 * 60_000, drop: 0.5, minGapMs: 3_000, holdMs: 5 * 60_000, holdRefall: 0.9, poolDraining: 0.75, drainProbeShare: 0.1 },
  dump: { minVolUsd: 800, minTxns: 12, maxBuyShare: 0.35, minAccel: 1.5, priceBreak: -0.25, liqBreak: -0.3, liqPriceBreak: -0.1, liqHardBreak: -0.6,
    confirms: 2, confirmGapMs: 20_000, stateMaxAgeMs: 10 * 60_000, cooldownMs: 15 * 60_000 },
  exitLockoutMs: 5 * 60_000,
  secureCostHaircut: 0.95,
  /** The invalidation tick (runtime.ts:1615). */
  assessMs: 15_000,
  /** The resting tick (runtime.ts:1571-1631): new rows are placed, and cancels land, on its next run. */
  restingMs: 15_000,
  /** Re-sizes after a sale (runtime.ts:213 RESIZE_AFTER_SALE_MS); after a venue fill they count from its reconcile. */
  resizeAfterMs: Object.freeze([5_000, 60_000, 5 * 60_000]),
  /** Drawdown wake: 10% under the high since the last new high, again 5% under the last wake and at least 10 s later. */
  wake: { drop: 0.1, further: 0.05, minGapMs: 10_000 },
});

export interface FillModel { feeBps: number; slippageBps: number }

/** The owner's rules on top of Hopper's. */
export interface OwnerRules {
  /** A normal play that has not printed `timeStopMultiple` x its call price within this window is sold whole. */
  timeStopMs: number;
  timeStopMultiple: number;
  /**
   * A print this far under the call price sells whatever still rides (0.4 = -40%): always on a normal play; on a
   * conviction play only until its cost is back, after which the tail rides.
   */
  stopLoss: number;
  /** After this long, whatever still rides is closed at the market so the paper ledger settles (the replay lab's horizon). */
  horizonMs: number;
  /**
   * Hopper's two trailing stops, which the owner turned off on 2026-10-16 ("I do not like trailing stops"): the
   * 1.15x profit lock and the -50%/-70% runner trail. False: they never arm.
   */
  profitLock: boolean;
  runnerTrail: boolean;
  /** Optional fixed partial cost-derisk rung below 2.5x (e.g. 1.9x selling 40%); 0/undefined = legacy Hopper profile. */
  earlyRungMultiple?: number;
  earlyRungShareBps?: number;
  /** Dead-tape DOA invalidation window in minutes (default 30) and max peak multiple (default 1.15). */
  doaMinutes?: number;
  doaMaxPeakMult?: number;
  /** Optional one-shot +90m time-stop grace extension when spot >= +pct% and netFlow > 0 (0/undefined = off). */
  timeStopExtendMinGainPct?: number;
}

export interface DexSample {
  at: number;
  priceUsd: number;
  liquidityUsd: number | null;
  vol5mUsd: number | null;
  vol1hUsd: number | null;
  buys5m: number | null;
  sells5m: number | null;
  priceChange5m: number | null;
  pairAddress: string | null;
  /** Constant-product pool (pump curve, PumpSwap, Raydium AMM/CPMM): USD liquidity follows the square root of price. */
  constantProduct: boolean;
}

/** The pool as the last print left it: what a fill of a given size can get. */
export interface Venue {
  /** The pool's pricing base reserve in whole tokens (virtual for curves); null when unknown (then no impact). */
  reserveBase: number | null;
  /** The pool's real (withdrawable) quote reserve in USD: no sale can take out more. */
  reserveQuoteUsd: number | null;
}

export interface RungFill { id: string; multiple: number; tokens: number; trigger: number; at: number }

/**
 * A rung order. It rests at the venue from `placedAt` (the resting tick after it was created); a cancel lands at
 * `leaveAt` (the row can still fill until then); a re-size cancels and re-creates it at the next resting tick, so the
 * old size rests until `resize.at`.
 */
export interface Resting {
  id: string; multiple: number; trigger: number; tokens: number;
  placedAt: number; leaveAt: number | null; resize: { tokens: number; at: number } | null;
}

export interface LockState {
  /** The stop resting at the venue since `placedAt`; null until the first arm is placed. */
  stop: number | null;
  placedAt: number;
  /** A first arm waiting for its resting tick (ratchets of an arming row ride on the same placement). */
  pending: { stop: number; at: number } | null;
  /** Tokens the stop order sells: free tokens when armed, re-sized only away from the stop. */
  tokens: number;
  /** A re-size away from the stop: cancel and re-create at the same trigger on the next resting tick. */
  resize: { tokens: number; at: number } | null;
  /** Cancelled after an engine sale (oversized, away from the stop): gone at the next resting tick, then re-armed. */
  leaveAt: number | null;
  fired: boolean;
  /** A switch to conviction leaves an armed stop resting, no longer ratcheted or resized (lock-manager.ts:186-195). */
  frozen: boolean;
}

export interface EngineState {
  mode: Mode;
  openedAt: number;
  /** The call's price: the owner's 2x rule and stop loss are measured on it. */
  callPrice: number;
  costUsd: number;
  /** All-in cost per token (impact, slippage and fee included); the ladder's triggers and the lock are multiples of it. */
  avgCost: number;
  /** The bag when the ladder started; the ticket and the rung shares are shares of it. */
  base: number;
  live: number;
  /** Net proceeds of every sale (the trade history's figure). */
  realisedNet: number;
  /** Cumulative net trade flow (buy USD - sell USD) on prints post-call. */
  netFlow: number;
  /** Whether 30m dead-tape invalidation has been judged. */
  deadTapeDone: boolean;
  rungFills: RungFill[];
  resting: Resting[];
  /** Venue high-water mark sampled on assess ticks (Hopper's particlePeak); 0 until the first assess seeds it. */
  peak: number;
  seeded: boolean;
  lastSpot: number;
  lastSpotAt: number;
  lastAssessAt: number;
  /** The next regular 15 s assess (a fixed grid; wakes add assesses without moving it). */
  nextTickAt: number;
  venue: Venue;
  hit2xAt: number | null;
  timeStopDone: boolean;
  /** Whether the one-shot +90m green-flow time-stop grace extension has been granted. */
  timeStopExtended?: boolean;
  /** Optional fixed cost-derisk rung below 2.5x for Normal mode. */
  earlyRung?: EarlyRungConfig | null;
  lock: LockState;
  trail: null | { venueHigh: number; dexHigh: number | null; step: number; belowSince: number | null; confirms: number[]; lastStepAt: number | null; lastDexBelowAt: number | null };
  crash: { prints: Array<[number, number]>; heldUntil: number; heldPrice: number | null };
  dump: { prev: DexSample | null; liqAnchor: number | null; anchorPrice: number | null; candidateAt: number | null; cooldownUntil: number };
  exitLockoutUntil: number;
  /** When the ladder is re-sized next (after a fill or a sale); empty when nothing is due. */
  replanAts: number[];
  wake: { high: number; mark: { price: number; at: number } | null };
  closed: boolean;
}

export interface Sale {
  at: number;
  reason: string;
  tokens: number;
  /** Fill price before fees, USD per token (impact and slippage included). */
  price: number;
  grossUsd: number;
  feeUsd: number;
  netUsd: number;
  rungId?: string;
}

export interface PrintFlow {
  side?: 1 | -1 | number;
  quoteUsd?: number | null;
}

const bps = (value: number): number => value / 10_000;

/** A window as the owner reads it: "3 h", "90 min". */
export function duration(ms: number): string {
  const minutes = Math.round(ms / 60_000);
  return minutes % 60 === 0 ? `${minutes / 60} h` : `${minutes} min`;
}

/** The first resting tick strictly after `at` (Hopper's 15 s resting timer, on the clock). */
export function nextRestingTick(at: number): number {
  return (Math.floor(at / RULES.restingMs) + 1) * RULES.restingMs;
}

/** Average price per token of buying `tokens` out of a constant-product pool at `price`, before slippage and fee. */
export function buyImpact(tokens: number, reserveBase: number | null): number {
  if (reserveBase === null || !(reserveBase > 0)) return 1;
  return tokens < reserveBase ? reserveBase / (reserveBase - tokens) : Infinity;
}

/** Average price per token of selling `tokens` into the pool at `price`, relative to the price. */
export function sellImpact(tokens: number, reserveBase: number | null): number {
  if (reserveBase === null || !(reserveBase > 0)) return 1;
  return reserveBase / (reserveBase + tokens);
}

/** What buying `tokens` at the call costs all-in: impact and slippage on the price, the fee on top. */
export function spendForTokens(tokens: number, callPrice: number, fills: FillModel, reserveBase: number | null = null): number {
  return tokens * callPrice * buyImpact(tokens, reserveBase) * (1 + bps(fills.slippageBps)) / (1 - bps(fills.feeBps));
}

/**
 * Opens a paper position at the call. With `tokens`, buys exactly that many (the owner's size) and works out the
 * cost; with `spendUsd`, spends that much all-in (constant product when the reserve is known). The ladder is created
 * at once and rests from the next resting tick.
 */
export function openPosition(input: { at: number; callPrice: number; spendUsd?: number; tokens?: number; mode?: Mode; venue?: Venue; earlyRung?: EarlyRungConfig | null }, fills: FillModel): EngineState {
  const venue = input.venue ?? { reserveBase: null, reserveQuoteUsd: null };
  let tokens: number;
  let spend: number;
  if (input.tokens !== undefined) {
    tokens = input.tokens;
    spend = spendForTokens(tokens, input.callPrice, fills, venue.reserveBase);
  } else {
    spend = input.spendUsd ?? 0;
    const quoteIn = spend * (1 - bps(fills.feeBps)) / (1 + bps(fills.slippageBps));
    const B = venue.reserveBase;
    tokens = B !== null && B > 0 ? B * quoteIn / (input.callPrice * B + quoteIn) : quoteIn / input.callPrice;
  }
  const state: EngineState = {
    mode: input.mode ?? 'normal', openedAt: input.at, callPrice: input.callPrice, costUsd: spend, avgCost: spend / tokens,
    base: tokens, live: tokens, realisedNet: 0, netFlow: 0, deadTapeDone: false, rungFills: [], resting: [], peak: 0, seeded: false, lastSpot: input.callPrice, lastSpotAt: input.at, lastAssessAt: input.at,
    nextTickAt: input.at + RULES.assessMs, venue: { ...venue }, hit2xAt: null, timeStopDone: false,
    ...(input.earlyRung ? { earlyRung: { ...input.earlyRung } } : {}),
    lock: { stop: null, placedAt: 0, pending: null, tokens: 0, resize: null, leaveAt: null, fired: false, frozen: false }, trail: null,
    crash: { prints: [], heldUntil: 0, heldPrice: null }, dump: { prev: null, liqAnchor: null, anchorPrice: null, candidateAt: null, cooldownUntil: 0 },
    exitLockoutUntil: 0, replanAts: [], wake: { high: input.callPrice, mark: null }, closed: false,
  };
  replan(state, input.callPrice, input.at);
  return state;
}

// ---------------------------------------------------------------------------------------------------------------
// The ladder (src/tp/ladder.ts + src/tp/auto.ts armLadder)
// ---------------------------------------------------------------------------------------------------------------

/** Proceeds of the filled rungs priced at their triggers (ladder.ts rungProceedsUsd). */
export function rungProceeds(state: EngineState): number {
  return state.rungFills.reduce((sum, fill) => sum + fill.tokens * fill.trigger, 0);
}

/** realisedUsd as the exit rules read it: the history's figure, raised to the rungs' proceeds at their triggers. */
export function realisedEff(state: EngineState): number {
  return Math.max(state.realisedNet, rungProceeds(state));
}

/** The share of the base a filled rung sold, rounded up (ladder.ts soldBpsOf). */
function soldBps(state: EngineState, fill: RungFill): number {
  return state.base > 0 ? Math.min(10_000, Math.max(0, Math.ceil(fill.tokens * 10_000 / state.base - 1e-9))) : 0;
}

/** ladderProgress: which rungs of the play are spent, and each unspent rung's share after the other play's credit. */
export function ladderProgress(state: EngineState, profile: Profile): { spent: Set<string>; sizeBps: Map<string, number> } {
  const own = new Set<string>();
  const byOther = new Set<string>();
  let otherBps = 0;
  for (const fill of state.rungFills) {
    if (profile.rungs.some(rung => rung.id === fill.id)) { own.add(fill.id); continue; }
    otherBps += soldBps(state, fill);
    for (const rung of profile.rungs) if (rung.multiple <= fill.multiple) byOther.add(rung.id);
  }
  const spent = new Set<string>([...own, ...byOther]);
  const sizeBps = new Map<string, number>();
  if (otherBps === 0 && byOther.size === 0) {
    for (const rung of profile.rungs) if (!spent.has(rung.id)) sizeBps.set(rung.id, rung.shareBps);
    return { spent, sizeBps };
  }
  const paidByOther = [...byOther].filter(id => !own.has(id));
  let credit = Math.max(0, otherBps - profile.rungs.filter(rung => paidByOther.includes(rung.id)).reduce((sum, rung) => sum + rung.shareBps, 0));
  for (const rung of profile.rungs) {
    if (spent.has(rung.id)) continue;
    const take = Math.min(rung.shareBps, credit);
    credit -= take;
    sizeBps.set(rung.id, rung.shareBps - take);
  }
  for (const [id, size] of sizeBps) if (size > 0 && size < RULES.dustRungBps) sizeBps.set(id, 0);
  return { spent, sizeBps };
}

/** The floor no rung rests on: the 10% ticket, lifted for a play that holds once the history shows the cost back. */
export function floorTokens(state: EngineState, profile: Profile = profileOf(state.mode)): number {
  if (profile.holdAfterCost && state.realisedNet >= state.costUsd) return 0;
  return state.base * bps(profile.ticketBps);
}

/** Rungs resting now and not being cancelled. */
const standing = (state: EngineState): Resting[] => state.resting.filter(rung => rung.leaveAt === null);

/**
 * Re-arms the ladder for the current play at `spot` (armLadder with replaceAutomatic). A rung the market is at or
 * past is not armed (auto.ts:771) unless it already rests (auto.ts:712-742; owedCostRungs never calls a resting rung
 * crossed). A resting rung of unchanged size stays as it is; one whose size changed is cancelled and re-created at
 * the next resting tick (its old size rests until then); one no longer wanted is cancelled at the next resting tick;
 * a new one rests from the next resting tick.
 */
export function replan(state: EngineState, spot: number, at: number): void {
  const profile = effectiveProfile(state);
  const { spent, sizeBps } = ladderProgress(state, profile);
  const resting = new Map(standing(state).map(rung => [rung.id, rung]));
  let available = Math.max(0, state.live - floorTokens(state, profile));
  // owedCostRungs: what still brings costBackMultiple x the money spent back, on the lowest rung the market has not passed.
  let owed = Math.max(0, profile.costBackMultiple * state.costUsd - Math.max(state.realisedNet, rungProceeds(state)));
  let owedAvailable = available;
  const crossed = (rung: Rung): boolean => spot >= state.avgCost * rung.multiple && !resting.has(rung.id);
  const owedPlan = new Map<string, { tokens: number; crossed: boolean }>();
  for (const rung of profile.rungs) {
    if (spent.has(rung.id)) continue;
    const trigger = state.avgCost * rung.multiple;
    if (rung.sizing === 'share') {
      if (crossed(rung)) { owedPlan.set(rung.id, { tokens: 0, crossed: true }); continue; }
      const plannedShare = Math.min(state.base * bps(sizeBps.get(rung.id) ?? rung.shareBps), owedAvailable);
      owedPlan.set(rung.id, { tokens: 0, crossed: false });
      if (plannedShare > 0 && plannedShare / state.base * 10_000 >= RULES.dustRungBps) {
        owed = Math.max(0, owed - plannedShare * trigger);
        owedAvailable -= plannedShare;
      }
      continue;
    }
    if (!(owed > 0)) { owedPlan.set(rung.id, { tokens: 0, crossed: false }); continue; }
    if (crossed(rung)) { owedPlan.set(rung.id, { tokens: 0, crossed: true }); continue; }
    let tokens = Math.min(owed / trigger, owedAvailable);
    if (tokens <= 0 || tokens / state.base * 10_000 < RULES.dustRungBps) tokens = 0;
    owedPlan.set(rung.id, { tokens, crossed: false });
    owed -= tokens * trigger;
    owedAvailable -= tokens;
  }
  const tick = nextRestingTick(at);
  const next: Resting[] = state.resting.filter(rung => rung.leaveAt !== null);
  for (const rung of profile.rungs) {
    const plan = owedPlan.get(rung.id);
    if (plan?.crossed || crossed(rung)) continue;
    const owedTokens = plan?.tokens ?? 0;
    const shareTokens = rung.sizing === 'owed' ? 0 : state.base * bps(sizeBps.get(rung.id) ?? 0);
    const want = owedTokens + shareTokens;
    if (spent.has(rung.id) || want <= 0) continue;
    const amount = Math.min(want, available);
    const trimmedToDust = owedTokens === 0 && amount > 0 && amount < want && amount / state.base * 10_000 < RULES.dustRungBps;
    if (amount <= 0 || trimmedToDust) continue;
    available -= amount;
    const have = resting.get(rung.id);
    resting.delete(rung.id);
    if (!have) { next.push({ id: rung.id, multiple: rung.multiple, trigger: state.avgCost * rung.multiple, tokens: amount, placedAt: tick, leaveAt: null, resize: null }); continue; }
    const size = have.resize?.tokens ?? have.tokens;
    if (Math.abs(size - amount) <= amount * 1e-6) { next.push(have); continue; }
    // Not yet placed: re-sized in place; resting: cancel and re-create on the next resting tick.
    next.push(have.placedAt > at ? { ...have, tokens: amount, resize: null } : { ...have, resize: { tokens: amount, at: tick } });
  }
  for (const gone of resting.values()) next.push({ ...gone, leaveAt: Math.min(tick, gone.resize?.at ?? tick), resize: null });
  state.resting = next;
}

/** Orders, lock changes and re-sizes that have come due by `at` (the resting tick's work, and runtime's re-size timers). */
function settle(state: EngineState, at: number): void {
  const lock = state.lock;
  if (lock.leaveAt !== null && at >= lock.leaveAt) { lock.stop = null; lock.pending = null; lock.tokens = 0; lock.resize = null; lock.leaveAt = null; }
  if (lock.pending && at >= lock.pending.at) { lock.stop = lock.pending.stop; lock.placedAt = lock.pending.at; lock.pending = null; }
  if (lock.resize && at >= lock.resize.at) { lock.tokens = lock.resize.tokens; lock.resize = null; }
  if (state.resting.some(rung => (rung.leaveAt !== null && at >= rung.leaveAt) || (rung.resize !== null && at >= rung.resize.at))) {
    state.resting = state.resting
      .filter(rung => rung.leaveAt === null || at < rung.leaveAt)
      .map(rung => (rung.resize !== null && at >= rung.resize.at ? { ...rung, tokens: rung.resize.tokens, placedAt: rung.resize.at, resize: null } : rung));
  }
  while (!state.closed && state.replanAts.length && at >= state.replanAts[0]!) {
    const due = state.replanAts.shift()!;
    replan(state, state.lastSpot, due);
  }
}

/** A sale or a fill restarts the re-size timers (runtime.ts dropSoldBag): +5 s, +60 s, +5 min from `from`. */
function scheduleResize(state: EngineState, from: number): void {
  if (!state.closed) state.replanAts = RULES.resizeAfterMs.map(delay => from + delay);
}

/**
 * After an engine sale (#unbackRestingRungs, invalidation/monitor.ts:833-886): rungs are cancelled from the highest
 * multiple down until what rests fits the balance above the ticket; an oversized lock is cancelled (re-armed sized on
 * a later tick) unless the market is within 10% of its stop. Cancels land on the next resting tick (the rows can
 * fill until then); the ladder is re-sized 5 s, 60 s and 5 min later.
 */
function unbackAfterSale(state: EngineState, at: number, spot: number): void {
  const profile = effectiveProfile(state);
  const allowed = Math.max(0, state.live - floorTokens(state, profile));
  const tick = nextRestingTick(at);
  let resting = standing(state).reduce((sum, rung) => sum + rung.tokens, 0);
  for (const rung of standing(state).sort((a, b) => b.multiple - a.multiple)) {
    if (resting <= allowed + 1e-12) break;
    rung.leaveAt = tick;
    resting -= rung.tokens;
  }
  const lock = state.lock;
  const stop = lock.pending?.stop ?? lock.stop;
  if (!lock.fired && lock.leaveAt === null && stop !== null && lock.tokens > allowed + 1e-12 && spot > stop * RULES.lock.nearStop) lock.leaveAt = tick;
  scheduleResize(state, at);
}

// ---------------------------------------------------------------------------------------------------------------
// Sales
// ---------------------------------------------------------------------------------------------------------------

/**
 * A market sale of `tokens` at the venue `price`: the pool's constant-product impact for the size, slippage, capped
 * at the pool's real quote reserve, less the fee.
 */
function sell(state: EngineState, at: number, reason: string, tokens: number, price: number, fills: FillModel, rung?: Resting): Sale | undefined {
  const amount = Math.min(tokens, state.live);
  if (!(amount > 0) || !(price > 0)) return undefined;
  let fill = price * sellImpact(amount, state.venue.reserveBase) * (1 - bps(fills.slippageBps));
  let grossUsd = amount * fill;
  const cap = state.venue.reserveQuoteUsd;
  if (cap !== null && cap > 0 && grossUsd > cap) { grossUsd = cap; fill = grossUsd / amount; }
  const feeUsd = grossUsd * bps(fills.feeBps);
  state.live -= amount;
  state.realisedNet += grossUsd - feeUsd;
  if (rung) state.rungFills.push({ id: rung.id, multiple: rung.multiple, tokens: amount, trigger: rung.trigger, at });
  if (state.live <= state.base * 1e-9) { state.live = 0; state.closed = true; }
  return { at, reason, tokens: amount, price: fill, grossUsd, feeUsd, netUsd: grossUsd - feeUsd, ...(rung ? { rungId: rung.id } : {}) };
}

/** secureCostPlan (src/invalidation/sell.ts:103-166) at `price`. */
export function secureCostPlan(state: EngineState, price: number): { kind: 'all'; reason: string } | { kind: 'free'; tokens: number } | { kind: 'slice'; tokens: number } | { kind: 'none'; reason: string } {
  const profile = profileOf(state.mode);
  const realised = realisedEff(state);
  if (profile.holdAfterCost && realised >= state.costUsd) return { kind: 'none', reason: 'tail_holds' };
  if (!(price > 0) || price < state.avgCost) {
    const stillCovers = profile.holdAfterCost && price > 0 && realised + state.live * price >= state.costUsd;
    if (!stillCovers) return { kind: 'all', reason: 'under_cost' };
  }
  const ticket = state.base * bps(profile.ticketBps);
  const free = Math.max(0, state.live - ticket);
  if (profile.deepDumpOfPeak > 0 && state.peak > 0 && price <= state.peak * profile.deepDumpOfPeak) {
    return free > 0 ? { kind: 'free', tokens: free } : { kind: 'none', reason: 'nothing_free' };
  }
  const shortfall = state.costUsd - realised;
  if (shortfall <= 0) return { kind: 'none', reason: 'cost_secured' };
  if (free <= 0) return { kind: 'none', reason: 'nothing_free' };
  return { kind: 'slice', tokens: Math.min(shortfall / (price * RULES.secureCostHaircut), free) };
}

function executePlan(state: EngineState, at: number, plan: ReturnType<typeof secureCostPlan>, price: number, label: string, fills: FillModel): Sale | undefined {
  if (plan.kind === 'none') return undefined;
  const tokens = plan.kind === 'all' ? state.live : plan.tokens;
  const reason = plan.kind === 'all' ? `${label}: ${plan.reason.replace('_', ' ')}` : plan.kind === 'free' ? `${label}: deep dump` : `${label}: secure cost`;
  return sell(state, at, reason, tokens, price, fills);
}

// ---------------------------------------------------------------------------------------------------------------
// Prints: resting orders fill on every trade print (rungs and the lock rest at the venue)
// ---------------------------------------------------------------------------------------------------------------

/**
 * One venue print. Resting rungs and the stop that rested at its time fire on it and exit at market (the print, with
 * the size's impact); a print older than the newest one never moves the spot back. The owner's stop loss rests at
 * the venue too.
 */
export function onPrint(state: EngineState, at: number, price: number, fills: FillModel, owner: OwnerRules, venue?: Venue, flow?: PrintFlow): Sale[] {
  if (state.closed || !(price > 0)) return [];
  const newest = at >= state.lastSpotAt;
  if (newest && venue) state.venue = { ...venue };
  settle(state, at);
  if (newest) state.peak = Math.max(state.peak, price);
  if (flow?.side && flow.quoteUsd && flow.quoteUsd > 0 && at >= state.openedAt) {
    const delta = flow.side === 1 ? flow.quoteUsd : flow.side === -1 ? -flow.quoteUsd : 0;
    state.netFlow = (state.netFlow ?? 0) + delta;
  }
  const sales: Sale[] = [];
  const effectiveTimeStopMs = owner.timeStopMs + (state.timeStopExtended ? 90 * 60_000 : 0);
  if (state.hit2xAt === null && at <= state.openedAt + effectiveTimeStopMs && price >= owner.timeStopMultiple * state.callPrice) state.hit2xAt = at;
  // Rungs resting at that time and at or under the print fill, lowest first, at market.
  const crossed = state.resting
    .filter(rung => price >= rung.trigger && at >= rung.placedAt && (rung.leaveAt === null || at < rung.leaveAt))
    .sort((a, b) => a.multiple - b.multiple);
  let venueFill = false;
  for (const rung of crossed) {
    if (state.closed || !state.resting.some(resting => resting.id === rung.id)) continue;
    const sale = sell(state, at, `${rung.multiple}x rung`, rung.tokens, Math.max(rung.trigger, price), fills, rung);
    state.resting = state.resting.filter(resting => resting.id !== rung.id);
    if (sale) { sales.push(sale); venueFill = true; }
  }
  // The stop rests at the venue from its resting tick: a print at or under it sells the order's tokens at market,
  // capped at the balance.
  const lock = state.lock;
  if (!state.closed && lock.stop !== null && !lock.fired && at >= lock.placedAt && price <= lock.stop) {
    lock.fired = true;
    lock.pending = null;
    lock.resize = null;
    lock.leaveAt = null;
    const sale = sell(state, at, 'profit lock', Math.min(lock.tokens, state.live), price, fills);
    if (sale) { sales.push(sale); venueFill = true; }
  }
  let marketSale = false;
  // Post-2.5x rung profit floor: once 2.5x filled, floor remaining balance at 1.10x avgCost
  if (!state.closed && state.mode === 'normal' && state.rungFills.some(r => r.multiple >= 2.5) && price <= state.avgCost * 1.10) {
    const sale = sell(state, at, 'post-2.5x profit floor', state.live, price, fills);
    if (sale) { sales.push(sale); marketSale = true; }
  }
  // The owner's stop loss, from the call price. A conviction play whose cost is back keeps its tail.
  const tailRides = profileOf(state.mode).holdAfterCost && realisedEff(state) >= state.costUsd;
  if (!state.closed && !tailRides && owner.stopLoss > 0 && price <= state.callPrice * (1 - owner.stopLoss)) {
    const sale = sell(state, at, `stop loss -${Math.round(owner.stopLoss * 100)}%`, state.live, price, fills);
    if (sale) { sales.push(sale); marketSale = true; }
  }
  if (newest) { state.lastSpot = price; state.lastSpotAt = at; }
  // A venue fill is reconciled on the next resting tick and re-sized from there; a market sale from now.
  if (marketSale) scheduleResize(state, at);
  else if (venueFill) scheduleResize(state, nextRestingTick(at));
  return sales;
}

/**
 * Whether a print wakes the position for an extra assess (watchdog/order-scheduler.ts:584-631): 10% under the high
 * since the last new high, then again only 5% under the last wake and at least 10 s after it; a new high clears the
 * mark. Only a print newer than the last assess can wake.
 */
export function wakeOn(state: EngineState, at: number, price: number): boolean {
  if (state.closed || !(price > 0)) return false;
  const wake = state.wake;
  if (price > wake.high) { wake.high = price; wake.mark = null; }
  if (at <= state.lastAssessAt) return false;
  const due = wake.mark === null
    ? price <= wake.high * (1 - RULES.wake.drop)
    : price <= wake.mark.price * (1 - RULES.wake.further) && at - wake.mark.at >= RULES.wake.minGapMs;
  if (due) wake.mark = { price, at };
  return due;
}

// ---------------------------------------------------------------------------------------------------------------
// Assess ticks (Hopper's 15 s invalidation tick and wakes): lock, trail, DUMP state, CRASH, then one fire
// ---------------------------------------------------------------------------------------------------------------

function lockEnabled(state: EngineState): boolean {
  return !state.lock.fired && !state.lock.frozen && profileOf(state.mode).lockByDefault;
}

/**
 * ProfitLockManager.advance (lock-manager.ts:151-336). First arm (H3) creates an arming row placed on the next
 * resting tick. A ratchet (H4) of a resting stop moves it at once (Flash updateOrder inside the tick); of an arming
 * row, it rides that row's placement. A tick that ratcheted does not re-size; otherwise, away from the stop, a size
 * drift cancels and re-creates the row at the same trigger on the next resting tick (an arming row re-sizes in
 * place). Nothing free above the ticket: the row keeps its size.
 */
function advanceLock(state: EngineState, at: number, spot: number): void {
  if (!lockEnabled(state)) return;
  const { armMultiple, floorOfCost, dropFromHigh, minStepPct, ratchetSpotBuffer, shrinkPct, growPct, nearStop } = RULES.lock;
  const lock = state.lock;
  if (lock.leaveAt !== null) return;
  const high = Math.max(state.peak, spot);
  const cost = state.avgCost;
  const free = Math.max(0, state.live - state.base * bps(profileOf(state.mode).ticketBps));
  const current = lock.pending?.stop ?? lock.stop;
  const candidate = Math.max(high * (1 - dropFromHigh), floorOfCost * cost);
  if (current === null) {
    if (high < armMultiple * cost || free <= 0) return;
    if (spot > candidate) { lock.pending = { stop: candidate, at: nextRestingTick(at) }; lock.tokens = free; } // H3: never armed under the market
    return;
  }
  if (candidate >= current * (1 + minStepPct / 100) && candidate < spot * ratchetSpotBuffer) {
    if (lock.pending) lock.pending = { ...lock.pending, stop: candidate };
    else lock.stop = candidate;
    return;
  }
  if (free <= 0) return;
  const size = lock.resize?.tokens ?? lock.tokens;
  if (!(free < size * (1 - shrinkPct / 100) || free > size * (1 + growPct / 100))) return;
  if (lock.pending) { lock.tokens = free; return; }
  if (spot > current * nearStop) lock.resize = { tokens: free, at: nextRestingTick(at) };
}

/**
 * The trail's evidence, advanced on every assess tick before anything fires (monitor.ts:447; evaluate.ts
 * advanceRunner). A candidate needs BOTH the venue print and the Dex price under the step's line; a tick without a
 * Dex price is never a candidate, it only carries the evidence (belowSince, confirms) while the venue print stays
 * under the line and the last joint candidate is under ten minutes old. Returns whether a step is ripe: two
 * confirms 20 s apart, held for the persistence window, and the runner cooldown since the last step over.
 */
function advanceTrailState(state: EngineState, at: number, spot: number, dex: number | null): boolean {
  const profile = profileOf(state.mode);
  if (profile.trailDrops.length === 0) { state.trail = null; return false; }
  if (state.trail === null) {
    // Arms once the history shows the cost back, the holding is an hour old, and a Dex price exists.
    if (state.realisedNet >= state.costUsd && at - state.openedAt >= RULES.trail.minAgeMs && dex !== null) {
      state.trail = { venueHigh: spot, dexHigh: dex, step: 0, belowSince: null, confirms: [], lastStepAt: null, lastDexBelowAt: null };
    }
    return false;
  }
  const trail = state.trail;
  if (spot > trail.venueHigh) { trail.venueHigh = spot; trail.step = 0; trail.belowSince = null; trail.confirms = []; trail.lastDexBelowAt = null; }
  if (dex !== null) trail.dexHigh = trail.dexHigh === null ? dex : Math.max(trail.dexHigh, dex);
  if (trail.step >= profile.trailDrops.length) return false;
  const drop = profile.trailDrops[trail.step]!;
  const venueBelow = spot <= trail.venueHigh * (1 - drop);
  const reset = (): false => { trail.belowSince = null; trail.confirms = []; trail.lastDexBelowAt = null; return false; };
  if (dex === null || trail.dexHigh === null) {
    // Carry only: no confirm is added and nothing fires on a tick without a Dex price.
    const carried = venueBelow && trail.lastDexBelowAt !== null && at - trail.lastDexBelowAt <= RULES.trail.evidenceMaxAgeMs;
    return carried ? false : reset();
  }
  if (!(venueBelow && dex <= trail.dexHigh * (1 - drop))) return reset();
  trail.lastDexBelowAt = at; // the last JOINT candidate
  trail.belowSince = trail.belowSince ?? at;
  if (trail.confirms.length === 0 || at - trail.confirms[trail.confirms.length - 1]! >= RULES.trail.confirmGapMs) trail.confirms.push(at);
  if (trail.confirms.length < RULES.trail.confirms || at - trail.belowSince < profile.trailPersistMs) return false;
  return !(trail.lastStepAt !== null && at - trail.lastStepAt < RULES.trail.cooldownMs);
}

/** A ripe trail step sells half of what is above the ticket at the first line and the rest at the second. */
function fireTrail(state: EngineState, at: number, spot: number, fills: FillModel): Sale | undefined {
  const trail = state.trail;
  const profile = profileOf(state.mode);
  if (!trail || trail.step >= profile.trailDrops.length) return undefined;
  const drop = profile.trailDrops[trail.step]!;
  const free = Math.max(0, state.live - state.base * bps(profile.ticketBps));
  const step = trail.step;
  trail.step += 1;
  trail.lastStepAt = at;
  trail.belowSince = null;
  trail.confirms = [];
  if (free <= 0) return undefined;
  const tokens = step === 0 && profile.trailDrops.length > 1 ? free / 2 : free;
  const sale = sell(state, at, `trail -${Math.round(drop * 100)}%`, tokens, spot, fills);
  if (sale && !state.closed) state.exitLockoutUntil = at + RULES.exitLockoutMs;
  return sale;
}

/**
 * Whether a print would sell the bag whole under its cost (monitor.ts #sellsWholeUnderCost): a normal play under
 * its average entry; a conviction play only while its cost is not back and what came back plus the bag at this
 * price no longer covers it. Only this lets a crash through the five-minute post-sale lockout and the held window.
 */
function sellsWholeUnderCost(state: EngineState, price: number): boolean {
  const profile = profileOf(state.mode);
  if (!(price < state.avgCost)) return false;
  if (!profile.holdAfterCost) return true;
  const realised = realisedEff(state);
  return realised < state.costUsd && realised + state.live * price < state.costUsd;
}

/**
 * CRASH (evaluate.ts + monitor.ts:1360-1480): a print at or under half the 5-minute reference. The whole-bag quote
 * (constant product on the print's reserves) decides: at or under 75% of the print the pool is draining and all is
 * sold (a conviction play also needs a tenth of the bag to quote that low: the drain probe); else conviction's
 * collapse (a fifth of the reference) sells all; else the secure-cost plan at the quote.
 */
function judgeCrash(state: EngineState, at: number, spot: number, fills: FillModel): { sale?: Sale; ended: boolean } {
  const { windowMs, drop, minGapMs, holdMs, holdRefall, poolDraining, drainProbeShare } = RULES.crash;
  state.crash.prints = state.crash.prints.filter(([printAt]) => at - printAt <= windowMs);
  state.crash.prints.push([at, spot]);
  const reference = state.crash.prints.filter(([printAt]) => printAt <= at - minGapMs).reduce((max, [, price]) => Math.max(max, price), 0);
  if (!(reference > 0) || spot > reference * (1 - drop)) return { ended: false };
  const profile = profileOf(state.mode);
  // Only a crash that sells ends the tick (monitor.ts:504): a lockout, a hold or a re-hold lets DUMP and the trail run.
  const wholeUnderCost = sellsWholeUnderCost(state, spot);
  if (at < state.exitLockoutUntil && !wholeUnderCost) return { ended: false };
  // A crash held because the cost is banked is not re-judged for five minutes unless the print falls another 10%.
  if (at < state.crash.heldUntil && state.crash.heldPrice !== null && spot > state.crash.heldPrice * holdRefall && !wholeUnderCost) return { ended: false };
  const quote = spot * sellImpact(state.live, state.venue.reserveBase);
  let plan: ReturnType<typeof secureCostPlan> | null = null;
  if (quote <= spot * poolDraining) {
    const probe = spot * sellImpact(state.live * drainProbeShare, state.venue.reserveBase);
    if (!profile.drainProbe || probe <= spot * poolDraining) plan = { kind: 'all', reason: 'pool_draining' };
  }
  if (plan === null && profile.collapseRatio !== null && spot <= reference * profile.collapseRatio) plan = { kind: 'all', reason: 'collapse' };
  plan = plan ?? secureCostPlan(state, quote);
  if (plan.kind === 'none') {
    state.crash.heldUntil = at + holdMs;
    state.crash.heldPrice = spot;
    return { ended: false };
  }
  const sale = executePlan(state, at, plan, spot, 'crash', fills);
  if (sale && !state.closed) state.exitLockoutUntil = at + RULES.exitLockoutMs;
  return { sale, ended: sale !== undefined };
}

/** Two DexScreener reads of the same window: nothing in the tape moved (monitor.ts tapeSampleChanged). */
function sameTape(a: DexSample, b: DexSample): boolean {
  return a.priceUsd === b.priceUsd && a.liquidityUsd === b.liquidityUsd && a.vol5mUsd === b.vol5mUsd && a.vol1hUsd === b.vol1hUsd
    && a.buys5m === b.buys5m && a.sells5m === b.sells5m && a.priceChange5m === b.priceChange5m;
}

function clearDump(state: EngineState): void {
  state.dump.candidateAt = null; state.dump.liqAnchor = null; state.dump.anchorPrice = null;
}

/**
 * DUMP's state on the DexScreener tape (evaluate.ts advanceState/applyTapeTick, dumpGates; monitor.ts:391-487),
 * advanced before CRASH every tick. Returns the plan of a confirmed DUMP (fired after CRASH, if CRASH did not sell).
 */
function advanceDump(state: EngineState, at: number, spot: number, dex: DexSample | null): { plan: ReturnType<typeof secureCostPlan> } | null {
  const rules = RULES.dump;
  const dump = state.dump;
  if (dex === null) return null;
  const prev = dump.prev;
  // The same sample again changes nothing; an unchanged tape refreshes the prior's time (recordTick) and counts nothing.
  if (prev !== null && dex.at === prev.at) return null;
  if (prev !== null && sameTape(prev, dex)) { dump.prev = { ...prev, at: dex.at }; return null; }
  dump.prev = dex;
  // Without a prior sample, or after one older than ten minutes, there is nothing to measure against: just store it.
  if (prev === null || dex.at - prev.at > rules.stateMaxAgeMs) { clearDump(state); return null; }
  const vol5m = dex.vol5mUsd ?? 0;
  // Unknown buys or sells: no transaction count, and the count and share gates fail (evaluate.ts:279-284).
  const txns = dex.buys5m === null || dex.sells5m === null ? null : dex.buys5m + dex.sells5m;
  const buyShare = txns === null ? null : (dex.buys5m! + 2) / (txns + 4);
  // Unknown 1-hour volume: acceleration unknown, and the gate fails.
  const prior = dex.vol1hUsd === null ? null : (dex.vol1hUsd - vol5m) / 11;
  const accel = prior === null ? null : prior > 0 ? vol5m / prior : vol5m > 0 ? Infinity : 0;
  const bagUsd = state.live * spot;
  const m5 = (dex.priceChange5m ?? 0) / 100;
  // The baseline is the anchor taken at the first candidate (the sample BEFORE it), else the prior sample.
  const anchorLiq = dump.liqAnchor ?? prev.liquidityUsd;
  const anchorPrice = dump.anchorPrice ?? prev.priceUsd;
  let liqDelta: number | null = null;
  if (dex.liquidityUsd !== null && anchorLiq !== null && anchorLiq > 0) {
    liqDelta = dex.liquidityUsd / anchorLiq - 1;
    // Conviction judges liquidity net of the price move on constant-product pools (USD liquidity follows sqrt(price)).
    if (profileOf(state.mode).lpNetOfPrice && dex.constantProduct && anchorPrice > 0 && dex.priceUsd > 0) {
      liqDelta = dex.liquidityUsd / (anchorLiq * Math.sqrt(dex.priceUsd / anchorPrice)) - 1;
    }
  }
  const liqBreak = liqDelta !== null && (liqDelta <= rules.liqHardBreak || (liqDelta <= rules.liqBreak && m5 <= rules.liqPriceBreak));
  const priceBreak = m5 <= rules.priceBreak;
  const candidate = txns !== null && buyShare !== null && vol5m >= Math.max(rules.minVolUsd, bagUsd) && txns >= rules.minTxns && buyShare <= rules.maxBuyShare
    && accel !== null && accel >= rules.minAccel && (priceBreak || liqBreak);
  if (!candidate) { clearDump(state); return null; }
  if (dump.candidateAt === null) {
    dump.candidateAt = dex.at;
    dump.liqAnchor = prev.liquidityUsd;
    dump.anchorPrice = prev.priceUsd;
    return null;
  }
  if (dex.at - dump.candidateAt < rules.confirmGapMs) return null;
  // Confirmed. A liquidity break sells all; a price break sizes by the secure-cost plan at the venue spot.
  const plan: ReturnType<typeof secureCostPlan> = liqBreak ? { kind: 'all', reason: 'liquidity_break' } : secureCostPlan(state, spot);
  // Inside the cooldown only a plan that sells it all goes out; the count keeps building.
  if (at < dump.cooldownUntil && plan.kind !== 'all') return null;
  return { plan };
}

/** A confirmed DUMP fires (monitor.ts:458-560): the count resets; the five-minute post-sale lockout blocks the sale. */
function fireDump(state: EngineState, at: number, spot: number, plan: ReturnType<typeof secureCostPlan>, fills: FillModel): Sale | undefined {
  clearDump(state);
  if (at < state.exitLockoutUntil) return undefined;
  state.dump.cooldownUntil = at + RULES.dump.cooldownMs;
  const sale = plan.kind === 'none' ? undefined : executePlan(state, at, plan, spot, 'dump', fills);
  if (sale && !state.closed) state.exitLockoutUntil = at + RULES.exitLockoutMs;
  return sale;
}

/**
 * One assess at `at` with the venue `spot` (the last print) and the latest DexScreener sample, if any. The first
 * assess of a holding only seeds its peak, the CRASH window and the DUMP prior (monitor.ts:308-337). Order as in
 * InvalidationMonitor.assessBag: trail evidence and the lock advance; the DUMP state advances; CRASH runs and ends
 * the tick when it sells (a DUMP confirmed on that tick is consumed); then one fire: DUMP, else a ripe trail step
 * (not inside the five-minute post-sale lockout); then the owner's 2x time rule and the horizon close.
 */
export function onAssess(state: EngineState, at: number, spot: number, dex: DexSample | null, fills: FillModel, owner: OwnerRules): Sale[] {
  if (state.closed || !(spot > 0)) return [];
  state.lastAssessAt = Math.max(state.lastAssessAt, at);
  settle(state, at);
  if (!state.seeded) {
    state.seeded = true;
    state.peak = Math.max(state.peak, spot);
    state.crash.prints.push([at, spot]);
    advanceDump(state, at, spot, dex);
    return [];
  }
  const sales: Sale[] = [];
  const push = (sale: Sale | undefined): void => { if (sale) sales.push(sale); };
  state.peak = Math.max(state.peak, spot);
  // The owner's switches for Hopper's trailing stops: off, they never arm (and one armed before is withdrawn).
  if (!owner.runnerTrail) state.trail = null;
  const trailRipe = owner.runnerTrail ? advanceTrailState(state, at, spot, dex?.priceUsd ?? null) : false;
  if (owner.profitLock) advanceLock(state, at, spot);
  else if (!state.lock.fired && (state.lock.stop !== null || state.lock.pending !== null)) {
    state.lock.stop = null; state.lock.pending = null; state.lock.resize = null; state.lock.leaveAt = null;
  }
  const dump = advanceDump(state, at, spot, dex);
  const crash = judgeCrash(state, at, spot, fills);
  push(crash.sale);
  if (crash.ended) {
    if (dump) clearDump(state);
  } else if (!state.closed) {
    if (dump) push(fireDump(state, at, spot, dump.plan, fills));
    else if (trailRipe && at >= state.exitLockoutUntil) push(fireTrail(state, at, spot, fills));
  }
  // Post-2.5x rung profit floor check on assess ticks
  if (!state.closed && state.mode === 'normal' && state.rungFills.some(r => r.multiple >= 2.5)) {
    const profitFloor = state.avgCost * 1.10;
    if (spot <= profitFloor) {
      push(sell(state, at, 'post-2.5x profit floor', state.live, spot, fills));
    }
  }
  // Dead-tape invalidation: cut confirmed bleeders early (30m / 1.15x legacy; opt-in 15m / 1.08x)
  const doaMin = owner.doaMinutes ?? 30;
  const doaMaxPeak = owner.doaMaxPeakMult ?? 1.15;
  if (!state.closed && !state.deadTapeDone && state.mode === 'normal' && at >= state.openedAt + doaMin * 60_000) {
    state.deadTapeDone = true;
    const peakMult = state.callPrice > 0 ? state.peak / state.callPrice : 0;
    if (peakMult < doaMaxPeak && (state.netFlow ?? 0) < 0 && spot <= state.callPrice * 0.92) {
      push(sell(state, at, `${doaMin}m dead-tape invalidation`, state.live, spot, fills));
    }
  }
  // The owner's 2x rule is judged once, while the play is normal: a conviction play is exempt, and one switched back
  // to normal later is judged then. Optional one-shot +90m green-flow grace extension for grinding winners.
  const extendPct = owner.timeStopExtendMinGainPct ?? 0;
  const effectiveTimeStopMs = owner.timeStopMs + (state.timeStopExtended ? 90 * 60_000 : 0);
  if (!state.closed && !state.timeStopDone && state.mode === 'normal' && at >= state.openedAt + effectiveTimeStopMs) {
    if (
      state.hit2xAt === null &&
      !state.timeStopExtended &&
      extendPct > 0 &&
      spot >= state.callPrice * (1 + extendPct / 100) &&
      (state.netFlow ?? 0) > 0
    ) {
      state.timeStopExtended = true;
    } else {
      state.timeStopDone = true;
      if (state.hit2xAt === null) push(sell(state, at, `${duration(effectiveTimeStopMs)} without ${owner.timeStopMultiple}x`, state.live, spot, fills));
    }
  }
  if (!state.closed && at >= state.openedAt + owner.horizonMs) push(sell(state, at, 'horizon close', state.live, spot, fills));
  if (sales.length && !state.closed) unbackAfterSale(state, at, spot);
  return sales;
}

/**
 * The owner's switch at `at` (src/bot/handlers.ts #setPlayOn + #convergePlay), judged at the venue spot of that
 * moment. The exit rules follow the new play at once; the ladder is re-armed with the switch credit (the old play's
 * rungs cancelled on the next resting tick, the new ones placed then); a switch never sells (rungs the market is
 * past are not armed). Conviction clears the trail and leaves an armed stop resting, frozen at its price and size
 * (it still fires); back to normal it ratchets again from where it rests.
 */
export function switchMode(state: EngineState, mode: Mode, spot: number, at: number): boolean {
  if (state.closed || state.mode === mode) return false;
  settle(state, at);
  state.mode = mode;
  if (mode === 'conviction') {
    state.trail = null;
    if (!state.lock.fired && (state.lock.stop !== null || state.lock.pending !== null)) state.lock.frozen = true;
  } else {
    state.lock.frozen = false;
  }
  replan(state, spot > 0 ? spot : state.lastSpot, at);
  return true;
}

/** Mark-to-market value of what still rides: selling it all now, impact, slippage and fee included. */
export function markValue(state: EngineState, price: number, fills: FillModel): number {
  if (!(state.live > 0) || !(price > 0)) return 0;
  let gross = state.live * price * sellImpact(state.live, state.venue.reserveBase) * (1 - bps(fills.slippageBps));
  const cap = state.venue.reserveQuoteUsd;
  if (cap !== null && cap > 0 && gross > cap) gross = cap;
  return gross * (1 - bps(fills.feeBps));
}
