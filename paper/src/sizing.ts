/**
 * How a call is sized: the owner's rule, not Hopper's. Pure, so the live bot and the replay decide alike.
 *
 * Ticket (PAPER_CALL_USD > 0, the default since 2026-10-29): every call is bought for the same USD all-in, so the
 * ledger's result is the calls' equal-weight return and not the cash's; the token's supply is not needed. The live bot
 * never skips a ticket for cash (a notional bankroll that may go below zero); the replay does unless --unit.
 * Supply share (PAPER_CALL_USD=0, the size until 2026-10-29): exactly a share of the token's supply, bought whole at
 * the call with the pool's impact for that size, or skipped when the cash does not cover it.
 * Either way a pool too thin for the size is skipped: the size's tokens at the call price, before the pool's impact,
 * would be 90% or more of the pool's pricing base reserve (a supply share that large pays 10x the price or more on
 * average, a ticket about 1.9x). The depth is the base reserve at the call price, not the pool's real quote: on a
 * curve that is only the real SOL, far less than the virtual reserves that price the fill.
 */
import { spendForTokens, type FillModel, type Venue } from './engine.js';

export interface SizingRule {
  /** Fixed all-in USD per call; 0 sizes by supply share. */
  callUsd: number;
  /** The supply share in percent (callUsd 0 only). */
  supplyPct: number;
  /** Optional supply-share ceiling (%) on fixed tickets (`min(callUsd, maxSupplyPct% of supply)` on sub-$15k curves). */
  maxSupplyPct?: number;
  /** Whether a call that costs more than the cash on hand is skipped. */
  cashGate: boolean;
}

/** The reasons as the bot has always logged them. */
export type SkipReason = 'no call price' | 'no supply' | 'pool' | 'cash';

export interface CallSize {
  /** Why the call is not bought; null when it is. */
  skip: SkipReason | null;
  /** A fixed USD ticket (bought for `spendUsd` all-in) or a supply share (exactly `tokens`). */
  by: 'ticket' | 'supply';
  /** The size's tokens at the call price before the pool's impact; a supply share buys exactly these. */
  tokens: number;
  /** All-in spend: the ticket, or what the supply share costs with the pool's impact (Infinity past the reserve). */
  spendUsd: number;
}

/** A size whose tokens at the call price reach this share of the pool's base reserve is skipped. */
export const THIN_POOL_SHARE = 0.9;

/** How a rule sizes. The ledger stores it at its first start and keeps it (store.ts startRefusal). */
export function sizedBy(rule: Pick<SizingRule, 'callUsd'>): CallSize['by'] {
  return rule.callUsd > 0 ? 'ticket' : 'supply';
}

/**
 * EV-weighted ticket multiplier by setup type and entry market cap:
 * - `<=$9k` Organic Revival (core +23% EV edge): `1.0x`
 * - `$9k–$14.5k` Revival: `0.5x`
 * - `coiled_breakout` / `alpha_convergence` (contained until positive EV proven): `0.4x`
 * - `>$14.5k` extended entries: `0.35x`
 */
export function evTierMultiplier(call: {
  setupType?: string;
  convictionLabel?: string;
  entryMcap: number | null;
  sourceTag?: string;
}): number {
  const setup = (call.setupType ?? 'revival').trim().toLowerCase();
  const label = call.convictionLabel ?? '';
  if (
    setup === 'coiled_breakout' ||
    setup === 'alpha_convergence' ||
    /coiled\s+breakout/i.test(label) ||
    /alpha\s+convergence/i.test(label)
  ) {
    return 0.4;
  }
  if (call.entryMcap !== null && Number.isFinite(call.entryMcap) && call.entryMcap <= 9_000) return 1.0;
  if (call.entryMcap !== null && Number.isFinite(call.entryMcap) && call.entryMcap <= 14_500) return 0.5;
  return 0.35;
}

export function sizeCall(call: { callPrice: number | null; supply: number | null }, venue: Pick<Venue, 'reserveBase'>, cash: number, rule: SizingRule, fills: FillModel): CallSize {
  const by = sizedBy(rule);
  const price = call.callPrice ?? 0;
  if (!(price > 0)) return { skip: 'no call price', by, tokens: 0, spendUsd: 0 };
  let tokens: number;
  let spendUsd: number;
  if (by === 'ticket') {
    spendUsd = rule.callUsd;
    if (
      rule.maxSupplyPct !== undefined &&
      rule.maxSupplyPct > 0 &&
      call.supply !== null &&
      call.supply > 0
    ) {
      const capTokens = (call.supply * rule.maxSupplyPct) / 100;
      const capSpend = spendForTokens(capTokens, price, fills, venue.reserveBase);
      if (Number.isFinite(capSpend) && capSpend > 0 && capSpend < spendUsd) {
        spendUsd = Math.round(capSpend * 100) / 100;
      }
    }
    // What reaches the pool once slippage and the fee are taken, at the call price: openPosition's fill without a pool.
    tokens = spendUsd * (1 - fills.feeBps / 10_000) / (1 + fills.slippageBps / 10_000) / price;
  } else {
    if (!(call.supply !== null && call.supply > 0)) return { skip: 'no supply', by, tokens: 0, spendUsd: 0 };
    tokens = call.supply * rule.supplyPct / 100;
    spendUsd = spendForTokens(tokens, price, fills, venue.reserveBase);
  }
  if (venue.reserveBase !== null && tokens >= venue.reserveBase * THIN_POOL_SHARE) return { skip: 'pool', by, tokens, spendUsd };
  if (rule.cashGate && !(spendUsd <= cash)) return { skip: 'cash', by, tokens, spendUsd };
  return { skip: null, by, tokens, spendUsd };
}

/** openPosition's size: the ticket's spend (the pool's impact shrinks the tokens) or the supply share's exact tokens. */
export function openSize(size: CallSize): { spendUsd: number } | { tokens: number } {
  return size.by === 'ticket' ? { spendUsd: size.spendUsd } : { tokens: size.tokens };
}
