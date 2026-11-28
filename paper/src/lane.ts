/**
 * Kintsugi v6.2 active paper ledger lanes (Coiled Breakout + Pump Verified + Organic Revival):
 * - `coiled breakout`:      🏺 [COILED BREAKOUT] (64.0-80.9)
 * - `pump verified`:        ✅ [PUMP VERIFIED] (64.0-84.9)
 * - `strong organic`:       🏺 [STRONG ORGANIC REVIVAL] (64.0-69.9)
 * - `high conviction`:      🏺 [HIGH CONVICTION REVIVAL] (70.0-80.9)
 * (`stealth accumulation` and `alpha convergence` remain recognized in `laneOf` / `parseLane` when enabled.)
 */
export const LANES: readonly string[] = [
  'coiled breakout',
  'pump verified',
  'strong organic',
  'high conviction',
];
export type KnownLane =
  | 'alpha convergence'
  | 'stealth accumulation'
  | 'coiled breakout'
  | 'pump verified'
  | 'strong organic'
  | 'high conviction';

export function laneOf(
  convictionLabel: string | null | undefined,
  totalScore?: number,
  setupType?: string | null,
): string {
  const label = (convictionLabel ?? '').trim();
  const setup = (setupType ?? '').trim().toLowerCase();
  if (/alpha\s+convergence/i.test(label) || setup === 'alpha_convergence') return 'alpha convergence';
  if (/stealth\s+accumulation/i.test(label) || setup === 'stealth_accum') return 'stealth accumulation';
  if (/^pump\s+verified$/i.test(label) || setup === 'pump_verified') return 'pump verified';
  if (/coiled\s+breakout/i.test(label) || setup === 'coiled_breakout') return 'coiled breakout';
  if (/high\s+conviction/i.test(label)) return 'high conviction';
  if (/strong\s+organic/i.test(label)) return 'strong organic';
  if (totalScore !== undefined && Number.isFinite(totalScore)) {
    return totalScore >= 70 ? 'high conviction' : 'strong organic';
  }
  if (!label) return 'strong organic';
  return label.toLowerCase();
}

export function parseLane(raw: string): KnownLane {
  const key = raw.trim().toLowerCase().replace(/[-_]+/g, ' ').replace(/\s+/g, ' ');
  if (key === 'alpha' || key === 'alpha convergence') return 'alpha convergence';
  if (key === 'stealth' || key === 'stealth accum' || key === 'stealth accumulation') return 'stealth accumulation';
  if (key === 'verified' || key === 'pump verified') return 'pump verified';
  if (key === 'coiled' || key === 'coiled breakout') return 'coiled breakout';
  if (key === 'strong' || key === 'strong organic' || key === 'organic') return 'strong organic';
  if (key === 'high' || key === 'conviction' || key === 'high conviction') return 'high conviction';
  throw new Error(`--lane takes 'alpha convergence', 'stealth accumulation', 'coiled breakout', 'pump verified', 'strong organic', or 'high conviction' (got '${raw}')`);
}
