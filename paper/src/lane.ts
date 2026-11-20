/**
 * Kintsugi v6.0 active paper ledger lanes (Coiled Breakout + Organic Revival):
 * - `coiled breakout`:      🏺 [COILED BREAKOUT] (64.0-80.9)
 * - `strong organic`:       🏺 [STRONG ORGANIC REVIVAL] (64.0-69.9)
 * - `high conviction`:      🏺 [HIGH CONVICTION REVIVAL] (70.0-80.9)
 * (`stealth accumulation` remains recognized in `laneOf` / `parseLane` when `STEALTH_MODE=true`.)
 */
export const LANES: readonly string[] = [
  'coiled breakout',
  'strong organic',
  'high conviction',
];
export type KnownLane = 'stealth accumulation' | 'coiled breakout' | 'strong organic' | 'high conviction';

export function laneOf(convictionLabel: string | null | undefined, totalScore?: number): string {
  const label = (convictionLabel ?? '').trim();
  if (/stealth\s+accumulation/i.test(label)) return 'stealth accumulation';
  if (/coiled\s+breakout/i.test(label)) return 'coiled breakout';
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
  if (key === 'stealth' || key === 'stealth accum' || key === 'stealth accumulation') return 'stealth accumulation';
  if (key === 'coiled' || key === 'coiled breakout') return 'coiled breakout';
  if (key === 'strong' || key === 'strong organic' || key === 'organic') return 'strong organic';
  if (key === 'high' || key === 'conviction' || key === 'high conviction') return 'high conviction';
  throw new Error(`--lane takes 'stealth accumulation', 'coiled breakout', 'strong organic', or 'high conviction' (got '${raw}')`);
}
