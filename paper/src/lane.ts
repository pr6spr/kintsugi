/**
 * Kintsugi paper ledger lanes inside the Organic 64.0-80.9 sweet spot:
 * - `strong organic`: [STRONG ORGANIC REVIVAL] (64.0-69.9)
 * - `high conviction`: [HIGH CONVICTION REVIVAL] (70.0-80.9)
 */
export const LANES: readonly string[] = ['strong organic', 'high conviction'];
export type KnownLane = 'strong organic' | 'high conviction';

export function laneOf(convictionLabel: string | null | undefined, totalScore?: number): string {
  const label = (convictionLabel ?? '').trim();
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
  if (key === 'strong' || key === 'strong organic' || key === 'organic') return 'strong organic';
  if (key === 'high' || key === 'conviction' || key === 'high conviction') return 'high conviction';
  throw new Error(`--lane takes 'strong organic' or 'high conviction' (got '${raw}')`);
}
