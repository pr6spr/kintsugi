/**
 * The replay's per-call figures (2026-10-29): with a fixed ticket the ledger's result is the calls' equal-weight mean
 * return, and its interval says whether a few runners or the calls themselves carry it. Pure, so it is tested.
 */

/** mulberry32: a small seeded generator, so the bootstrap gives the same interval on every run. */
export function seeded(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4_294_967_296;
  };
}

export function mean(values: readonly number[]): number | null {
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null;
}

/**
 * Percentile bootstrap 95% interval of the mean (seeded). Per-call returns are skewed (a loss stops at -100%, a
 * runner does not), which a t-interval would hide by making the interval symmetric. Null under two values.
 */
export function bootstrapMeanCi(values: readonly number[], resamples = 10_000, seed = 1): [number, number] | null {
  if (values.length < 2) return null;
  const random = seeded(seed);
  const means = new Float64Array(resamples);
  for (let r = 0; r < resamples; r += 1) {
    let sum = 0;
    for (let i = 0; i < values.length; i += 1) sum += values[Math.floor(random() * values.length)]!;
    means[r] = sum / values.length;
  }
  means.sort();
  return [means[Math.floor(resamples * 0.025)]!, means[Math.ceil(resamples * 0.975) - 1]!];
}
