/**
 * Load balancing strategies, shared by the gateway and by discovery.
 *
 * - ROUND_ROBIN: stable per (service) cursor, skipping unhealthy instances.
 * - WEIGHTED_ROUND_ROBIN: smooth weighted round robin (nginx algorithm) which
 *   spreads a weight-3 instance evenly between weight-1 instances instead of
 *   emitting it three times in a row.
 * - LEAST_CONNECTIONS: picks the instance with the fewest in-flight requests
 *   observed by this process; requires live counters, so it is only offered
 *   where the caller maintains them (the gateway does).
 */
export type LoadBalancingStrategy = 'ROUND_ROBIN' | 'WEIGHTED_ROUND_ROBIN' | 'LEAST_CONNECTIONS';

export interface LoadBalancerCandidate {
  id: string;
  weight: number;
}

export class RoundRobinBalancer {
  private cursor = 0;

  public pick<T extends LoadBalancerCandidate>(candidates: readonly T[]): T | undefined {
    if (candidates.length === 0) return undefined;
    const index = this.cursor % candidates.length;
    this.cursor = (this.cursor + 1) % Number.MAX_SAFE_INTEGER;
    return candidates[index];
  }
}

interface SmoothState {
  currentWeight: number;
}

export class WeightedRoundRobinBalancer {
  private readonly state = new Map<string, SmoothState>();

  public pick<T extends LoadBalancerCandidate>(candidates: readonly T[]): T | undefined {
    if (candidates.length === 0) return undefined;
    if (candidates.length === 1) return candidates[0];

    let totalWeight = 0;
    let best: T | undefined;
    let bestWeight = Number.NEGATIVE_INFINITY;

    for (const candidate of candidates) {
      const weight = Math.max(1, candidate.weight);
      totalWeight += weight;
      const entry = this.state.get(candidate.id) ?? { currentWeight: 0 };
      entry.currentWeight += weight;
      this.state.set(candidate.id, entry);
      if (entry.currentWeight > bestWeight) {
        bestWeight = entry.currentWeight;
        best = candidate;
      }
    }

    if (!best) return undefined;
    const bestState = this.state.get(best.id);
    if (bestState) bestState.currentWeight -= totalWeight;

    // Drop state for instances that disappeared to keep the map bounded.
    if (this.state.size > candidates.length * 4) {
      const live = new Set(candidates.map((candidate) => candidate.id));
      for (const key of this.state.keys()) if (!live.has(key)) this.state.delete(key);
    }

    return best;
  }
}

export class LeastConnectionsBalancer {
  public pick<T extends LoadBalancerCandidate>(candidates: readonly T[], inFlight: (candidate: T) => number): T | undefined {
    if (candidates.length === 0) return undefined;
    let best = candidates[0] as T;
    let bestLoad = inFlight(best);
    for (let index = 1; index < candidates.length; index += 1) {
      const candidate = candidates[index] as T;
      const load = inFlight(candidate);
      if (load < bestLoad) {
        best = candidate;
        bestLoad = load;
      }
    }
    return best;
  }
}

export class LoadBalancer {
  private readonly roundRobin = new RoundRobinBalancer();
  private readonly weighted = new WeightedRoundRobinBalancer();
  private readonly leastConnections = new LeastConnectionsBalancer();

  public pick<T extends LoadBalancerCandidate>(
    strategy: LoadBalancingStrategy,
    candidates: readonly T[],
    inFlight?: (candidate: T) => number,
  ): T | undefined {
    switch (strategy) {
      case 'WEIGHTED_ROUND_ROBIN':
        return this.weighted.pick(candidates);
      case 'LEAST_CONNECTIONS':
        return inFlight ? this.leastConnections.pick(candidates, inFlight) : this.roundRobin.pick(candidates);
      case 'ROUND_ROBIN':
      default:
        return this.roundRobin.pick(candidates);
    }
  }

  /** Deterministic pick used by tests to assert distribution properties. */
  public pickWeightedSequence<T extends LoadBalancerCandidate>(candidates: readonly T[], count: number): T[] {
    const picks: T[] = [];
    for (let index = 0; index < count; index += 1) {
      const candidate = this.weighted.pick(candidates);
      if (candidate) picks.push(candidate);
    }
    return picks;
  }
}

/** FNV-1a hash: used for sticky routing and deterministic test fixtures. */
export function hashKey(value: string): number {
  let hash = 0x811c9dc5;
  for (let index = 0; index < value.length; index += 1) {
    hash ^= value.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash >>> 0;
}
