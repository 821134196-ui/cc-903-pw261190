import type { Plan, Stage } from '../engine/types';

/**
 * Demo plan: a synthetic "order analytics" pipeline.
 *
 *   ingest (source, 6 partitions: batch-0 … batch-5)
 *     ├─ normalize (1:1, 6 partitions)
 *     │    └─ enrich ───┐
 *     └─ tokenize (1:1)   │
 *                          ├─ join (6 partitions; join-k reads normalize-k
 *                          │        and tokenize-(k+1 mod 6), so a single
 *          (enrich also consumed by summary)
 *                          │        deletion fans out across the whole graph)
 *   stats (1 partition, reads every normalize partition)
 *   summary (1 partition, reads every enrich partition)
 *
 * The join and stats/summary stages read *multiple* upstream partitions, which
 * makes it obvious that a recompute must rebuild whole slices rather than
 * patching a hole.
 */

const PARTITIONS = ['p0', 'p1', 'p2', 'p3', 'p4', 'p5'] as const;

// Deterministic per-partition payloads. The attempt number is appended to every
// row so the UI shows which run produced each fragment.
const seedRows = (key: string): string[] =>
  Array.from({ length: 4 }, (_, i) => `seed-${key}-${i}`);

function hash(s: string): number {
  let h = 0;
  for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0;
  return h;
}

const stageIngest: Stage = {
  id: 'ingest',
  label: 'ingest',
  deps: [],
  partitions: PARTITIONS,
  compute: ({ key }) => seedRows(key),
};

const stageNormalize: Stage = {
  id: 'normalize',
  label: 'normalize',
  deps: ['ingest'],
  partitions: PARTITIONS,
  compute: ({ attempt, inputs }) => {
    const raw = inputs.get('ingest')?.[0] ?? [];
    return raw.map((r) => `norm(${r})@${attempt}`);
  },
};

const stageTokenize: Stage = {
  id: 'tokenize',
  label: 'tokenize',
  deps: ['ingest'],
  partitions: PARTITIONS,
  compute: ({ key, attempt, inputs }) => {
    const raw = inputs.get('ingest')?.[0] ?? [];
    const n = Number(key.slice(1));
    return raw.map((r) => `tok(${r})#${n}@${attempt}`);
  },
};

const stageEnrich: Stage = {
  id: 'enrich',
  label: 'enrich',
  deps: ['normalize', 'tokenize'],
  partitions: PARTITIONS,
  compute: ({ attempt, inputs }) => {
    const norm = inputs.get('normalize')?.[0] ?? [];
    const tok = inputs.get('tokenize')?.[0] ?? [];
    return [...norm.map((r) => `enr(${r})@${attempt}`), ...tok.map((r) => `tok-in-enr(${r})@${attempt}`)];
  },
};

const stageJoin: Stage = {
  id: 'join',
  label: 'join',
  deps: ['normalize', 'tokenize'],
  partitions: PARTITIONS,
  // join-k reads normalize-k and tokenize-(k+1 mod 6): a cross-partition edge.
  inputsOf: (key) => {
    const n = Number(key.slice(1));
    const next = `p${(n + 1) % PARTITIONS.length}`;
    return { normalize: [key], tokenize: [next] };
  },
  compute: ({ attempt, inputs }) => {
    const norm = inputs.get('normalize')?.[0] ?? [];
    const tok = inputs.get('tokenize')?.[0] ?? [];
    return norm.map((r, i) => `join(${r}|${tok[i] ?? '∅'})@${attempt}`);
  },
};

const stageStats: Stage = {
  id: 'stats',
  label: 'stats',
  deps: ['normalize'],
  partitions: ['all'],
  inputsOf: () => ({ normalize: [...PARTITIONS] }),
  compute: ({ attempt, inputs }) => {
    const all = (inputs.get('normalize') ?? []).flat();
    return [`stats(count=${all.length}, checksum=${hash(all.join('|'))})@${attempt}`];
  },
};

const stageSummary: Stage = {
  id: 'summary',
  label: 'summary',
  deps: ['enrich', 'join'],
  partitions: ['all'],
  inputsOf: () => ({ enrich: [...PARTITIONS], join: [...PARTITIONS] }),
  compute: ({ attempt, inputs }) => {
    const enr = (inputs.get('enrich') ?? []).flat();
    const join = (inputs.get('join') ?? []).flat();
    return [
      `summary(enriched=${enr.length}, joined=${join.length}, signature=${hash([...enr, ...join].join('|'))})@${attempt}`,
    ];
  },
};

export const demoPlan: Plan = {
  id: 'demo-orders',
  title: 'Partitioned DAG — orders analytics',
  description:
    'ingest → normalize/tokenize → enrich/join → summary, plus stats. Every partition carries the attempt that produced it; deleting a partition revokes its readers and rebuilds the lost slice’s dependency closure.',
  stages: [
    stageIngest,
    stageNormalize,
    stageTokenize,
    stageEnrich,
    stageJoin,
    stageStats,
    stageSummary,
  ],
};

export interface FaultInjector {
  /** Throw for these `stageId:key` refs. */
  readonly failing: ReadonlySet<string>;
  /** Artificial delay (ms) per stage id. */
  readonly latency: ReadonlyMap<string, number>;
}

export function wrapWithFaults(plan: Plan, faults: FaultInjector): Plan {
  return {
    ...plan,
    stages: plan.stages.map((stage) => ({
      ...stage,
      compute: async (ctx) => {
        const delay = faults.latency.get(stage.id);
        if (delay) await new Promise((r) => setTimeout(r, delay));
        if (faults.failing.has(`${stage.id}:${ctx.key}`)) {
          throw new Error('injected fault');
        }
        return stage.compute(ctx);
      },
    })),
  };
}
