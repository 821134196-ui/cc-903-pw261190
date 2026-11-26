/**
 * Partitions are addressed by a ref of the form `stageId:key`. Stage and key
 * ids never contain ':'.
 */
export type Ref = string;

export const refOf = (stageId: string, key: string): Ref => `${stageId}:${key}`;

export type PartitionState =
  | 'missing'
  | 'ready'
  | 'running'
  | 'deleted'
  | 'revoked'
  | 'discarded'
  | 'error';

/** Upstream partitions consumed by one output partition, keyed by dep stage id. */
export type InputSpec = Readonly<Record<string, readonly string[]>>;

export interface ComputeContext {
  readonly stageId: string;
  readonly key: string;
  /** Id of the run performing this compute. Every write carries it. */
  readonly attempt: number;
  /** Dependency stage id -> rows of each input partition, in declared order. */
  readonly inputs: ReadonlyMap<string, readonly (readonly string[])[]>;
}

export interface Stage {
  readonly id: string;
  readonly label: string;
  /** Upstream stage ids. */
  readonly deps: readonly string[];
  /** Partitions this stage can materialise. */
  readonly partitions: readonly string[];
  /** Which upstream partitions output `key` reads. Defaults to `{dep: [key]}`. */
  readonly inputsOf?: (key: string) => InputSpec;
  /** Deterministic transform used to rebuild outputs. */
  compute(ctx: ComputeContext): readonly string[] | Promise<readonly string[]>;
}

export interface Plan {
  readonly id: string;
  readonly title: string;
  readonly description: string;
  readonly stages: readonly Stage[];
}

/** One materialised chunk of a stage's output. */
export interface PartitionValue {
  readonly ref: Ref;
  readonly rows: readonly string[];
  /** Run that wrote these rows. */
  readonly attempt: number;
  /** `inputRef -> attempt` frozen when the write was committed. */
  readonly lineage: ReadonlyMap<Ref, number>;
  readonly computedAt: number;
}

export interface LineageEntry {
  readonly ref: Ref;
  readonly state: PartitionState;
  readonly attempt: number | null;
}

export interface PartitionView {
  readonly ref: Ref;
  readonly stageId: string;
  readonly key: string;
  readonly state: PartitionState;
  readonly attempt: number | null;
  readonly rows: readonly string[];
  /** Why this partition is not ready, for deleted/revoked/discarded/error. */
  readonly note: string | null;
  /** Materialised partitions that recorded this partition in their lineage. */
  readonly readers: readonly Ref[];
  readonly lineage: readonly LineageEntry[];
  readonly computedAt: number | null;
}

export interface StageView {
  readonly id: string;
  readonly label: string;
  readonly deps: readonly string[];
  readonly partitions: readonly PartitionView[];
}

export type RunReason = 'initial' | 'recompute' | 'recovery';

export type ScopeCause = 'dirty' | 'forced' | 'consistency';

export interface ScopeEntry {
  readonly ref: Ref;
  readonly stageId: string;
  readonly cause: ScopeCause;
  /** For `consistency`: the output that forced this input to be rebuilt. */
  readonly because: string | null;
}

export interface RunRecord {
  readonly run: number;
  readonly reason: RunReason;
  readonly trigger: string;
  /** Stage ids touched by this run, topological order. */
  readonly stages: readonly string[];
  /** Every output this run set out to (re)compute, in execution order. */
  readonly scope: readonly ScopeEntry[];
  readonly written: readonly Ref[];
  readonly discarded: readonly Ref[];
  readonly failed: readonly Ref[];
  readonly blocked: readonly Ref[];
  readonly startedAt: number;
  readonly finishedAt: number | null;
  readonly ok: boolean;
  /** A deletion landed mid-run, so the run stopped early. */
  readonly interrupted: boolean;
}

export type RunEvent =
  | {
      kind: 'run-start';
      run: number;
      reason: RunReason;
      trigger: string;
      scope: number;
      at: number;
    }
  | { kind: 'write'; run: number; ref: Ref; attempt: number; at: number }
  | { kind: 'discard'; run: number; ref: Ref; reason: string; at: number }
  | { kind: 'fail'; run: number; ref: Ref; reason: string; at: number }
  | { kind: 'blocked'; run: number; ref: Ref; reason: string; at: number }
  | { kind: 'delete'; ref: Ref; at: number }
  | { kind: 'revoke'; ref: Ref; cause: Ref; at: number }
  | {
      kind: 'run-end';
      run: number;
      ok: boolean;
      written: number;
      discarded: number;
      failed: number;
      blocked: number;
      interrupted: boolean;
      at: number;
    };

export interface PlanSnapshot {
  readonly plan: Plan;
  readonly stageOrder: readonly string[];
  readonly stages: readonly StageView[];
  readonly runs: readonly RunRecord[];
  readonly events: readonly RunEvent[];
  /** Run id of the most recent run (0 before any run). */
  readonly attempt: number;
  readonly running: boolean;
  readonly dirty: readonly Ref[];
  readonly autoRecover: boolean;
  readonly error: string | null;
  readonly version: number;
}

/**
 * Raised when an output would merge inputs written by different runs. The
 * recompute planner makes this unreachable; it exists so that a mistake
 * becomes a loud failure instead of silent corruption.
 */
export class AttemptMismatchError extends Error {
  readonly ref: Ref;
  readonly seen: readonly string[];

  constructor(ref: Ref, attempts: readonly { ref: Ref; attempt: number }[]) {
    const seen = attempts.map((a) => `${a.ref}@${a.attempt}`);
    super(`refusing to merge fragments of different attempts for ${ref}: ${seen.join(', ')}`);
    this.name = 'AttemptMismatchError';
    this.ref = ref;
    this.seen = seen;
  }
}
