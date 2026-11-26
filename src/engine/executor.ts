/**
 * A minimal partitioned DAG executor.
 *
 * ---------------------------------------------------------------------------
 * Model
 * ---------------------------------------------------------------------------
 * A `Stage` is a DAG node. Each stage owns a fixed set of `partitions` — the
 * unit of materialisation. An output partition declares, via `inputsOf`, which
 * partitions of its dependency stages it consumes.
 *
 * Every `run` executes with a fresh, monotonically increasing **attempt** id.
 * Each materialised shard records that attempt plus the attempt of every input
 * it read (`lineage`). Three rules make "never merge fragments from different
 * attempts" structural:
 *
 *   1. A shard is written **atomically and wholesale**. Its rows always come
 *      from exactly one `compute` call in exactly one attempt. A rebuild
 *      replaces the shard; it never appends to or patches the previous one.
 *
 *   2. Writing (or deleting) a shard **revokes** every materialised reader,
 *      transitively, dropping their values. A reader is therefore never
 *      rebuilt "on top of" a mix of old and new fragments; the whole reader
 *      shard is recomputed from the new inputs.
 *
 *   3. At commit time the engine re-validates each captured input by identity.
 *      If an input was deleted or replaced while `compute` was in flight, the
 *      output is **discarded**, never merged with the newer fragments.
 *
 * A ready output reuses inputs materialised by earlier attempts where they are
 * still current. That is ordinary incremental recompute: every referenced shard
 * is a live, individually consistent materialisation, and lineage pins the exact
 * attempt that produced it (surfaced in the UI and snapshots).
 *
 * ---------------------------------------------------------------------------
 * Recompute scope after a loss
 * ---------------------------------------------------------------------------
 * Deleting a partition removes it and revokes all materialised (transitive)
 * readers. The next run rebuilds the deleted partition, every revoked reader,
 * and only those upstream dependencies that are themselves missing. Upstream
 * shards that are still current are reused rather than recomputed, so the scope
 * stays as small as the outage requires.
 */

import {
  refOf,
  type ComputeContext,
  type InputSpec,
  type LineageEntry,
  type PartitionState,
  type PartitionValue,
  type PartitionView,
  type Plan,
  type PlanSnapshot,
  type Ref,
  type RunEvent,
  type RunReason,
  type RunRecord,
  type ScopeCause,
  type ScopeEntry,
  type Stage,
  type StageView,
} from './types';

const DIRTY_STATES: ReadonlySet<PartitionState> = new Set<PartitionState>([
  'missing',
  'deleted',
  'revoked',
  'discarded',
  'error',
]);

export interface ExecutorOptions {
  /** Automatically rebuild dirty partitions after a deletion. Default false. */
  readonly autoRecover?: boolean;
  readonly clock?: () => number;
  readonly maxEvents?: number;
}

interface Slot {
  readonly ref: Ref;
  readonly stageId: string;
  readonly key: string;
  state: PartitionState;
  value: PartitionValue | null;
  note: string | null;
  /** Run that currently owns this slot's compute, if in flight. */
  pending: number | null;
  /** Executor epoch at which the user last deleted this slot. */
  deletedEpoch: number;
}

interface InputEdge {
  readonly dep: string;
  readonly ref: Ref;
}

interface ScopeInfo {
  readonly cause: ScopeCause;
  /** The output whose rebuild pulled this entry into the run. */
  readonly origin: Ref;
  readonly because: Ref | null;
}

interface Job {
  readonly reason: RunReason;
  readonly seeds: readonly string[];
  readonly trigger: string;
  readonly resolve: (rec: RunRecord | null) => void;
  readonly reject: (err: unknown) => void;
  readonly internal: boolean;
}

interface MutableRun {
  run: number;
  reason: RunReason;
  trigger: string;
  stages: string[];
  scope: ScopeEntry[];
  written: Ref[];
  discarded: Ref[];
  failed: Ref[];
  blocked: Ref[];
  startedAt: number;
  finishedAt: number | null;
  ok: boolean;
  interrupted: boolean;
}

export class Executor {
  readonly plan: Plan;
  readonly #stages = new Map<string, Stage>();
  readonly #stageOrder: readonly string[];
  readonly #slots = new Map<Ref, Slot>();
  readonly #stageSlots = new Map<string, Slot[]>();
  /** Output ref -> the exact upstream refs it reads. */
  readonly #inputsByRef = new Map<Ref, readonly InputEdge[]>();
  /** Input ref -> outputs that read it. */
  readonly #dependents = new Map<Ref, Set<Ref>>();
  readonly #runs: MutableRun[] = [];
  readonly #events: RunEvent[] = [];
  readonly #clock: () => number;
  readonly #maxEvents: number;
  readonly #listeners = new Set<() => void>();

  #autoRecover: boolean;
  #version = 0;
  #attemptSeq = 0;
  #tokenSeq = 0;
  #epoch = 0;
  #running = false;
  #lastError: string | null = null;
  readonly #queue: Job[] = [];
  #pumping = false;
  #recoveryQueued = false;
  #snapshotCache: PlanSnapshot | null = null;

  constructor(plan: Plan, options: ExecutorOptions = {}) {
    this.plan = plan;
    this.#autoRecover = options.autoRecover ?? false;
    this.#clock = options.clock ?? (() => performance.now());
    this.#maxEvents = options.maxEvents ?? 1000;

    // ---- validate ids -------------------------------------------------------
    if (plan.stages.length === 0) throw new Error('plan has no stages');
    for (const stage of plan.stages) {
      if (this.#stages.has(stage.id)) throw new Error(`duplicate stage id "${stage.id}"`);
      if (stage.id.includes(':')) throw new Error(`stage id "${stage.id}" must not contain ':'`);
      if (stage.partitions.length === 0) throw new Error(`stage "${stage.id}" declares no partitions`);
      for (const key of stage.partitions) {
        if (key.includes(':')) throw new Error(`partition key "${key}" must not contain ':'`);
      }
      this.#stages.set(stage.id, stage);
    }

    // ---- topological order --------------------------------------------------
    const order: string[] = [];
    const visited = new Set<string>();
    const visiting = new Set<string>();
    const visit = (id: string): void => {
      if (visited.has(id)) return;
      if (visiting.has(id)) throw new Error(`plan has a cycle through stage "${id}"`);
      const stage = this.#stages.get(id);
      if (!stage) throw new Error(`unknown stage "${id}"`);
      visiting.add(id);
      for (const dep of stage.deps) visit(dep);
      visiting.delete(id);
      visited.add(id);
      order.push(id);
    };
    for (const stage of plan.stages) visit(stage.id);
    this.#stageOrder = order;

    // ---- slots --------------------------------------------------------------
    for (const id of order) {
      const stage = this.#stages.get(id)!;
      const slots: Slot[] = [];
      for (const key of stage.partitions) {
        const ref = refOf(id, key);
        if (this.#slots.has(ref)) throw new Error(`duplicate partition "${ref}"`);
        const slot: Slot = {
          ref,
          stageId: id,
          key,
          state: 'missing',
          value: null,
          note: null,
          pending: null,
          deletedEpoch: 0,
        };
        this.#slots.set(ref, slot);
        slots.push(slot);
      }
      this.#stageSlots.set(id, slots);
    }

    // ---- input edges --------------------------------------------------------
    for (const id of order) {
      const stage = this.#stages.get(id)!;
      for (const slot of this.#stageSlots.get(id)!) {
        let spec: InputSpec = {};
        if (stage.inputsOf) {
          spec = stage.inputsOf(slot.key);
          for (const dep of Object.keys(spec)) {
            if (!stage.deps.includes(dep)) {
              throw new Error(
                `stage "${id}" inputsOf for "${slot.key}" names non-dependency "${dep}"`,
              );
            }
          }
        }
        const edges: InputEdge[] = [];
        for (const dep of stage.deps) {
          const keys = spec[dep] ?? [slot.key];
          for (const inputKey of keys) {
            const inputRef = refOf(dep, inputKey);
            if (!this.#slots.has(inputRef)) {
              throw new Error(
                `stage "${id}" partition "${slot.key}" reads unknown input "${inputRef}"`,
              );
            }
            edges.push({ dep, ref: inputRef });
            const set = this.#dependents.get(inputRef) ?? new Set<Ref>();
            set.add(slot.ref);
            this.#dependents.set(inputRef, set);
          }
        }
        this.#inputsByRef.set(slot.ref, edges);
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Public API
  // ---------------------------------------------------------------------------

  subscribe(listener: () => void): () => void {
    this.#listeners.add(listener);
    return () => {
      this.#listeners.delete(listener);
    };
  }

  getSnapshot(): PlanSnapshot {
    const cached = this.#snapshotCache;
    if (cached && cached.version === this.#version) return cached;

    const stages: StageView[] = [];
    for (const id of this.#stageOrder) {
      const stage = this.#stages.get(id)!;
      const partitions: PartitionView[] = [];
      for (const slot of this.#stageSlots.get(id)!) partitions.push(this.#viewOf(slot));
      stages.push({ id, label: stage.label, deps: stage.deps, partitions });
    }

    const snapshot: PlanSnapshot = {
      plan: this.plan,
      stageOrder: this.#stageOrder,
      stages,
      runs: this.#runs.map((r) => ({ ...r, scope: [...r.scope] })),
      events: [...this.#events],
      attempt: this.#attemptSeq,
      running: this.#running,
      dirty: this.#dirtyRefs(),
      autoRecover: this.#autoRecover,
      error: this.#lastError,
      version: this.#version,
    };
    this.#snapshotCache = snapshot;
    return snapshot;
  }

  /**
   * Materialise partitions.
   *
   * With no seeds, all dirty partitions are rebuilt. With seeds, every partition
   * of the seeded stages is rebuilt together with all their materialised
   * descendants. Ancestors that are still current are reused.
   */
  run(
    options: { reason?: RunReason; seeds?: readonly string[]; trigger?: string } = {},
  ): Promise<RunRecord | null> {
    const seeds = options.seeds ?? [];
    for (const seed of seeds) {
      if (!this.#stages.has(seed)) return Promise.reject(new Error(`unknown stage "${seed}"`));
    }
    const reason =
      options.reason ??
      (seeds.length ? 'recompute' : this.#runs.length === 0 ? 'initial' : 'recovery');
    const trigger = options.trigger ?? (seeds.length ? `recompute ${seeds.join(', ')}` : 'manual');
    return new Promise<RunRecord | null>((resolve, reject) => {
      this.#queue.push({ reason, seeds, trigger, resolve, reject, internal: false });
      void this.#pump();
    });
  }

  /** Forced recompute of whole stages (and everything downstream of them). */
  recomputeStage(...stageIds: string[]): Promise<RunRecord | null> {
    return this.run({
      reason: 'recompute',
      seeds: stageIds,
      trigger: `recompute ${stageIds.join(', ')}`,
    });
  }

  /**
   * Delete a materialised partition. Every materialised downstream partition
   * that read it — directly or transitively — is revoked and its stored value
   * dropped. Returns the revoked refs.
   */
  deletePartition(ref: Ref): readonly Ref[] {
    const slot = this.#slots.get(ref);
    if (!slot) throw new Error(`unknown partition "${ref}"`);
    this.#epoch += 1;

    const revoke = (readerRef: Ref, cause: Ref, cascadeSeen: Set<Ref>): void => {
      if (cascadeSeen.has(readerRef)) return;
      cascadeSeen.add(readerRef);
      const reader = this.#slots.get(readerRef);
      if (!reader) return;
      if (reader.state === 'ready' && reader.value) {
        reader.value = null;
        reader.state = 'revoked';
        reader.note = `input ${cause} was deleted`;
        reader.pending = null;
        revoked.push(readerRef);
        this.#emit({ kind: 'revoke', ref: readerRef, cause, at: this.#clock() });
      }
      for (const next of this.#dependents.get(readerRef) ?? []) revoke(next, cause, cascadeSeen);
    };

    const revoked: Ref[] = [];
    const seen = new Set<Ref>();
    for (const readerRef of this.#dependents.get(ref) ?? []) revoke(readerRef, ref, seen);

    const wasPending = slot.pending !== null;
    slot.value = null;
    slot.state = 'deleted';
    slot.note = wasPending ? 'deleted by user while computing' : 'deleted by user';
    slot.pending = null;
    slot.deletedEpoch = this.#epoch;
    this.#emit({ kind: 'delete', ref, at: this.#clock() });
    this.#touch();

    if (!this.#running && this.#autoRecover && this.#hasDirty()) {
      this.#enqueueRecovery(`delete ${ref}`);
    }
    return revoked;
  }

  setAutoRecover(enabled: boolean): void {
    if (this.#autoRecover === enabled) return;
    this.#autoRecover = enabled;
    this.#touch();
    if (enabled && !this.#running && this.#hasDirty()) this.#enqueueRecovery('auto-recover enabled');
  }

  /** Resolves once no run is executing and the queue is empty. */
  async idle(): Promise<void> {
    while (this.#running || this.#queue.length > 0) {
      await new Promise((r) => setTimeout(r, 4));
    }
  }

  // ---------------------------------------------------------------------------
  // Introspection
  // ---------------------------------------------------------------------------

  #viewOf(slot: Slot): PartitionView {
    const readers = this.#materialisedReaders(slot.ref);
    const lineage: LineageEntry[] = [];
    if (slot.value) {
      for (const [inputRef, inputAttempt] of slot.value.lineage) {
        const inputSlot = this.#slots.get(inputRef);
        lineage.push({
          ref: inputRef,
          state: inputSlot?.state ?? 'missing',
          attempt: inputAttempt,
        });
      }
    }
    return {
      ref: slot.ref,
      stageId: slot.stageId,
      key: slot.key,
      state: slot.state,
      attempt: slot.state === 'ready' && slot.value ? slot.value.attempt : null,
      rows: slot.value?.rows ?? [],
      note: slot.note,
      readers,
      lineage,
      computedAt: slot.value?.computedAt ?? null,
    };
  }

  #materialisedReaders(ref: Ref): Ref[] {
    const out: Ref[] = [];
    for (const candidate of this.#dependents.get(ref) ?? []) {
      const slot = this.#slots.get(candidate);
      if (slot?.state === 'ready' && slot.value?.lineage.has(ref)) out.push(candidate);
    }
    return out;
  }

  #hasDirty(): boolean {
    return this.#dirtyRefs().length > 0;
  }

  #dirtyRefs(): Ref[] {
    const out: Ref[] = [];
    for (const slot of this.#slots.values()) {
      if (DIRTY_STATES.has(slot.state)) out.push(slot.ref);
    }
    return out;
  }

  // ---------------------------------------------------------------------------
  // Scheduling
  // ---------------------------------------------------------------------------

  #enqueueRecovery(trigger: string): void {
    if (this.#recoveryQueued) return;
    this.#recoveryQueued = true;
    this.#queue.push({
      reason: 'recovery',
      seeds: [],
      trigger,
      resolve: () => {},
      reject: () => {},
      internal: true,
    });
    this.#touch();
    void this.#pump();
  }

  async #pump(): Promise<void> {
    if (this.#pumping) return;
    this.#pumping = true;
    this.#running = true;
    this.#touch();
    try {
      while (this.#queue.length > 0) {
        const job = this.#queue.shift()!;
        if (job.internal) this.#recoveryQueued = false;
        let record: RunRecord | null = null;
        try {
          record = await this.#executeRun(job);
          job.resolve(record);
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err);
          this.#lastError = message;
          this.#touch();
          job.reject(err);
        }
        if (
          this.#autoRecover &&
          record !== null &&
          (record.interrupted || !record.ok) &&
          this.#hasDirty()
        ) {
          this.#enqueueRecovery(`after run ${record.run}`);
        }
      }
    } finally {
      this.#running = false;
      this.#pumping = false;
      this.#touch();
    }
  }

  // ---------------------------------------------------------------------------
  // Planning
  // ---------------------------------------------------------------------------

  async #executeRun(job: Job): Promise<RunRecord | null> {
    const startedAt = this.#clock();
    const epochStart = this.#epoch;

    const roots = this.#collectRoots(job);
    if (roots.size === 0) return null;

    const runId = ++this.#attemptSeq;
    const scope = this.#orderScope(roots);
    const scopedRefs = new Set(scope.map((e) => e.ref));
    const stages = this.#stageOrder.filter((id) =>
      this.#stageSlots.get(id)!.some((slot) => scopedRefs.has(slot.ref)),
    );

    const rec: MutableRun = {
      run: runId,
      reason: job.reason,
      trigger: job.trigger,
      stages,
      scope,
      written: [],
      discarded: [],
      failed: [],
      blocked: [],
      startedAt,
      finishedAt: null,
      ok: true,
      interrupted: false,
    };
    this.#runs.push(rec);
    this.#emit({
      kind: 'run-start',
      run: runId,
      reason: job.reason,
      trigger: job.trigger,
      scope: scope.length,
      at: startedAt,
    });
    this.#touch();

    const scoped = new Set(scope.map((e) => e.ref));
    for (const stageId of stages) {
      for (const slot of this.#stageSlots.get(stageId)!) {
        if (!scoped.has(slot.ref)) continue;
        await this.#computeSlot(runId, rec, slot, epochStart);
        // A deletion landed while this run was executing. Stop rather than
        // building anything else on top of a world the user just changed; the
        // remaining slivers stay dirty for a follow-up run.
        if (this.#epoch !== epochStart) {
          rec.interrupted = true;
          break;
        }
      }
      if (rec.interrupted) break;
    }

    rec.finishedAt = this.#clock();
    rec.interrupted = rec.interrupted || this.#epoch !== epochStart;
    rec.ok = rec.failed.length === 0 && rec.blocked.length === 0 && rec.discarded.length === 0;
    this.#emit({
      kind: 'run-end',
      run: runId,
      ok: rec.ok,
      written: rec.written.length,
      discarded: rec.discarded.length,
      failed: rec.failed.length,
      blocked: rec.blocked.length,
      interrupted: rec.interrupted,
      at: rec.finishedAt,
    });
    this.#touch();
    return rec as RunRecord;
  }

  /**
   * Roots of a run:
   *   - every dirty (missing / deleted / revoked / discarded / error) shard;
   *   - every partition of a seeded stage (`forced`);
   *   - every materialised descendant of a forced partition (`consistency`),
   *     because rewriting an upstream shard revokes its readers, and a reader
   *     must be rebuilt in the same run rather than left revoked.
   *
   * Ancestors are deliberately *not* pulled in: a current upstream shard is
   * reused, keeping the scope minimal.
   */
  #collectRoots(job: Job): Map<Ref, ScopeInfo> {
    const roots = new Map<Ref, ScopeInfo>();
    for (const slot of this.#slots.values()) {
      if (DIRTY_STATES.has(slot.state)) {
        roots.set(slot.ref, { cause: 'dirty', origin: slot.ref, because: null });
      }
    }
    for (const seed of job.seeds) {
      const seedSlots = this.#stageSlots.get(seed)!;
      for (const slot of seedSlots) {
        roots.set(slot.ref, { cause: 'forced', origin: slot.ref, because: null });
      }
      const seen = new Set<Ref>(seedSlots.map((s) => s.ref));
      const stack: Ref[] = [...seen];
      while (stack.length > 0) {
        const ref = stack.pop()!;
        for (const dependent of this.#dependents.get(ref) ?? []) {
          if (seen.has(dependent)) continue;
          seen.add(dependent);
          stack.push(dependent);
          if (!roots.has(dependent)) {
            roots.set(dependent, { cause: 'consistency', origin: ref, because: ref });
          }
        }
      }
    }
    return roots;
  }

  /** Roots, ordered topologically (dependencies before dependents). */
  #orderScope(roots: Map<Ref, ScopeInfo>): ScopeEntry[] {
    const entries: ScopeEntry[] = [];
    for (const stageId of this.#stageOrder) {
      for (const slot of this.#stageSlots.get(stageId)!) {
        const info = roots.get(slot.ref);
        if (!info) continue;
        entries.push({
          ref: slot.ref,
          stageId,
          cause: info.cause,
          because: info.because,
        });
      }
    }
    return entries;
  }

  // ---------------------------------------------------------------------------
  // Execution
  // ---------------------------------------------------------------------------

  async #computeSlot(
    runId: number,
    rec: MutableRun,
    slot: Slot,
    epochStart: number,
  ): Promise<void> {
    // A deletion that landed after this run was planned must be honoured: the
    // user removed the partition while the run was in flight, so we do not
    // resurrect it. Partitions deleted *before* the run are rebuilt normally.
    if (slot.state === 'deleted' && slot.deletedEpoch > epochStart) {
      rec.blocked.push(slot.ref);
      this.#emit({
        kind: 'blocked',
        run: runId,
        ref: slot.ref,
        reason: 'deleted during run; skipped',
        at: this.#clock(),
      });
      return;
    }

    // ---- capture inputs atomically ------------------------------------------
    const edges = this.#inputsByRef.get(slot.ref) ?? [];
    const captured: { edge: InputEdge; value: PartitionValue }[] = [];
    const inputs = new Map<string, (readonly string[])[]>();
    for (const edge of edges) {
      const inputSlot = this.#slots.get(edge.ref);
      if (!inputSlot || inputSlot.state !== 'ready' || !inputSlot.value) {
        this.#lose(runId, rec, slot, 'blocked', `input ${edge.ref} is ${inputSlot?.state ?? 'missing'}`);
        return;
      }
      captured.push({ edge, value: inputSlot.value });
      const rows = inputs.get(edge.dep);
      if (rows) rows.push(inputSlot.value.rows);
      else inputs.set(edge.dep, [inputSlot.value.rows]);
    }

    const token = ++this.#tokenSeq;
    slot.pending = token;
    slot.state = 'running';
    this.#touch();

    const stage = this.#stages.get(slot.stageId)!;
    const ctx: ComputeContext = {
      stageId: slot.stageId,
      key: slot.key,
      attempt: runId,
      inputs,
    };

    let rows: readonly string[];
    try {
      rows = await stage.compute(ctx);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.#lose(runId, rec, slot, 'error', `${stage.id}:${slot.key} compute failed: ${message}`);
      return;
    }

    // ---- commit validation: invalidate rather than merge --------------------
    // The shard itself was deleted while in flight; the fragment is orphaned.
    if (slot.pending !== token || this.#stateOf(slot) !== 'running') {
      this.#discard(runId, rec, slot, 'deleted during run; fragment discarded');
      return;
    }
    // Any captured input that is no longer the exact same materialisation means
    // the inputs changed mid-flight. Discard — never splice newer fragments in.
    for (const c of captured) {
      const inputSlot = this.#slots.get(c.edge.ref);
      if (
        !inputSlot ||
        inputSlot.state !== 'ready' ||
        inputSlot.value === null ||
        inputSlot.value !== c.value
      ) {
        this.#discard(runId, rec, slot, `input ${c.edge.ref} changed while computing ${slot.ref}`);
        return;
      }
    }

    const lineage = new Map<Ref, number>();
    for (const c of captured) lineage.set(c.edge.ref, c.value.attempt);
    slot.value = {
      ref: slot.ref,
      rows: [...rows],
      attempt: runId,
      lineage,
      computedAt: this.#clock(),
    };
    slot.state = 'ready';
    slot.note = null;
    slot.pending = null;
    rec.written.push(slot.ref);
    this.#emit({ kind: 'write', run: runId, ref: slot.ref, attempt: runId, at: this.#clock() });
    // Rule 2: a fresh materialisation invalidates everything already built on
    // top of the previous one, so no reader can be left holding stale rows
    // next to the new attempt.
    this.#revokeReaders(slot.ref, `${slot.ref} was rewritten in attempt ${runId}`);
    this.#touch();
  }

  /** A slot could not be computed because an input is unavailable. */
  #lose(
    runId: number,
    rec: MutableRun,
    slot: Slot,
    kind: 'blocked' | 'error',
    reason: string,
  ): void {
    slot.value = null;
    slot.state = kind === 'error' ? 'error' : 'revoked';
    slot.note = reason;
    slot.pending = null;
    (kind === 'error' ? rec.failed : rec.blocked).push(slot.ref);
    this.#revokeReaders(slot.ref, reason);
    this.#emit({ kind: kind === 'error' ? 'fail' : 'blocked', run: runId, ref: slot.ref, reason, at: this.#clock() });
    this.#touch();
  }

  /** Output computed but the world changed under it; drop it entirely. */
  #discard(runId: number, rec: MutableRun, slot: Slot, reason: string): void {
    if (this.#stateOf(slot) !== 'deleted') {
      slot.state = 'discarded';
      slot.note = reason;
    }
    slot.value = null;
    slot.pending = null;
    rec.discarded.push(slot.ref);
    rec.interrupted = true;
    this.#revokeReaders(slot.ref, reason);
    this.#emit({ kind: 'discard', run: runId, ref: slot.ref, reason, at: this.#clock() });
    this.#touch();
  }

  #revokeReaders(ref: Ref, reason: string): void {
    const seen = new Set<Ref>();
    const walk = (from: Ref): void => {
      for (const readerRef of this.#dependents.get(from) ?? []) {
        if (seen.has(readerRef)) continue;
        seen.add(readerRef);
        const reader = this.#slots.get(readerRef);
        if (reader && reader.state === 'ready' && reader.value) {
          reader.value = null;
          reader.state = 'revoked';
          reader.note = reason;
          reader.pending = null;
          this.#emit({ kind: 'revoke', ref: readerRef, cause: ref, at: this.#clock() });
        }
        walk(readerRef);
      }
    };
    walk(ref);
  }

  // ---------------------------------------------------------------------------
  // Bookkeeping
  // ---------------------------------------------------------------------------

  /** Reads a slot's state without letting TS narrow it to a prior assignment. */
  #stateOf(slot: Slot): PartitionState {
    return slot.state;
  }

  #emit(event: RunEvent): void {
    this.#events.push(event);
    if (this.#events.length > this.#maxEvents) {
      this.#events.splice(0, this.#events.length - this.#maxEvents);
    }
  }

  #touch(): void {
    this.#version += 1;
    this.#snapshotCache = null;
    for (const listener of this.#listeners) listener();
  }
}
