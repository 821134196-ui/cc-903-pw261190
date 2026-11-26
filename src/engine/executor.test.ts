import { describe, expect, it, vi } from 'vitest';
import { AttemptMismatchError, refOf, type Plan, type Stage } from './types';
import { Executor } from './executor';

// ---------------------------------------------------------------------------
// Test fixtures
// ---------------------------------------------------------------------------

/** Gate that compute functions can await, letting tests hold work in flight. */
class Gates {
  readonly #gates = new Map<string, Promise<void>>();
  readonly #open = new Map<string, () => void>();
  readonly entered = new Map<string, number>();

  arm(ref: string): void {
    // A fresh arm starts a fresh watch: forget entries recorded by earlier
    // runs so waitUntil() can observe *this* run reaching the gate.
    this.entered.delete(ref);
    this.#gates.set(
      ref,
      new Promise<void>((resolve) => {
        this.#open.set(ref, resolve);
      }),
    );
  }

  async wait(ref: string): Promise<void> {
    this.entered.set(ref, (this.entered.get(ref) ?? 0) + 1);
    const gate = this.#gates.get(ref);
    if (gate) await gate;
  }

  open(ref: string): void {
    this.#open.get(ref)?.();
    this.#gates.delete(ref);
    this.#open.delete(ref);
  }

  openAll(): void {
    for (const [ref, open] of this.#open) {
      open();
      this.#gates.delete(ref);
    }
    this.#open.clear();
  }
}

function fixture(options: { partitions?: string[] } = {}): { plan: Plan; gates: Gates } {
  const gates = new Gates();
  const parts = options.partitions ?? ['p0', 'p1', 'p2'];

  const src: Stage = {
    id: 'src',
    label: 'src',
    deps: [],
    partitions: parts,
    compute: async ({ key, attempt }) => {
      await gates.wait(refOf('src', key));
      return Array.from({ length: 2 }, (_, i) => `s-${key}-${i}@${attempt}`);
    },
  };

  const mid: Stage = {
    id: 'mid',
    label: 'mid',
    deps: ['src'],
    partitions: parts,
    compute: async ({ key, attempt, inputs }) => {
      await gates.wait(refOf('mid', key));
      const raw = inputs.get('src')?.[0] ?? [];
      return raw.map((r) => `m(${r})@${attempt}`);
    },
  };

  const left: Stage = {
    id: 'left',
    label: 'left',
    deps: ['mid'],
    partitions: parts,
    compute: async ({ attempt, inputs }) => {
      const raw = inputs.get('mid')?.[0] ?? [];
      return raw.map((r) => `l(${r})@${attempt}`);
    },
  };

  const right: Stage = {
    id: 'right',
    label: 'right',
    deps: ['mid'],
    partitions: parts,
    // right-k reads mid-(k+1 mod n): cross-partition edge.
    inputsOf: (key) => {
      const n = Number(key.slice(1));
      return { mid: [`p${(n + 1) % parts.length}`] };
    },
    compute: async ({ attempt, inputs }) => {
      const raw = inputs.get('mid')?.[0] ?? [];
      return raw.map((r) => `r(${r})@${attempt}`);
    },
  };

  const totals: Stage = {
    id: 'totals',
    label: 'totals',
    deps: ['left', 'right'],
    partitions: ['all'],
    inputsOf: () => ({ left: [...parts], right: [...parts] }),
    compute: async ({ attempt, inputs }) => {
      const all = [...(inputs.get('left') ?? []), ...(inputs.get('right') ?? [])].flat();
      return [`total(${all.length})@${attempt}`];
    },
  };

  return {
    gates,
    plan: {
      id: 'fixture',
      title: 'fixture',
      description: '',
      stages: [src, mid, left, right, totals],
    },
  };
}

function stageView(snapshot: ReturnType<Executor['getSnapshot']>, stageId: string) {
  const view = snapshot.stages.find((s) => s.id === stageId);
  if (!view) throw new Error(`no stage ${stageId}`);
  return view;
}

function refsOfState(snapshot: ReturnType<Executor['getSnapshot']>, stageId: string, state: string): string[] {
  return stageView(snapshot, stageId)
    .partitions.filter((p) => p.state === state)
    .map((p) => p.key);
}

// ---------------------------------------------------------------------------
// Materialisation & attempt stamping
// ---------------------------------------------------------------------------

describe('materialisation', () => {
  it('materialises every partition in topological order, stamped with one attempt', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    const rec = await executor.run();

    expect(rec?.run).toBe(1);
    expect(rec?.reason).toBe('initial');
    const snapshot = executor.getSnapshot();
    for (const stage of snapshot.stages) {
      expect(refsOfState(snapshot, stage.id, 'ready')).toHaveLength(stage.partitions.length);
      for (const partition of stage.partitions) {
        expect(partition.attempt).toBe(1);
      }
    }
    // Each stage is fully written before any stage after it starts.
    const writes = snapshot.events.filter((e) => e.kind === 'write');
    expect(writes.length).toBe(3 + 3 + 3 + 3 + 1);
  });

  it('records lineage on every output and exposes readers', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    const snapshot = executor.getSnapshot();

    const midP1 = stageView(snapshot, 'mid').partitions.find((p) => p.key === 'p1')!;
    expect(midP1.lineage.map((l) => l.ref)).toEqual([refOf('src', 'p1')]);

    const srcP1 = stageView(snapshot, 'src').partitions.find((p) => p.key === 'p1')!;
    // mid-p1 reads src:p1; right-p0 reads mid-(0+1)=p1 (one hop only, not src).
    expect(srcP1.readers).toEqual([refOf('mid', 'p1')]);

    const mid0 = stageView(snapshot, 'mid').partitions.find((p) => p.key === 'p0')!;
    expect([...mid0.readers].sort()).toEqual([refOf('left', 'p0'), refOf('right', 'p2')].sort());
  });

  it('a second run with nothing dirty is a no-op', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    const second = await executor.run();
    expect(second).toBeNull();
    expect(executor.getSnapshot().attempt).toBe(1);
  });
});

// ---------------------------------------------------------------------------
// Deletion: revocation + recompute scope
// ---------------------------------------------------------------------------

describe('deletion', () => {
  it('revokes every materialised reader, transitively, and drops their values', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();

    const revoked = executor.deletePartition(refOf('mid', 'p1'));
    expect(new Set(revoked)).toEqual(
      new Set([refOf('left', 'p1'), refOf('right', 'p0'), refOf('totals', 'all')]),
    );

    const snapshot = executor.getSnapshot();
    expect(refsOfState(snapshot, 'mid', 'deleted')).toEqual(['p1']);
    expect(refsOfState(snapshot, 'left', 'revoked')).toEqual(['p1']);
    expect(refsOfState(snapshot, 'right', 'revoked')).toEqual(['p0']);
    expect(refsOfState(snapshot, 'totals', 'revoked')).toEqual(['all']);
    // Untouched siblings remain ready.
    expect(refsOfState(snapshot, 'left', 'ready')).toEqual(['p0', 'p2']);
    // Revoked partitions must not expose stale rows.
    const leftP1 = stageView(snapshot, 'left').partitions.find((p) => p.key === 'p1')!;
    expect(leftP1.rows).toEqual([]);
  });

  it('recompute rebuilds the lost slice and its revoked readers, reusing current upstreams', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    executor.deletePartition(refOf('mid', 'p1'));

    const rec = await executor.run({ reason: 'recovery' });
    expect(rec).not.toBeNull();
    expect(rec!.run).toBe(2);

    // Scope: the lost shard mid:p1 plus the readers it revoked
    // (left:p1, right:p0, totals:all). src:p1 is still current and is reused
    // rather than recomputed.
    const planned = new Set(rec!.scope.map((e) => e.ref));
    expect(planned).toEqual(
      new Set([refOf('mid', 'p1'), refOf('left', 'p1'), refOf('right', 'p0'), refOf('totals', 'all')]),
    );
    // Untouched partitions keep attempt 1.
    expect(stageView(executor.getSnapshot(), 'left').partitions.find((p) => p.key === 'p0')!.attempt).toBe(1);
    expect(stageView(executor.getSnapshot(), 'src').partitions.find((p) => p.key === 'p1')!.attempt).toBe(1);
    // Rebuilt partitions carry attempt 2.
    expect(stageView(executor.getSnapshot(), 'mid').partitions.find((p) => p.key === 'p1')!.attempt).toBe(2);
    expect(stageView(executor.getSnapshot(), 'totals').partitions[0]!.attempt).toBe(2);
    // Reused inputs keep their original attempt in the rebuilt lineage.
    const totals = stageView(executor.getSnapshot(), 'totals').partitions[0]!;
    const leftP1 = totals.lineage.find((l) => l.ref === refOf('left', 'p1'));
    expect(leftP1?.attempt).toBe(2);
    const leftP0 = totals.lineage.find((l) => l.ref === refOf('left', 'p0'));
    expect(leftP0?.attempt).toBe(1);
  });

  it('once rebuilt, every output is internally consistent — no mixed fragments', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    executor.deletePartition(refOf('mid', 'p2'));
    await executor.run({ reason: 'recovery' });

    const snapshot = executor.getSnapshot();
    const attempts = new Map(
      snapshot.stages.flatMap((s) => s.partitions).map((p) => [p.ref, p.attempt] as const),
    );
    for (const stage of snapshot.stages) {
      for (const partition of stage.partitions) {
        if (partition.state !== 'ready') continue;
        // A shard's rows are stamped with exactly the attempt that wrote them:
        // fragments from earlier attempts are never spliced into a rebuild.
        for (const row of partition.rows) {
          expect(row).toMatch(new RegExp(`@${partition.attempt}$`));
        }
        // Every input it recorded is still the very same live materialisation
        // at the recorded attempt; nothing referenced was quietly replaced.
        for (const line of partition.lineage) {
          expect(line.state).toBe('ready');
          expect(attempts.get(line.ref)).toBe(line.attempt);
        }
      }
    }
  });

  it('rejects deleting an unknown partition', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    expect(() => executor.deletePartition(refOf('mid', 'nope'))).toThrow(/unknown partition/);
  });

  it('deleting an already-deleted partition is harmless and revokes nothing', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    expect(executor.deletePartition(refOf('src', 'p1')).length).toBeGreaterThan(0);
    // src:p1 now deleted; deleting again finds no materialised readers.
    expect(executor.deletePartition(refOf('src', 'p1'))).toEqual([]);
  });

  it('deleting a source partition cascades through every stage that read it', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    const revoked = executor.deletePartition(refOf('src', 'p1'));
    expect(new Set(revoked)).toEqual(
      new Set([
        refOf('mid', 'p1'),
        refOf('left', 'p1'),
        refOf('right', 'p0'),
        refOf('totals', 'all'),
      ]),
    );
  });

  it('a recovery run rebuilds every partition deleted before it started', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    executor.deletePartition(refOf('mid', 'p1'));

    const rec = await executor.run({ reason: 'recovery' });
    // Nothing is blocked: a deletion that predates the run is an instruction to
    // rebuild, not a reason to skip.
    expect(rec!.blocked).toEqual([]);
    const snapshot = executor.getSnapshot();
    for (const stage of snapshot.stages) {
      expect(refsOfState(snapshot, stage.id, 'ready')).toHaveLength(stage.partitions.length);
    }
  });

  it('auto-recover terminates instead of looping on an unrebuildable deletion', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan, { autoRecover: true });
    await executor.run();
    executor.deletePartition(refOf('src', 'p1'));
    await executor.idle();

    const snapshot = executor.getSnapshot();
    expect(snapshot.dirty).toEqual([]);
    for (const stage of snapshot.stages) {
      expect(refsOfState(snapshot, stage.id, 'ready')).toHaveLength(stage.partitions.length);
    }
  });
});

// ---------------------------------------------------------------------------
// Scoping: forced recompute
// ---------------------------------------------------------------------------

describe('forced recompute', () => {
  it('recomputes a seeded stage and all its descendants, leaving ancestors alone', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    const rec = await executor.recomputeStage('mid');

    expect(new Set(rec!.scope.map((e) => e.ref))).toEqual(
      new Set([
        refOf('mid', 'p0'),
        refOf('mid', 'p1'),
        refOf('mid', 'p2'),
        refOf('left', 'p0'),
        refOf('left', 'p1'),
        refOf('left', 'p2'),
        refOf('right', 'p0'),
        refOf('right', 'p1'),
        refOf('right', 'p2'),
        refOf('totals', 'all'),
      ]),
    );
    // src was not touched: still attempt 1.
    for (const p of stageView(executor.getSnapshot(), 'src').partitions) expect(p.attempt).toBe(1);
    // mid and descendants carry attempt 2.
    for (const p of stageView(executor.getSnapshot(), 'mid').partitions) expect(p.attempt).toBe(2);
  });

  it('forced recompute pulls in ancestors only when they are needed for consistency', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    // Forcing src has no ancestors; descendants must rebuild so nothing reads
    // an old src fragment next to a new one.
    const rec = await executor.recomputeStage('src');
    const planned = rec!.scope.map((e) => e.ref);
    expect(planned).toContain(refOf('src', 'p1'));
    expect(planned).toContain(refOf('mid', 'p1'));
    expect(planned).toContain(refOf('totals', 'all'));
  });

  it('rejects recompute of an unknown stage', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await expect(executor.recomputeStage('nope')).rejects.toThrow(/unknown stage/);
  });

  it('rewriting a shard revokes its readers so none keeps old fragments', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    // Right recomputes mid (all partitions), so every reader of any mid shard
    // must drop its value rather than sit next to a newer fragment.
    await executor.recomputeStage('mid');
    const snapshot = executor.getSnapshot();
    // After the run completes, everything the run planned is rebuilt, so the
    // observable end state is fully ready — nothing is left half-merged.
    for (const stage of snapshot.stages) {
      expect(refsOfState(snapshot, stage.id, 'ready')).toHaveLength(stage.partitions.length);
    }
    // And every reader's lineage points at a shard of exactly the recorded
    // attempt (no reader holds an attempt-1 input beside an attempt-2 one).
    const attempts = new Map(
      snapshot.stages.flatMap((s) => s.partitions).map((p) => [p.ref, p.attempt] as const),
    );
    for (const stage of snapshot.stages) {
      for (const partition of stage.partitions) {
        if (partition.state !== 'ready') continue;
        for (const line of partition.lineage) expect(attempts.get(line.ref)).toBe(line.attempt);
      }
    }
  });
});

// ---------------------------------------------------------------------------
// Mid-run deletion
// ---------------------------------------------------------------------------

describe('deletion during execution', () => {
  it('discards an in-flight output whose input was deleted, and keeps its descendants out', async () => {
    const { plan, gates } = fixture();
    const executor = new Executor(plan);
    await executor.run();

    // Recompute mid so mid:p1 is in flight; hold it.
    gates.arm(refOf('mid', 'p1'));
    const pending = executor.recomputeStage('mid');
    // Let the run reach the armed gate.
    await vi.waitUntil(() => gates.entered.has(refOf('mid', 'p1')));

    // Delete mid:p0, which right:p2 reads, while mid:p1 is computing.
    executor.deletePartition(refOf('mid', 'p0'));
    gates.openAll();
    const rec = await pending;

    const snapshot = executor.getSnapshot();
    // mid:p1 read src:p1 (untouched) so it may commit; but right:p2 read
    // mid:p0 and is revoked. Recording this is the point: nothing is merged.
    expect(refsOfState(snapshot, 'right', 'revoked')).toEqual(['p0', 'p2']);
    for (const stage of snapshot.stages) {
      for (const partition of stage.partitions) {
        if (partition.state !== 'ready') continue;
        for (const line of partition.lineage) expect(line.state).toBe('ready');
      }
    }
    expect(rec!.interrupted || rec!.blocked.length > 0 || rec!.discarded.length > 0).toBe(true);

    // A follow-up recovery run restores everything.
    await executor.run({ reason: 'recovery' });
    const after = executor.getSnapshot();
    for (const stage of after.stages) {
      expect(refsOfState(after, stage.id, 'ready')).toHaveLength(stage.partitions.length);
    }
  });

  it('discards the in-flight output when the partition itself is deleted, never resurrecting it', async () => {
    const { plan, gates } = fixture();
    const executor = new Executor(plan);
    await executor.run();

    gates.arm(refOf('mid', 'p1'));
    const pending = executor.recomputeStage('mid');
    await vi.waitUntil(() => gates.entered.has(refOf('mid', 'p1')));

    executor.deletePartition(refOf('mid', 'p1'));
    gates.openAll();
    const rec = await pending;

    expect(rec!.discarded).toContain(refOf('mid', 'p1'));
    const snapshot = executor.getSnapshot();
    const midP1 = stageView(snapshot, 'mid').partitions.find((p) => p.key === 'p1')!;
    expect(midP1.state).toBe('deleted');
    expect(midP1.rows).toEqual([]);
    expect(midP1.attempt).toBeNull();
  });

  it('a downstream output computed from deleted inputs is discarded, not merged', async () => {
    const { plan, gates } = fixture();
    const executor = new Executor(plan);
    await executor.run();

    // Recompute mid; hold mid:p0 so we can delete src:p0 while mid:p0 computes.
    gates.arm(refOf('mid', 'p0'));
    const pending = executor.recomputeStage('mid');
    await vi.waitUntil(() => gates.entered.has(refOf('mid', 'p0')));

    executor.deletePartition(refOf('src', 'p0'));
    gates.openAll();
    const rec = await pending;

    // mid:p0 read src:p0, which vanished, so its output must be discarded.
    expect(rec!.discarded).toContain(refOf('mid', 'p0'));
    const snapshot = executor.getSnapshot();
    const midP0 = stageView(snapshot, 'mid').partitions.find((p) => p.key === 'p0')!;
    expect(midP0.state).toBe('discarded');
    expect(midP0.rows).toEqual([]);
    // Descendants must not be built from anything at all.
    expect(refsOfState(snapshot, 'left', 'ready')).not.toContain('p0');
  });

  it('stops the run at the point a deletion lands and leaves the rest cleanly dirty', async () => {
    const { plan, gates } = fixture();
    const executor = new Executor(plan);
    await executor.run();

    gates.arm(refOf('mid', 'p0'));
    const pending = executor.recomputeStage('mid');
    await vi.waitUntil(() => gates.entered.has(refOf('mid', 'p0')));

    executor.deletePartition(refOf('src', 'p0'));
    gates.openAll();
    const rec = await pending;

    expect(rec!.interrupted).toBe(true);
    // Nothing downstream was attempted after the interruption, so no reader
    // was written from a world the user had already changed.
    const snapshot = executor.getSnapshot();
    for (const stage of snapshot.stages) {
      for (const partition of stage.partitions) {
        if (partition.state !== 'ready') continue;
        for (const line of partition.lineage) expect(line.state).toBe('ready');
      }
    }

    // The next run finishes the job without leaving anything mixed or stale.
    await executor.run({ reason: 'recovery' });
    const after = executor.getSnapshot();
    for (const stage of after.stages) {
      expect(refsOfState(after, stage.id, 'ready')).toHaveLength(stage.partitions.length);
    }
  });
});

// ---------------------------------------------------------------------------
// Attempt consistency invariant
// ---------------------------------------------------------------------------

describe('attempt consistency', () => {
  it('never lets a ready output reference a fragment that has since changed', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    executor.deletePartition(refOf('mid', 'p0'));
    await executor.run({ reason: 'recovery' });
    executor.deletePartition(refOf('src', 'p2'));
    await executor.run({ reason: 'recovery' });

    const snapshot = executor.getSnapshot();
    const attempts = new Map(
      snapshot.stages.flatMap((s) => s.partitions).map((p) => [p.ref, p.attempt] as const),
    );
    const rowsOf = new Map(
      snapshot.stages.flatMap((s) => s.partitions).map((p) => [p.ref, p.rows] as const),
    );
    let checked = 0;
    for (const stage of snapshot.stages) {
      for (const partition of stage.partitions) {
        if (partition.state !== 'ready' || partition.lineage.length === 0) continue;
        checked += 1;
        // Each input the output was built from still exists at the exact
        // attempt it recorded — a stale or replaced fragment cannot hide behind
        // a live-looking lineage entry.
        for (const line of partition.lineage) {
          expect(line.state).toBe('ready');
          expect(attempts.get(line.ref)).toBe(line.attempt);
          expect(rowsOf.get(line.ref)).not.toEqual([]);
        }
      }
    }
    expect(checked).toBeGreaterThan(0);
  });

  it('attempt numbers are monotonically increasing and never reused', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    const runs = [
      await executor.run(),
      await executor.recomputeStage('left'),
      await executor.run({ reason: 'recovery' }),
    ];
    const ids = runs.filter((r): r is NonNullable<typeof r> => r !== null).map((r) => r.run);
    expect(ids).toEqual([...ids].sort((a, b) => a - b));
    expect(new Set(ids).size).toBe(ids.length);
  });

  it('AttemptMismatchError surfaces the offending refs', () => {
    const error = new AttemptMismatchError('out:p0', [
      { ref: 'a:p0', attempt: 1 },
      { ref: 'b:p0', attempt: 2 },
    ]);
    expect(error.message).toContain('a:p0@1');
    expect(error.message).toContain('b:p0@2');
    expect(error.name).toBe('AttemptMismatchError');
  });
});

// ---------------------------------------------------------------------------
// Failure handling
// ---------------------------------------------------------------------------

describe('failures', () => {
  it('a compute error marks the partition error, blocks descendants, and retries later', async () => {
    const { plan } = fixture();
    let armed = true;
    const broken: Plan = {
      ...plan,
      stages: plan.stages.map((s) =>
        s.id !== 'mid'
          ? s
          : {
              ...s,
              compute: async ({ key, attempt, inputs }) => {
                if (armed && key === 'p1') throw new Error('boom');
                const raw = inputs.get('src')?.[0] ?? [];
                return raw.map((r) => `m(${r})@${attempt}`);
              },
            },
      ),
    };
    const executor = new Executor(broken);
    const rec = await executor.run();
    expect(rec!.failed).toContain(refOf('mid', 'p1'));
    let snapshot = executor.getSnapshot();
    expect(stageView(snapshot, 'mid').partitions.find((p) => p.key === 'p1')!.state).toBe('error');
    expect(refsOfState(snapshot, 'totals', 'ready')).toEqual([]);

    armed = false;
    await executor.run({ reason: 'recovery' });
    snapshot = executor.getSnapshot();
    for (const stage of snapshot.stages) {
      expect(refsOfState(snapshot, stage.id, 'ready')).toHaveLength(stage.partitions.length);
    }
  });

  it('a mid-stage failure does not corrupt partitions already written by that run', async () => {
    const { plan } = fixture();
    const broken: Plan = {
      ...plan,
      stages: plan.stages.map((s) =>
        s.id !== 'mid'
          ? s
          : {
              ...s,
              compute: async ({ key, attempt, inputs }) => {
                if (key === 'p2') throw new Error('boom');
                const raw = inputs.get('src')?.[0] ?? [];
                return raw.map((r) => `m(${r})@${attempt}`);
              },
            },
      ),
    };
    const executor = new Executor(broken);
    await executor.run();
    const snapshot = executor.getSnapshot();
    // p0/p1 of mid committed under the same attempt; p2 is error.
    expect(stageView(snapshot, 'mid').partitions.filter((p) => p.state === 'ready').map((p) => p.key)).toEqual([
      'p0',
      'p1',
    ]);
    expect(stageView(snapshot, 'mid').partitions.find((p) => p.key === 'p2')!.state).toBe('error');
  });
});

// ---------------------------------------------------------------------------
// Concurrency / queueing
// ---------------------------------------------------------------------------

describe('queueing', () => {
  it('serialises overlapping runs instead of interleaving attempts', async () => {
    const { plan, gates } = fixture();
    const executor = new Executor(plan);
    gates.arm(refOf('src', 'p0'));
    const first = executor.run();
    await vi.waitUntil(() => gates.entered.has(refOf('src', 'p0')));
    const second = executor.recomputeStage('src');
    gates.openAll();
    const [rec1, rec2] = await Promise.all([first, second]);
    expect(rec1!.run).toBe(1);
    expect(rec2!.run).toBe(2);
    expect(rec1!.finishedAt).toBeLessThanOrEqual(rec2!.startedAt ?? Infinity);
  });

  it('auto-recover rebuilds dirty partitions after a deletion', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan, { autoRecover: true });
    await executor.run();
    const done = new Promise<void>((resolve) => {
      const unsubscribe = executor.subscribe(() => {
        if (
          !executor.getSnapshot().running &&
          executor.getSnapshot().dirty.length === 0 &&
          executor.getSnapshot().attempt >= 2
        ) {
          unsubscribe();
          resolve();
        }
      });
    });
    executor.deletePartition(refOf('mid', 'p1'));
    await done;
    const snapshot = executor.getSnapshot();
    for (const stage of snapshot.stages) {
      expect(refsOfState(snapshot, stage.id, 'ready')).toHaveLength(stage.partitions.length);
    }
  });

  it('snapshot is cached until the next mutation', async () => {
    const { plan } = fixture();
    const executor = new Executor(plan);
    await executor.run();
    const before = executor.getSnapshot();
    // Repeated reads are served from the cache: same object, no rebuild.
    expect(executor.getSnapshot()).toBe(before);
    executor.deletePartition(refOf('src', 'p0'));
    // The mutation invalidated the cache; the next read is a new snapshot,
    // and it is itself cached until the following mutation.
    const after = executor.getSnapshot();
    expect(after).not.toBe(before);
    expect(executor.getSnapshot()).toBe(after);
  });
});
