/**
 * U006 (w96) — core/core/src/types.ts parity additions (building-block layer).
 *
 * Each block covers one confirmed parity gap targeting types.ts, as a self-contained
 * typed schema field + a pure (non-display) helper/resolver. Mirrors the established
 * U006 pattern (types-u006-w88.test.ts). Display/rendering stays in the cli layer;
 * these only derive/validate data.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { nextTaskBudgetRemaining } from '../src/types';
import type {
  InferenceConfigImmediacy,
  SymlinkEditDisclosure,
  WorkerAttribution,
  TaskBudget,
  ReplNotification,
  NotificationPriority,
} from '../src/types';

// ---------------------------------------------------------------------------
// Gap 1: immediate inference-config command gating
// (parity: utils/immediateCommand.ts shouldInferenceConfigCommandBeImmediate)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap 7: diff-preview width knob
// (parity: NotebookEditPermissionRequest `verbose ? 120 : 80`)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap 10: symlink-target disclosure in the edit-approval prompt
// (parity: ShowInIDEPrompt.tsx symlinkTarget note)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap 8: worker/subagent attribution badge gate
// (parity: WorkerBadge.tsx — shown only for non-primary swarm workers)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap 19: per-turn taskBudget output-token countdown across compaction
// (parity: query.ts taskBudget remaining carryover)
// ---------------------------------------------------------------------------
describe('nextTaskBudgetRemaining', () => {
  const budget: TaskBudget = { total: 10_000 };
  it('subtracts from total on the first compaction', () => {
    assert.equal(nextTaskBudgetRemaining(budget, 3_000), 7_000);
  });
  it('subtracts from the prior remaining on subsequent compactions', () => {
    const r1 = nextTaskBudgetRemaining(budget, 3_000);
    assert.equal(nextTaskBudgetRemaining(budget, 2_000, r1), 5_000);
  });
  it('never goes negative', () => {
    assert.equal(nextTaskBudgetRemaining(budget, 50_000), 0);
    assert.equal(nextTaskBudgetRemaining(budget, 9_000, 1_000), 0);
  });
  it('clamps a negative pre-compact token count to zero (no budget refund)', () => {
    assert.equal(nextTaskBudgetRemaining(budget, -500, 4_000), 4_000);
  });
});

// ---------------------------------------------------------------------------
// Gap 14: in-REPL startup notification schema + queue planning
// (parity: context/notifications.tsx)
// ---------------------------------------------------------------------------
