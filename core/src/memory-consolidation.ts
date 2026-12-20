/**
 * Background memory-consolidation primitives (parity: the reference's
 * `services/autoDream/` — `autoDream.ts`, `consolidationLock.ts`,
 * `consolidationPrompt.ts`).
 *
 * A consolidation ("dream") pass is a reflective sweep over the auto-memory
 * directory that merges recent signal into durable, well-organized memories.
 * the reference gates how often it fires behind two scheduling knobs and records the
 * last run in a single dual-purpose lock file whose filesystem **mtime encodes
 * the last-consolidated timestamp** and whose body holds the holder PID — so one
 * `stat()` per turn answers "when did we last consolidate?" and a crash can
 * never strand the schedule (the mtime survives, a dead PID is reclaimed).
 *
 * These are the self-contained building blocks (core layer): the scheduling
 * config + validation, the mtime-is-timestamp lock, the due-gate, and the
 * consolidation-prompt builder. A background runner that actually drives the
 * pass is common-layer orchestration that composes them.
 */

import * as fs from 'fs';
import 'path';
import './memory';
import './logger';
import { CONSOLIDATION_TASK_TYPE, consolidationLockPath } from './memory-consolidation-build-consolidation-prompt';
import type { ConsolidationDebug, ConsolidationGate, ConsolidationProgress, ConsolidationScheduler, ConsolidationStatus } from './memory-consolidation-build-consolidation-prompt';
export { CONSOLIDATION_DEBUG_COMPONENT, CONSOLIDATION_SCHEDULE_REASONS, CONSOLIDATION_STATUS, buildConsolidationPrompt, consolidationLockPath, recordConsolidation } from './memory-consolidation-build-consolidation-prompt';
export type { AutoDreamConfig, ConsolidationDebug, ConsolidationGate, ConsolidationProgress, ConsolidationScheduleDecision, ConsolidationScheduleReason, ConsolidationScheduler, ConsolidationStatus, ConsolidationTurn } from './memory-consolidation-build-consolidation-prompt';

/**
 * DI seam for lock I/O (ESM `fs` is frozen under Node 26). Production defaults to
 * real `fs`; tests force the empty mkdir catch / verify-read catch / PID-mismatch
 * arms by swapping individual methods.
 */
export const _consolidationFsHooks: {
  mkdirSync: typeof fs.mkdirSync;
  writeFileSync: typeof fs.writeFileSync;
  readFileSync: typeof fs.readFileSync;
  statSync: typeof fs.statSync;
} = {
  mkdirSync: fs.mkdirSync.bind(fs),
  writeFileSync: fs.writeFileSync.bind(fs),
  readFileSync: fs.readFileSync.bind(fs),
  statSync: fs.statSync.bind(fs),
};

/**
 * The lock file's mtime IS the last-consolidated timestamp (ms since epoch);
 * `0` when no lock exists yet. Per-turn cost: a single `stat`.
 */
export function readLastConsolidatedAt(lockDir: string): number {
  try {
    return _consolidationFsHooks.statSync(consolidationLockPath(lockDir)).mtimeMs;
  } catch {
    return 0;
  }
}

/**
 * Typed parameters driving one background memory-consolidation ("dream") run —
 * the core-layer analog of the reference's `registerDreamTask` opts /
 * `DreamTaskState`. Bundles the three run parameters so a
 * consumer surfacing the run (footer pill, task dialog, `/dream`) carries the
 * same state the reference does:
 *
 * - `sessionsReviewing` — how many prior sessions this pass is consolidating
 *   (recorded for display / diagnostics; never negative, always an integer).
 * - `priorMtime` — the pre-acquire lock mtime stashed so an abort/kill can rewind
 *   the schedule exactly like a failed launch (see {@link rollbackConsolidationLock}).
 * - `abortController` — cancels the in-flight consolidation subagent.
 */
export interface ConsolidationRunParams {
  /** Task-type discriminator (always {@link CONSOLIDATION_TASK_TYPE}). */
  type: typeof CONSOLIDATION_TASK_TYPE;
  /** Count of prior sessions being consolidated in this pass (>= 0, integer). */
  sessionsReviewing: number;
  /** Pre-acquire lock mtime, for rewinding the schedule on abort. */
  priorMtime: number;
  /** Cancels the in-flight consolidation subagent. */
  abortController: AbortController;
  /**
   * Live progress of the run — a user-facing introspection surface (parity:
   * the reference's `DreamTaskState`: a ticking elapsed timer, a
   * `reviewing N sessions · M files touched` summary, a running/completed/error
   * status, and a per-turn transcript with tool counts). Created running by
   * {@link beginConsolidationRun}; mutate it with {@link recordConsolidationTurn} /
   * {@link recordConsolidationFileTouched} and seal it with
   * {@link completeConsolidationProgress} / {@link failConsolidationProgress}.
   */
  progress: ConsolidationProgress;
}
