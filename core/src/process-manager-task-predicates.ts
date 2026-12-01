// Split from process-manager.ts by hand extraction (wave).
import type { BackgroundProcess } from './process-manager-background-process';
import type { TaskStatus } from './process-manager-build-completion-summary';

/** Default per-task on-disk output cap (5 MB). */
export const MAX_OUTPUT_BYTES = 5 * 1024 * 1024;

/**
 * ACTIVE states — a task in one of these is in-flight and belongs in the
 * background-tasks indicator (parity with the reference's `isBackgroundTask`, which
 * admits BOTH `running` and `pending`). `pending` (accepted-but-not-started) is
 * active because the work is queued, not finished.
 */
const ACTIVE_TASK_STATUSES = new Set<TaskStatus>(['pending', 'running']);

/**
 * Whether a task status is ACTIVE (running or pending) — the two-state "in-flight"
 * predicate the reference uses to decide background-indicator membership (its
 * `isBackgroundTask` gate: `status !== 'running' && status !== 'pending'` ⇒ not a
 * background task). A queued/not-yet-started task counts as active so it is visible
 * as an in-flight affordance, not invisible until it starts. Shared one site
 * (No-Duplication rule) rather than inlining `status === 'running' || 'pending'`.
 */
export function isActiveTaskStatus(status: string | undefined): boolean {
  return !!status && ACTIVE_TASK_STATUSES.has(status as TaskStatus);
}

/**
 * Whether a tracked task belongs in the background-tasks indicator (parity with
 * the reference's `isBackgroundTask`): it must be ACTIVE (running|pending) AND not
 * explicitly foregrounded. A task whose `isBackgrounded` flag was set to `false`
 * via {@link ProcessManager.foregroundTask} is a FOREGROUND task pulled into the
 * main view and is excluded from the indicator until re-backgrounded; `undefined`
 * (the default — AMI tasks are background-by-construction) counts as a background
 * task. Mirrors the reference's `isBackgrounded === false` exclusion.
 */
export function isBackgroundTask(task: Pick<BackgroundProcess, 'status' | 'isBackgrounded'>): boolean {
  return isActiveTaskStatus(task.status) && task.isBackgrounded !== false;
}

/**
 * Grace period (ms) a TERMINAL task is retained after it finishes before it is
 * eligible for automatic eviction, mirroring the reference's panel-grace /
 * `evictAfter` retention window (teammateViewHelpers PANEL_GRACE_MS). A finished
 * task stays in the task table and on disk for this long so the model can still
 * read its output via task_output and see it in task_list; past the deadline it is
 * reaped opportunistically ({@link ProcessManager.pruneExpired}) so a long session
 * does not accumulate stale completed rows / orphaned output files without bound.
 */
export const TERMINAL_RETENTION_MS = 5 * 60_000; // 5 minutes

/** Cap on the retained per-task stderr tail ({@link InternalProcess._stderrTail}). */
export const STDERR_TAIL_CAP = 64 * 1024; // 64 KB

/**
 * Max bytes of NEW output surfaced per incremental delta by
 * {@link ProcessManager.reportOutputDelta}. A delta larger than this is tail-trimmed
 * to the last {@link OUTPUT_DELTA_MAX_BYTES} bytes (with the dropped prefix counted in
 * {@link OutputDelta.bytesOmitted}) so a burst of background output can never flood a
 * single model attachment. Parity with the reference bounding the per-report tail.
 */
export const OUTPUT_DELTA_MAX_BYTES = 4 * 1024; // 4 KB