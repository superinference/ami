import * as fs from 'fs';
import { projectStateDir } from './reference-journal';
import { instanceScopedTempName } from './utils/runtime-namespace';
import * as path from 'path';
import { log as coreLog } from './logger';
import { parseEnvBool } from './utils/env';
import { isFsInaccessible } from './utils/errno';
import { LOCK_STALE_MS, MAX_AGE_DAYS, MAX_JOBS, MIN_INTERVAL_MS, isProcessRunning, parseCronLock, validateCronExpression, validateCronName, validateJitterConfig } from './cron-match-field';
import type { CronJitterConfig, CronJob } from './cron-match-field';
import {
  DEFAULT_CRON_JITTER,
  buildMissedCronTaskNotification,
  computeCronNextRun,
  computeOneShotBackJitter,
  computeRecurringForwardJitter,
  formatCronSchedule,
  resolveCronRuntimeJitter,
} from './cron-scheduler';
export { MAX_AGE_DAYS, MAX_CRON_NAME_LEN, fenceFor, fieldCoversFullRange, formatClockTime, isProcessRunning, localTimeZoneLabel, matchField, parseCronLock, to12Hour, validateCronExpression, validateCronName, validateJitterConfig, wrapPromptSafely } from './cron-match-field';
export type { CronJitterConfig, CronJob, CronLockRecord } from './cron-match-field';
export { DEFAULT_CRON_JITTER, cronRuntimeBehaviorNote } from './cron-scheduler';
const MAX_AGE_MS = MAX_AGE_DAYS * 24 * 60 * 60 * 1000;

/** True when a caught fs error is an expected "missing / inaccessible" condition
 *  (so the caller can treat it as an empty state silently) vs a genuine, unexpected
 *  read fault (I/O error, EISDIR, …) that deserves a logged diagnostic trail.
 *  Re-exported from the canonical {@link getErrnoCode} module (core/src/utils/errno.ts)
 *  — the single `ENOENT/EACCES/EPERM/ENOTDIR/ELOOP` classifier — so cron's persisted-state
 *  readers and every other fs catch block share ONE definition (no parallel errno set). */
export { isFsInaccessible };

export class CronScheduler {
  private jobs: Map<string, CronJob> = new Map();
  private cwd: string;
  private persistPath: string;
  private lockPath: string;
  private sessionId: string;
  private timers: Map<string, NodeJS.Timeout> = new Map();
  private tickInterval: NodeJS.Timeout | null = null;
  private jitterConfig: CronJitterConfig;
  /** Immutable baseline jitter (constructor value). `jitterConfig` is re-derived
   *  from this every tick so an operator env override can be widened/narrowed AND
   *  reverted live without a restart. */
  private baseJitter: CronJitterConfig;
  /** True while THIS scheduler currently owns the durable cron lock. Drives the
   *  per-tick heartbeat (lease refresh) and compromise detection. */
  private holdsLock = false;
  /** Directory watcher on the persisted-state file; picks up durable jobs added or
   *  removed by another process (or a hand edit) without a restart. */
  private watcher: fs.FSWatcher | null = null;
  /** When set and returning true, the tick defers firing (session is mid-turn). */
  private busyCheck: (() => boolean) | null = null;
  /** Invoked once with each recurring job that is auto-expired (aged past its
   *  maxAgeDays window) so the consumer can surface a USER-VISIBLE notice that the
   *  schedule has stopped — not just the internal coreLog. Mirrors the reference's guidance
   *  to tell the user a recurring task has auto-expired (src/tools/ScheduleCronTool/
   *  prompt.ts). Registered via {@link startTicker}; null = no notice (log only). */
  private onExpire: ((job: CronJob) => void) | null = null;
  /** Assistant-mode bypass: when active the busy/idle gate is ignored so a due job
   *  fires immediately (even mid-turn) instead of waiting for the next idle tick —
   *  a latency nicety for always-on assistant sessions that already have scheduled
   *  tasks at startup. Settable at runtime (setAssistantMode) or via the
   *  AMI_CRON_ASSISTANT_MODE env var, polled each tick. Mirrors the reference's
   *  assistantMode knob on the scheduler (src/hooks/useScheduledTasks.ts). */
  private assistantMode = false;
  /** Last session id we logged a "lock held by" contention line for. Suppresses
   *  repeat diagnostics while passively polling the same live owner every tick. */
  private lastBlockedBy: string | null = null;
  /** Bound process-exit release registered while this scheduler owns the lock, so
   *  an abrupt termination still frees the lock. Null when not registered. */
  private exitRelease: (() => void) | null = null;
  /** Injectable programmatic kill-switch, polled once at tick entry. While it
   *  returns true, tick() bails before firing/ageing anything — an already-running
   *  scheduler stops dead mid-session without being torn down, and firing resumes
   *  the moment it flips back. This is the CALLBACK form of the env-var
   *  {@link CronScheduler.isDisabled} gate: a consumer (e.g. a feature gate, or a
   *  teammate session that must let the lead own scheduled-task firing) can stop
   *  this scheduler instance without an env var. Mirrors the reference's isKilled() option
   *  (src/utils/cronScheduler.ts). Null = never killed by callback. */
  private killSwitch: (() => boolean) | null = null;
  /** Optional per-task predicate applied before ANY side effect. A job for which
   *  this returns false is entirely invisible to this scheduler instance: never
   *  fired, never stamped, never deleted/expired, never surfaced as missed, and
   *  absent from getNextFireTime(). Lets one scheduler be scoped to a subset of the
   *  tasks sharing a scheduled_tasks.json (e.g. a subagent session that should only
   *  fire its OWN jobs). Mirrors the reference's per-task filter option
   *  (src/utils/cronScheduler.ts). Null = every job is visible. */
  private taskFilter: ((job: CronJob) => boolean) | null = null;
  /** Optional liveness resolver for a job's owning teammate/sub-agent (agentId).
   *  When set and it reports a job's agentId is gone, a due recurring cron owned by
   *  that vanished teammate is pruned (with a diagnostic) instead of firing into
   *  nowhere every tick. Null = no target tracking (jobs always fire). Mirrors
   *  the reference's onFireTask orphaned-cron cleanup (src/hooks/useScheduledTasks.ts). */
  private agentAliveCheck: ((agentId: string) => boolean) | null = null;

  constructor(cwd: string, sessionId?: string, jitterConfig: CronJitterConfig = DEFAULT_CRON_JITTER) {
    // Fail fast on a mis-specified jitter config (inverted one-shot window, a
    // negative/NaN knob, …) rather than silently mis-jittering every fire.
    validateJitterConfig(jitterConfig);
    this.cwd = cwd;
    this.persistPath = path.join(projectStateDir(cwd), 'scheduled_tasks.json');
    this.lockPath = path.join(projectStateDir(cwd), 'cron.lock');
    this.sessionId = sessionId || `session_${process.pid}_${Date.now().toString(36)}`;
    this.jitterConfig = jitterConfig;
    this.baseJitter = jitterConfig;
    this.loadDurable();
  }

  /** True when the cron subsystem is disabled by operator kill-switch env var.
   *  FUNCTIONAL CHANGE (additive): the toggle is now read through the shared
   *  tolerant {@link parseEnvBool} instead of exact `=== '1'`/`=== 'true'`
   *  string compares, so the full case/whitespace-insensitive truthy vocabulary
   *  (`yes`/`on`/`y`/`t`/`enable`/`ON`/` 1 ` …) is honoured — matching every
   *  other boolean env toggle instead of silently ignoring a reasonable value. */
  static isDisabled(): boolean {
    return (
      parseEnvBool(process.env.AMI_DISABLE_CRON) ||
      parseEnvBool(process.env.CLAUDE_CODE_DISABLE_CRON)
    );
  }

  /** Narrower kill-switch than isDisabled(): when durable crons are gated off,
   *  new jobs are silently degraded to session-only (in-memory) rather than
   *  persisted to disk — the whole scheduler keeps working, but the model-chosen
   *  prompt is never written to scheduled_tasks.json. Returns true when disk
   *  persistence is allowed (the default). Mirrors the reference's isDurableCronEnabled()
   *  gate and reuses the same truthy-env convention as isDisabled(). */
  static isDurableEnabled(): boolean {
    return !(
      parseEnvBool(process.env.AMI_DISABLE_DURABLE_CRON) ||
      parseEnvBool(process.env.CLAUDE_CODE_DISABLE_DURABLE_CRON)
    );
  }

  /** Register a predicate; while it returns true the ticker defers firing jobs
   *  (e.g. the session is loading / mid-turn) so a fire never interrupts work. */
  setBusyCheck(fn: (() => boolean) | null): void {
    this.busyCheck = fn;
  }

  /** Register a drain callback invoked by {@link cancelPending} when a job is
   *  explicitly cancelled (cron_delete). A tick fires a due job by handing its
   *  run to `onDue` (the engine enqueues it as a system message); if the user
   *  then deletes that job, clearing the future timer alone is not enough — the
   *  already-enqueued (but not yet consumed) run would still execute the stale
   *  prompt. The engine registers a drain that removes those pending runs for the
   *  id and returns how many were dropped, so a cancel is a true abort, not just
   *  "stop future scheduling". Mirrors the reference's killShellTasks drain
   *  (dequeueAllMatching) alongside clearing the timer. */
  private cancelDrain: ((id: string) => number) | null = null;
  setCancelDrain(fn: ((id: string) => number) | null): void {
    this.cancelDrain = fn;
  }

  /** Drop any already-enqueued/in-flight run for `id` via the registered drain
   *  and return how many were cancelled (0 when nothing was pending or no drain
   *  is registered). Called by cron_delete after removing the job. */
  cancelPending(id: string): number {
    if (!this.cancelDrain) return 0;
    const n = this.cancelDrain(id);
    return Number.isFinite(n) && n > 0 ? n : 0;
  }

  /** Enable/disable assistant-mode bypass of the busy/idle gate at runtime. */
  setAssistantMode(on: boolean): void {
    this.assistantMode = on;
  }

  /** Register (or clear with null) the injectable programmatic kill-switch polled
   *  at tick entry. Complements the AMI_DISABLE_CRON env gate with a callback a
   *  consumer can flip at runtime (feature gate, teammate-vs-lead firing policy). */
  setKillSwitch(fn: (() => boolean) | null): void {
    this.killSwitch = fn;
  }

  /** Register (or clear with null) the per-task filter predicate. Honored by every
   *  task-visiting path (getDueJobs, getNextFireTime, detectMissedTasks, expireOld)
   *  so a filtered-out job is fully invisible to this scheduler instance. */
  setTaskFilter(fn: ((job: CronJob) => boolean) | null): void {
    this.taskFilter = fn;
  }

  /** Register (or clear with null) the owning-teammate liveness resolver used to
   *  prune a due recurring cron whose target agent has disappeared. */
  setAgentAliveCheck(fn: ((agentId: string) => boolean) | null): void {
    this.agentAliveCheck = fn;
  }

  /** True when the scheduler is currently gated off — either by the env kill-switch
   *  ({@link CronScheduler.isDisabled}) or the injectable {@link setKillSwitch}
   *  callback. Introspection surface so a diagnostic can report whether ticks are
   *  firing at all. */
  isKilled(): boolean {
    return CronScheduler.isDisabled() || (this.killSwitch?.() ?? false);
  }

  /** True when `job` is visible to this scheduler instance under the registered
   *  {@link setTaskFilter} predicate (always true when no filter is set). */
  private isVisible(job: CronJob): boolean {
    return !this.taskFilter || this.taskFilter(job);
  }

  /** True when assistant-mode bypass is in effect — either set via setAssistantMode
   *  or forced on by the AMI_CRON_ASSISTANT_MODE env var (operator override, polled
   *  each tick so it can be flipped without a restart). Introspection surface so a
   *  diagnostic can report whether the idle gate is currently bypassed. */
  isAssistantMode(): boolean {
    return this.assistantMode || parseEnvBool(process.env.AMI_CRON_ASSISTANT_MODE);
  }

  /** The jitter config in effect for the most recent tick (baseline merged with any
   *  live operator env override). Introspection surface for diagnostics. */
  getJitterConfig(): CronJitterConfig {
    return this.jitterConfig;
  }

  /** Resolve the effective jitter config for a tick. An operator may retune jitter
   *  LIVE (no restart) via env vars; each is applied over the construction baseline
   *  and reverts the moment the var is cleared. Mirrors the reference's getJitterConfig()
   *  being polled once per tick. Invalid/negative values fall back to the baseline. */
  private resolveRuntimeJitter(): CronJitterConfig {
    return resolveCronRuntimeJitter(this.baseJitter);
  }

  create(opts: { cron: string; prompt: string; name?: string; recurring?: boolean; durable?: boolean; agentId?: string; permanent?: boolean; maxRuns?: number; maxAgeDays?: number; utc?: boolean; model?: string; allowedTools?: string[] }): CronJob {
    if (this.jobs.size >= MAX_JOBS) {
      throw new Error(`Maximum of ${MAX_JOBS} cron jobs reached. Delete existing jobs first.`);
    }
    // Field-level validation up front with a clear error (not a brute-force throw).
    const validationError = validateCronExpression(opts.cron);
    if (validationError) {
      throw new Error(`Invalid cron expression: ${validationError}`);
    }
    // Optional human-readable label: validated at the engine boundary so every
    // consumer (not only the tool) rejects a blank/oversized name up front.
    const nameError = validateCronName(opts.name);
    if (nameError) {
      throw new Error(`Invalid cron ${nameError}.`);
    }
    // FUNCTIONAL: validate an optional per-job run budget — must be a positive
    // integer (a non-positive / fractional budget would retire the job instantly
    // or never, both of which are silent surprises).
    if (opts.maxRuns !== undefined && (!Number.isInteger(opts.maxRuns) || opts.maxRuns < 1)) {
      throw new Error(`maxRuns must be a positive integer (got ${opts.maxRuns}).`);
    }
    // FUNCTIONAL: expose the per-job expiry window at creation. Must be a
    // non-negative integer number of days; 0 means "never expire" (unlimited),
    // mirroring the reference's recurringMaxAgeMs===0 sentinel. A fractional/negative
    // value would silently truncate or disable expiry, so reject it up front.
    if (opts.maxAgeDays !== undefined && (!Number.isInteger(opts.maxAgeDays) || opts.maxAgeDays < 0)) {
      throw new Error(`maxAgeDays must be a non-negative integer (got ${opts.maxAgeDays}); use 0 for unlimited.`);
    }
    // Durable-teammate orphan guard: a durable job owned by a teammate/sub-agent
    // would orphan on restart — the teammate does not persist across sessions, so
    // the job's stored agentId would point at a nonexistent owner that can never
    // again fire, scope, or authorize it. Reject the request up front (session-only
    // durable-less jobs are fine for a teammate). Mirrors the reference's CronCreateTool
    // errorCode-4 "durable cron in teammate context" rejection.
    if ((opts.durable ?? false) && opts.agentId) {
      throw new Error(
        `A durable cron cannot be created by a teammate/sub-agent (agent ${opts.agentId}): it would orphan on restart because the teammate does not persist across sessions. Create it as the team lead, or omit durable to keep it session-only.`,
      );
    }
    const recurring = opts.recurring ?? true;
    const utc = opts.utc ?? false;
    // Runaway-schedule guard: a recurring job may not fire more often than the floor.
    if (recurring) {
      const nextTwo = this.computeNextRun(opts.cron, undefined, utc);
      if (nextTwo !== null) {
        const following = this.computeNextRun(opts.cron, nextTwo, utc);
        if (following !== null && following - nextTwo < MIN_INTERVAL_MS) {
          throw new Error(`Recurring cron fires more often than the ${MIN_INTERVAL_MS / 1000}s minimum interval.`);
        }
      }
    }
    const nextRun = this.computeNextRun(opts.cron, undefined, utc);
    // FUNCTIONAL: reject a structurally-valid-but-unsatisfiable schedule at the
    // engine boundary (e.g. "0 0 30 2 *", "0 0 31 4 *"). Previously such a job was
    // created with nextRun undefined and silently never fired — a dead job the
    // caller believed was scheduled. Now every consumer (not only the cron tool)
    // gets this guarantee.
    if (nextRun === null) {
      throw new Error(`Cron expression "${opts.cron}" never matches a real date (unsatisfiable schedule).`);
    }
    const id = `cron_${this.getNextIdNum()}_${Date.now().toString(36)}`;
    const job: CronJob = {
      id,
      cron: opts.cron,
      prompt: opts.prompt,
      ...(opts.name !== undefined ? { name: opts.name.trim() } : {}),
      recurring,
      // Durable kill-switch: a requested durable job is silently degraded to
      // session-only when disk persistence is gated off (no schema change, so
      // the model never sees a validation error if the gate flips mid-session).
      durable: (opts.durable ?? false) && CronScheduler.isDurableEnabled(),
      createdAt: Date.now(),
      nextRun,
      ...(opts.agentId ? { agentId: opts.agentId } : {}),
      ...(opts.permanent ? { permanent: true } : {}),
      ...(utc ? { utc: true } : {}),
      ...(opts.maxRuns !== undefined ? { maxRuns: opts.maxRuns, runCount: 0 } : {}),
      ...(opts.maxAgeDays !== undefined ? { maxAgeDays: opts.maxAgeDays } : {}),
      ...(opts.model ? { model: opts.model } : {}),
      ...(opts.allowedTools && opts.allowedTools.length > 0 ? { allowedTools: opts.allowedTools } : {}),
    };
    this.jobs.set(id, job);
    if (job.durable) this.saveDurable();
    return job;
  }

  /** Partially update a job's cron/prompt/recurring. Recomputes nextRun when the
   *  schedule changes. Returns the updated job or undefined if not found. */
  update(id: string, opts: { cron?: string; prompt?: string; recurring?: boolean }, agentId?: string): CronJob | undefined {
    const job = this.jobs.get(id);
    if (!job) return undefined;
    if (!this.isAuthorized(job, agentId)) {
      throw new Error(`Not authorized to update cron job ${id} (owned by another agent).`);
    }
    if (opts.cron !== undefined) {
      const err = validateCronExpression(opts.cron);
      if (err) throw new Error(`Invalid cron expression: ${err}`);
      job.cron = opts.cron;
      job.nextRun = this.computeNextRun(opts.cron, undefined, job.utc) ?? undefined;
    }
    if (opts.prompt !== undefined) job.prompt = opts.prompt;
    if (opts.recurring !== undefined) job.recurring = opts.recurring;
    if (job.durable) this.saveDurable();
    return job;
  }

  /** Fire a job immediately (run-now), returning it so the caller can dispatch
   *  the prompt. Advances the schedule exactly as a natural fire would. */
  runNow(id: string, agentId?: string): CronJob | undefined {
    const job = this.jobs.get(id);
    if (!job) return undefined;
    if (!this.isAuthorized(job, agentId)) {
      throw new Error(`Not authorized to run cron job ${id} (owned by another agent).`);
    }
    const snapshot = { ...job };
    this.markRun(id);
    return snapshot;
  }

  /** Ownership check: a job with no agentId is global; otherwise only its owner
   *  (or an unscoped/team-lead caller with no agentId) may act on it. */
  private isAuthorized(job: CronJob, agentId?: string): boolean {
    if (!job.agentId) return true;      // global job
    if (agentId === undefined) return true; // team-lead / unscoped caller sees all
    return job.agentId === agentId;
  }

  private getNextIdNum(): number {
    let maxId = 0;
    for (const [id] of this.jobs) {
      const match = id.match(/^cron_(\d+)/);
      if (match) {
        const num = parseInt(match[1], 10);
        if (num > maxId) maxId = num;
      }
    }
    return maxId + 1;
  }

  delete(id: string, agentId?: string): boolean {
    const job = this.jobs.get(id);
    if (!job) return false;
    // Cross-agent authorization: a teammate may only delete its own jobs.
    if (!this.isAuthorized(job, agentId)) {
      throw new Error(`Not authorized to delete cron job ${id} (owned by another agent).`);
    }
    const timer = this.timers.get(id);
    if (timer) {
      clearTimeout(timer);
      this.timers.delete(id);
    }
    this.jobs.delete(id);
    if (job.durable) this.saveDurable();
    return true;
  }

  /** List jobs. With an agentId, a teammate sees only its own jobs; an unscoped
   *  (team-lead) caller sees all. */
  list(agentId?: string): CronJob[] {
    const all = Array.from(this.jobs.values());
    if (agentId === undefined) return all;
    return all.filter(j => !j.agentId || j.agentId === agentId);
  }

  get(id: string): CronJob | undefined {
    return this.jobs.get(id);
  }

  /** Resolve jobs by their human-readable {@link CronJob.name}, scoped to what the
   *  caller may see (teammate scoping identical to {@link list}). Returns every
   *  match because names are NOT guaranteed unique — the caller decides how to
   *  handle 0 / 1 / many (e.g. address an ambiguous name by id instead). Matching
   *  is exact on the stored (trimmed) name. */
  findByName(name: string, agentId?: string): CronJob[] {
    return this.list(agentId).filter(j => j.name === name);
  }

  /** Epoch ms of the soonest scheduled fire across all loaded jobs, or null when
   *  nothing is pending (no jobs, or none with a computed nextRun). Lets a caller
   *  decide whether to keep an idle session warm for an imminent fire or let it go
   *  idle. Mirrors the reference's createCronScheduler().getNextFireTime(). */
  getNextFireTime(): number | null {
    let min = Infinity;
    for (const job of this.jobs.values()) {
      if (!this.isVisible(job)) continue; // filtered-out jobs don't count toward the next fire
      if (typeof job.nextRun === 'number' && job.nextRun < min) min = job.nextRun;
    }
    return min === Infinity ? null : min;
  }

  getDueJobs(): CronJob[] {
    const now = Date.now();
    const due: CronJob[] = [];
    for (const job of this.jobs.values()) {
      if (!this.isVisible(job)) continue; // filtered-out jobs are never fired
      if (!job.nextRun) continue;
      if (job.recurring) {
        // Forward jitter spreads recurring fires to avoid thundering herds; the
        // window is proportional to the REAL gap between this fire and the next.
        const nextAfter = this.safeComputeNextRun(job.cron, job.nextRun, job.utc);
        const gap = nextAfter !== null ? nextAfter - job.nextRun : null;
        const jitter = computeRecurringForwardJitter(gap, job.id, this.jitterConfig);
        if (now >= job.nextRun + jitter) due.push(job);
      } else {
        // One-shot: small BACKWARD (early) jitter, gated to non-pinned minutes so
        // a user-pinned :00/:30 fire time is preserved exactly.
        const fireMinute = new Date(job.nextRun).getMinutes();
        const pinned = fireMinute % this.jitterConfig.oneShotMinuteMod === 0;
        const back = pinned ? 0 : this.oneShotBackJitter(job.id);
        if (now >= job.nextRun - back) due.push(job);
      }
    }
    return due;
  }

  private oneShotBackJitter(jobId: string): number {
    return computeOneShotBackJitter(jobId, this.jitterConfig);
  }

  markRun(id: string, deferSave = false): void {
    const job = this.jobs.get(id);
    if (!job) return;
    job.lastRun = Date.now();
    job.lastFiredAt = Date.now();
    // FUNCTIONAL: per-job run budget. Count this fire when a budget is set, and
    // retire the job once the budget is exhausted so a "run N times" schedule stops
    // firing on its own (kill-switch at the job level, not just the global env).
    if (job.maxRuns !== undefined) {
      job.runCount = (job.runCount ?? 0) + 1;
    }
    const budgetExhausted = job.maxRuns !== undefined && (job.runCount ?? 0) >= job.maxRuns;
    if (job.recurring && !budgetExhausted) {
      // Never throw inside the fire loop: a cron that no longer has a future
      // match leaves nextRun undefined (the job simply stops firing).
      job.nextRun = this.safeComputeNextRun(job.cron, undefined, job.utc) ?? undefined;
    } else {
      // One-shot, or a recurring job that has used up its run budget → remove it.
      this.jobs.delete(id);
    }
    // Callers firing several jobs in one tick pass deferSave=true and persist
    // once afterwards (batched write); single-fire callers persist immediately.
    if (!deferSave) this.saveDurable();
  }

  /** computeNextRun that never throws — returns null on invalid/no-match. Used
   *  in the fire loop and missed-task detection so a single bad job can't crash
   *  the scheduler. */
  safeComputeNextRun(cron: string, fromTime?: number, utc = false): number | null {
    try {
      return this.computeNextRun(cron, fromTime, utc);
    } catch {
      return null;
    }
  }

  startTicker(onDue: (job: CronJob) => void, onExpire?: (job: CronJob) => void): void {
    if (this.tickInterval) return;
    // Record the (optional) auto-expiry notice sink so expireOld can surface a
    // user-visible "this recurring schedule has reached its N-day limit" message.
    this.onExpire = onExpire ?? null;
    this.tickInterval = setInterval(() => this.tick(onDue), 5_000);
    this.tickInterval.unref();
    this.startWatching();
  }

  /** Watch the persisted-state file so durable jobs added/removed by another
   *  process (or a hand edit) are reflected live, without restarting. The directory
   *  is watched (not the file) because the atomic temp+rename save replaces the
   *  inode, which breaks a watch bound directly to the file on most platforms. */
  private startWatching(): void {
    if (this.watcher) return;
    try {
      const dir = path.dirname(this.persistPath);
      fs.mkdirSync(dir, { recursive: true });
      const target = path.basename(this.persistPath);
      this.watcher = fs.watch(dir, (_event, filename) => {
        if (filename && filename.toString() === target) this.reloadDurable();
      });
      // Never keep the event loop alive just for the watcher.
      this.watcher.unref?.();
    } catch { /* fs.watch unsupported here → degrade to load-once semantics */ }
  }

  private stopWatching(): void {
    if (this.watcher) {
      try { this.watcher.close(); } catch { /* already closed */ }
      this.watcher = null;
    }
  }

  /** Re-read the durable state file and reconcile it against the in-memory jobs:
   *  upsert every valid durable entry, and drop durable jobs that disappeared from
   *  disk. Session-only (non-durable) jobs are left untouched. Deliberately lenient
   *  (never deletes the file) since a watch event can arrive mid-write. */
  private reloadDurable(): void {
    let raw: string;
    try {
      raw = fs.readFileSync(this.persistPath, 'utf-8');
    } catch {
      // File removed externally → forget every durable job.
      for (const [id, job] of this.jobs) if (job.durable) this.jobs.delete(id);
      return;
    }
    let data: unknown;
    try { data = JSON.parse(raw); } catch { return; } // mid-write / corrupt → ignore
    if (!Array.isArray(data)) return;
    const seen = new Set<string>();
    for (const entry of data) {
      if (!this.isValidPersistedJob(entry) || !entry.durable) continue;
      seen.add(entry.id);
      this.jobs.set(entry.id, entry);
    }
    for (const [id, job] of this.jobs) {
      if (job.durable && !seen.has(id)) this.jobs.delete(id);
    }
  }

  /** One scheduler tick: expire stale jobs, then run every due job once. Firing
   *  is deferred while the session is busy (mid-turn) so a cron never interrupts
   *  in-flight work — the job stays due and fires on a later tick. */
  private tick(onDue: (job: CronJob) => void): void {
    // Mid-session kill-switch: the operator may flip the disable env var AFTER
    // the scheduler started. Poll it every tick so an already-running scheduler
    // stops firing (and ageing) the moment the gate flips, without being torn
    // down — the timer keeps running and firing resumes if the gate clears.
    // Mirrors the reference's isKilled() option (polled once per check() tick). The env
    // gate and the injectable callback kill-switch ({@link setKillSwitch}) are both
    // polled here so either can stop an already-running scheduler mid-session.
    if (this.isKilled()) return;
    // Operator may retune jitter live (no restart); re-resolve once per tick.
    this.jitterConfig = this.resolveRuntimeJitter();
    // Keep our durable lease fresh (heartbeat) and detect if it was stolen/removed.
    this.heartbeatLock();
    this.expireOld(onDue);
    // Idle gate: defer firing while the session is mid-turn so a cron never
    // interrupts in-flight work — UNLESS assistant-mode bypass is active, in which
    // case a due job fires immediately for lower latency.
    if (this.busyCheck?.() && !this.isAssistantMode()) return;
    const due = this.getDueJobs();
    // Batched fire-stamp persistence: N durable fires in one tick coalesce into
    // a single saveDurable() write instead of one write per fired job. markRun is
    // called with deferSave=true so the schedule mutations accumulate in memory,
    // then one write persists them all at the end of the tick.
    let durableFired = false;
    for (const job of due) {
      // Orphan cleanup: a recurring cron owned by a teammate/sub-agent that has
      // disappeared would otherwise fire into nowhere every tick. When a liveness
      // resolver is registered and reports the owner is gone, log a diagnostic and
      // prune the job instead of firing it. Mirrors the reference's onFireTask orphaned-
      // cron removal (src/hooks/useScheduledTasks.ts).
      if (job.agentId && this.agentAliveCheck && !this.agentAliveCheck(job.agentId)) {
        coreLog('cron', `teammate ${job.agentId} gone, removing orphaned cron ${job.id}`);
        this.delete(job.id); // delete() clears any timer and persists if durable
        continue;
      }
      if (job.durable && !this.acquireLock()) continue;
      if (job.durable) durableFired = true;
      this.markRun(job.id, true);
      onDue(job);
    }
    if (durableFired) this.saveDurable();
  }

  stopTicker(): void {
    if (this.tickInterval) {
      clearInterval(this.tickInterval);
      this.tickInterval = null;
    }
    this.stopWatching();
    this.releaseLock();
  }

  /** Per-tick lease heartbeat. While we hold the durable lock, refresh its
   *  timestamp so a long-lived-but-alive holder is never judged stale by the
   *  timestamp fallback (used when the owning pid is unknown, e.g. a different
   *  host). If the lock file vanished or a different session overwrote it, our
   *  lease is compromised — we yield it so the new owner fires unopposed. */
  private heartbeatLock(): void {
    if (!this.holdsLock) return;
    let raw: string | null = null;
    try {
      raw = fs.readFileSync(this.lockPath, 'utf-8');
    } catch {
      raw = null; // missing or unreadable
    }
    const lock = raw !== null ? parseCronLock(raw) : null;
    if (!lock || lock.sessionId !== this.sessionId) {
      this.onLockCompromised(lock ? `taken over by ${lock.sessionId}` : 'removed');
      return;
    }
    try {
      fs.writeFileSync(this.lockPath, JSON.stringify({
        sessionId: this.sessionId,
        pid: process.pid,
        timestamp: Date.now(),
      }));
    } catch { /* best effort — we still believe we hold the lease */ }
  }

  /** Handle loss of our durable lease: stop considering ourselves the owner and
   *  drop the exit-release registration so we never delete the new owner's lock.
   *  The next tick's acquireLock() will re-contend cleanly. */
  private onLockCompromised(reason: string): void {
    if (this.exitRelease) {
      activeCronLockReleases.delete(this.exitRelease);
      this.exitRelease = null;
    }
    this.holdsLock = false;
    this.lastBlockedBy = null;
    coreLog('cron', `cron lock compromised (${reason}); yielding the lease`);
  }

  private acquireLock(): boolean {
    try {
      if (fs.existsSync(this.lockPath)) {
        let raw: string | null = null;
        try {
          raw = fs.readFileSync(this.lockPath, 'utf-8');
        } catch {
          raw = null; // unreadable → treat as stale and reclaim
        }
        // Schema-validated parse: anything that is not a well-formed lock record
        // (unparseable, non-object, or missing/mis-typed fields) is reclaimed as stale.
        const lock = raw !== null ? parseCronLock(raw) : null;
        if (lock) {
          // We already own it (idempotent re-acquire). After --resume the sessionId
          // is restored but the process has a new PID; rewrite the lock with the
          // live PID so other sessions see a live owner and don't steal the lease.
          if (lock.sessionId === this.sessionId) {
            if (lock.pid !== process.pid) {
              try {
                fs.writeFileSync(this.lockPath, JSON.stringify({
                  sessionId: this.sessionId,
                  pid: process.pid,
                  timestamp: Date.now(),
                }));
                coreLog('cron', `Re-acquired cron lock with new pid ${process.pid} (session ${this.sessionId}, was pid ${lock.pid})`);
              } catch { /* best effort — we still own the lease */ }
            }
            this.lastBlockedBy = null;
            this.registerExitRelease();
            return true;
          }
          // Liveness = a live owning PID OR a recently-refreshed heartbeat. The
          // holder refreshes lock.timestamp every tick (heartbeatLock), so a
          // long-running-but-alive owner whose pid we can't probe (e.g. a different
          // host) is kept alive by its advancing timestamp instead of being falsely
          // reclaimed after the fixed stale window.
          const heartbeatFresh = Date.now() - lock.timestamp < LOCK_STALE_MS;
          const ownerAlive = isProcessRunning(lock.pid) || heartbeatFresh;
          if (ownerAlive) {
            // Contention diagnostic, de-duplicated: log once per distinct owner so a
            // passive session polling a live owner every tick does not spam the log.
            if (this.lastBlockedBy !== lock.sessionId) {
              this.lastBlockedBy = lock.sessionId;
              coreLog('cron', `cron lock held by session ${lock.sessionId} (pid ${lock.pid})`);
            }
            return false; // live owner — never steal the lease
          }
          coreLog('cron', `Reclaiming stale lock from dead owner (pid ${lock.pid}, session ${lock.sessionId})`);
        } else {
          coreLog('cron', 'Reclaiming corrupt/unparseable cron lock');
        }
        try { fs.unlinkSync(this.lockPath); } catch { /* race with another cleaner */ }
      }
      const dir = path.dirname(this.lockPath);
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(this.lockPath, JSON.stringify({
        sessionId: this.sessionId,
        pid: process.pid,
        timestamp: Date.now(),
      }), { flag: 'wx' });
      this.lastBlockedBy = null;
      this.registerExitRelease();
      coreLog('cron', `Acquired cron lock (session ${this.sessionId}, pid ${process.pid})`);
      return true;
    } catch {
      return false;
    }
  }

  /** Register a process-exit release for the lock once per acquisition, so an
   *  abrupt termination (signal/crash) still frees the lock even if stopTicker()
   *  is never reached. Idempotent while already registered. */
  private registerExitRelease(): void {
    this.holdsLock = true;
    if (this.exitRelease) return;
    this.exitRelease = () => this.releaseLock();
    activeCronLockReleases.add(this.exitRelease);
    installCronExitHook();
  }

  private releaseLock(): void {
    if (this.exitRelease) {
      activeCronLockReleases.delete(this.exitRelease);
      this.exitRelease = null;
    }
    this.holdsLock = false;
    this.lastBlockedBy = null;
    try {
      if (fs.existsSync(this.lockPath)) {
        const lock = parseCronLock(fs.readFileSync(this.lockPath, 'utf-8'));
        if (lock && lock.sessionId === this.sessionId) {
          fs.unlinkSync(this.lockPath);
          // Lock-lifecycle introspection: pair the acquire/reclaim logs with a
          // release line so the full lease lifecycle is observable in the log.
          coreLog('cron', `Released cron lock (session ${this.sessionId}, pid ${process.pid})`);
        }
      }
    } catch { /* ignore */ }
  }

  detectMissedTasks(): CronJob[] {
    const now = Date.now();
    const missed: CronJob[] = [];
    for (const job of this.jobs.values()) {
      if (!this.isVisible(job)) continue; // filtered-out jobs are never surfaced as missed
      if (job.recurring) {
        // Recurring: a scheduled fire fell between the last fire and now.
        const nextRun = this.safeComputeNextRun(job.cron, job.lastFiredAt ?? job.createdAt, job.utc);
        if (nextRun !== null && nextRun < now) missed.push(job);
      } else {
        // One-shot: never fired AND its scheduled time has already passed.
        if (job.lastFiredAt) continue;
        const nextRun = job.nextRun ?? this.safeComputeNextRun(job.cron, job.createdAt, job.utc);
        if (nextRun !== null && nextRun < now) missed.push(job);
      }
    }
    return missed;
  }

  /** Build a single user-facing notification for one or more missed scheduled
   *  tasks. Plural-aware; states the task(s) were missed while AMI was not running
   *  and have already been removed from the schedule; and — crucially — instructs
   *  the model to confirm with the user (AskUserQuestion) BEFORE running any of them,
   *  so a missed prompt never silently re-runs autonomously. Each prompt is wrapped
   *  in a backtick-run-safe fence (fenceFor) so an embedded ``` cannot break out and
   *  un-wrap the trailing guidance (prompt-injection containment), and carries a
   *  `[<schedule>, created <timestamp>]` meta line. Mirrors the reference's
   *  buildMissedTaskNotification (src/utils/cronScheduler.ts). Returns '' for an
   *  empty list so callers can treat "no missed tasks" uniformly. */
  buildMissedTaskNotification(jobs: CronJob[]): string {
    return buildMissedCronTaskNotification(jobs);
  }

  /** Startup catch-up for ONE-SHOT tasks whose fire window elapsed while AMI was
   *  offline. Removes each missed one-shot from the schedule BEFORE returning (so it
   *  can never auto-fire unconfirmed on the next tick, and is not re-detected on a
   *  later call — dedup + anti-re-fire guard), and returns a single ask-before-run
   *  notification, or null when nothing was missed. Recurring missed jobs are
   *  intentionally left untouched — they resume firing naturally on the next tick.
   *  Mirrors the reference's load(initial) one-shot-only missed-task surfacing (surface,
   *  delete-before-notify). This is the wired consumer of detectMissedTasks +
   *  buildMissedTaskNotification. */
  takeMissedOneShotNotification(): string | null {
    const missedOneShots = this.detectMissedTasks().filter(job => !job.recurring);
    if (missedOneShots.length === 0) return null;
    const notification = this.buildMissedTaskNotification(missedOneShots);
    for (const job of missedOneShots) this.delete(job.id);
    return notification;
  }

  computeNextRun(cron: string, fromTime?: number, utc = false): number | null {
    return computeCronNextRun(cron, fromTime, utc);
  }

  formatSchedule(cron: string, opts?: { utc?: boolean }): string {
    return formatCronSchedule(cron, opts);
  }

  private expireOld(onDue?: (job: CronJob) => void): void {
    const now = Date.now();
    for (const [id, job] of this.jobs) {
      if (!this.isVisible(job)) continue;     // filtered-out jobs are never expired by this instance
      if (!job.recurring) continue;
      if (job.permanent) continue;            // permanent jobs never age out
      const maxAgeDays = job.maxAgeDays ?? MAX_AGE_DAYS;
      if (maxAgeDays === 0) continue;         // 0 = unlimited
      const maxAge = maxAgeDays * 86400000;
      if (now - job.createdAt > maxAge) {
        // Aged recurring task fires one FINAL time before deletion so a
        // long-lived reminder isn't silently dropped.
        if (onDue && job.nextRun && now >= job.nextRun) {
          this.markRun(id);
          onDue(job);
        }
        // Snapshot BEFORE delete so the user-visible notice carries the job detail.
        const expired = { ...job };
        this.delete(id);
        coreLog('cron', `Expired recurring job ${id} after ${maxAgeDays} days`);
        // User-visible auto-expiry notice (not just the internal coreLog): tell the
        // user the recurring schedule has reached its limit and stopped firing.
        this.onExpire?.(expired);
      }
    }
  }

  private loadDurable(): void {
    let raw: string;
    try {
      raw = fs.readFileSync(this.persistPath, 'utf-8');
    } catch (err) {
      // A missing or inaccessible file is the normal empty state and is silent;
      // an UNEXPECTED read fault (I/O error, EISDIR, a directory where the file
      // should be, …) is a real failure and must leave a diagnostic trail instead
      // of vanishing identically to "no tasks yet". Mirrors the reference's readCronTasks
      // isFsInaccessible→silent vs logError split (src/utils/cronTasks.ts).
      if (!isFsInaccessible(err)) {
        const msg = err instanceof Error ? err.message : String(err);
        coreLog('cron', `Failed to read scheduled_tasks.json: ${msg}`);
      }
      return;
    }
    let data: unknown;
    try {
      data = JSON.parse(raw);
    } catch {
      // Corrupt persisted state — delete it so one bad file never blocks startup.
      coreLog('cron', 'Deleting corrupt scheduled_tasks.json');
      try { fs.unlinkSync(this.persistPath); } catch { /* best effort */ }
      return;
    }
    if (!Array.isArray(data)) {
      try { fs.unlinkSync(this.persistPath); } catch { /* best effort */ }
      return;
    }
    for (const entry of data) {
      // Per-task validation of untrusted on-disk JSON: shape + cron re-validation.
      if (!this.isValidPersistedJob(entry)) {
        coreLog('cron', `Dropping invalid persisted cron entry: ${JSON.stringify(entry)?.slice(0, 80)}`);
        continue;
      }
      if (entry.durable) this.jobs.set(entry.id, entry);
    }
  }

  private isValidPersistedJob(entry: unknown): entry is CronJob {
    if (!entry || typeof entry !== 'object') return false;
    const j = entry as Record<string, unknown>;
    if (typeof j.id !== 'string' || typeof j.cron !== 'string' || typeof j.prompt !== 'string') return false;
    if (typeof j.recurring !== 'boolean' || typeof j.durable !== 'boolean') return false;
    // A corrupt on-disk name (non-string / blank / oversized) must not smuggle an
    // invalid label into a persisted job — re-validate with the canonical rule.
    if (j.name !== undefined && validateCronName(j.name as string | undefined) !== null) return false;
    if (typeof j.createdAt !== 'number') return false;
    if (validateCronExpression(j.cron) !== null) return false; // re-validate the stored cron
    // Validate the optional run-budget fields so a corrupt on-disk maxRuns/runCount
    // cannot smuggle in a job that fires forever or is retired with a bogus count.
    if (j.maxRuns !== undefined && (!Number.isInteger(j.maxRuns) || (j.maxRuns as number) < 1)) return false;
    if (j.runCount !== undefined && (!Number.isInteger(j.runCount) || (j.runCount as number) < 0)) return false;
    // A corrupt on-disk maxAgeDays (negative / fractional) could silently disable or
    // truncate expiry, so reject the whole entry rather than trust it.
    if (j.maxAgeDays !== undefined && (!Number.isInteger(j.maxAgeDays) || (j.maxAgeDays as number) < 0)) return false;
    // A corrupt on-disk `utc` flag must not smuggle a non-boolean into the compute
    // path (which branches on truthiness) — reject the whole entry.
    if (j.utc !== undefined && typeof j.utc !== 'boolean') return false;
    return true;
  }

  /** Low-level file write seam. Overridable in tests to simulate a crash mid-write
   *  so the atomic-save guarantee can be verified. Production impl is a plain write. */
  protected rawWriteFile(filePath: string, data: string): void {
    fs.writeFileSync(filePath, data, 'utf-8');
  }

  private saveDurable(): void {
    const dir = path.dirname(this.persistPath);
    const durable = Array.from(this.jobs.values()).filter(j => j.durable);
    const data = JSON.stringify(durable, null, 2);
    try {
      fs.mkdirSync(dir, { recursive: true });
      // FUNCTIONAL: atomic persistence. Write to a sibling temp file, then rename
      // it over the target (rename is atomic on the same filesystem). A crash or
      // disk error mid-write can no longer leave a half-written
      // scheduled_tasks.json that loadDurable would reject and delete, losing every
      // durable job. On write failure the temp file is cleaned up and the existing
      // persisted state is left untouched.
      const tmp = instanceScopedTempName(this.persistPath);
      try {
        this.rawWriteFile(tmp, data);
        fs.renameSync(tmp, this.persistPath);
      } catch {
        try { fs.unlinkSync(tmp); } catch { /* temp already gone */ }
      }
    } catch { /* best effort */ }
  }
}

// Release handlers for cron locks held by THIS process, run on graceful exit so a
// lock is freed even if stopTicker() is never reached (signal / crash / forgotten
// cleanup). Mirrors the session-lock exit-cleanup registry in session.ts.
const activeCronLockReleases = new Set<() => void>();
let cronExitHookInstalled = false;
function installCronExitHook(): void {
  if (cronExitHookInstalled) return;
  cronExitHookInstalled = true;
  process.once('exit', releaseAllCronLocks);
}

/** Release every cron lock this process still holds. Registered as the
 *  process-exit cleanup and callable directly (introspection / shutdown). */
export function releaseAllCronLocks(): void {
  for (const release of [...activeCronLockReleases]) {
    try { release(); } catch { /* best effort */ }
  }
}

let _scheduler: CronScheduler | null = null;
export function getScheduler(cwd?: string, sessionId?: string): CronScheduler {
  if (!_scheduler) _scheduler = new CronScheduler(cwd || process.cwd(), sessionId);
  return _scheduler;
}

export function resetScheduler(): void {
  if (_scheduler) _scheduler.stopTicker();
  _scheduler = null;
}
