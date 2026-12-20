/**
 * Runtime hang detector — PURE building block (core layer).
 *
 * A heartbeat/tick state machine that tells you WHERE the single engine thread
 * wedged. The engine loop records a heartbeat on every iteration; an independent
 * timer calls {@link HangWatchdogDetectionLoop.tick} on a fixed cadence. When
 * heartbeats go silent while ticks keep arriving, the loop reports a STALL (a
 * recoverable beachball) and, past the hang timeout, escalates to a HANG.
 *
 * The hard part this solves is telling a genuine stall apart from the MACHINE's
 * own silence (laptop suspend / process suspension / timer starvation): when the
 * watchdog's OWN ticks were overdue by more than {@link sleepGapMs}, the silence
 * belongs to the machine, not to the engine, so the wait is restarted rather than
 * reported as a hang. This mirrors the reference watchdog subsystem one-to-one.
 *
 * This module is pure (no timers, no I/O, no process access); the clock is
 * injected via `now`. The wiring that drives it from a real timer and captures
 * stack evidence to disk lives in `common/src/hang-watchdog.ts`. Per the layer
 * rules, core NEVER imports from common/.
 */

/** The two escalation tiers an unresponsive episode can reach. */
export const HANG_TIERS = ['stall', 'hang'] as const;
export type HangTier = (typeof HANG_TIERS)[number];

export type HangWatchdogDetectionLoopConfig = {
  /** Silence beyond this (and ticks still arriving) is a HANG. */
  timeoutMs: number;
  /** The cadence the external timer calls {@link HangWatchdogDetectionLoop.tick}. */
  checkIntervalMs: number;
  /**
   * Earlier tier for beachballs that recover before `timeoutMs`; omit to detect
   * hangs only. Ignored when `>= timeoutMs` (a stall can never outlast a hang).
   */
  stallMs?: number;
  /** Injected monotonic-ish clock in ms. */
  now: () => number;
  /** A full hang was detected after `unresponsiveMs` of heartbeat silence. */
  onHangDetected: (unresponsiveMs: number) => void;
  /**
   * A stall was detected. Return `false` when the silence was the machine's (a
   * suspend, e.g. detected via wall-clock drift) — that restarts the stall clock
   * rather than letting the episode escalate into a hang.
   */
  onStallDetected?: (unresponsiveMs: number) => boolean;
  /** Heartbeats resumed after a detected stall or hang — the thread stalled, not deadlocked. */
  onHangResolved: (unresponsiveMs: number) => void;
  /** Heartbeats resumed after a stall no tick saw; its evidence can only be gathered afterwards. */
  onStallMissed?: (unresponsiveMs: number, startedAt: number) => void;
  /** A sleep interrupted a detected stall; its silence after this point belongs to the machine. */
  onStallEndedBySleep?: () => void;
  /** The watchdog's own timer was starved for `gapMs` (suspend / GC / overload). */
  onWatchdogGap?: (gapMs: number, startedAt: number) => void;
};

export type HangWatchdogDetectionLoop = {
  /** Call from the engine loop each iteration to prove liveness. */
  recordHeartbeat: () => void;
  /** Call from the independent timer on the configured cadence. */
  tick: () => void;
};

