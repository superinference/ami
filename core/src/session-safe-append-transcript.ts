// Split from session.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import * as path from 'path';
import { atomicWriteFileSync, secureMkdirSync } from './utils/fs-atomic';

/**
 * Upper bound on a session/transcript file we will read back into memory. A
 * corrupt or maliciously huge file must never OOM the process on --resume; a file
 * over this size is treated as unreadable (skipped) rather than loaded. Mirrors
 * the reference's size boundary on session reads.
 */
export const MAX_SESSION_READ_BYTES = 100 * 1024 * 1024; // 100 MiB

import { isValidSessionId } from './session-build-conversation-chain';
import type { SessionLockPayload } from './session-session-diff-tracker';

/** Fail-closed CAS acquisition decision (parity: Orca's evaluateAgentSessionAcquisition). */
export type SessionAcquisitionDecision =
  | { decision: 'granted'; nextFence: number }
  | { decision: 'refused'; reason: 'fenceStale' | 'ownerAlive' | 'ownerUnproven' };

/** Introspection snapshot of one session lock, for diagnostics / a `/doctor`-style
 *  surface. `active` reflects {@link lockHolderActive} (a dead/sentinel/reused/
 *  cross-host-stale holder reads as inactive, i.e. reclaimable). Parity: the reference's
 *  pidLock `LockInfo` + `getAllLockInfo` diagnostics. */
export interface LockInfo {
  /** Absolute path of the lock file. */
  path: string;
  pid: number;
  startedAt: number;
  execPath: string;
  /** Milliseconds since the lock was acquired (by the deps clock). */
  ageMs: number;
  /** True when a live, verified holder currently owns the lock. */
  active: boolean;
  /** True when the lock is held by THIS process. */
  self: boolean;
}

// ---------------------------------------------------------------------------
// Crash-recovery resume pointer — "the process died unclean last run → offer to
// resume". Written on session start, refreshed during a run (an mtime bump), and
// cleared on clean exit. If the process dies hard (crash / kill -9 / terminal
// closed) the pointer survives so the next startup can detect it and offer resume.
// ---------------------------------------------------------------------------

/** Filename of the per-session-store crash-recovery pointer. */
export const RESUME_POINTER_FILE = '.resume-pointer.json';

/** On-disk crash-recovery pointer payload. */
export interface ResumePointer {
  /** The session id to offer resuming. */
  sessionId: string;
  /** The invocation surface that wrote it (e.g. `'cli'`, `'detached'`). */
  surface?: string;
}

export function resumePointerPath(sessionDir: string): string {
  return path.join(sessionDir, RESUME_POINTER_FILE);
}

/**
 * Write (or REFRESH) the crash-recovery resume pointer for a session store. Called
 * on session start and periodically during a run: re-writing with the same
 * sessionId is a cheap no-content-change write whose only job is to bump the file
 * MTIME — the rolling-staleness clock {@link readResumePointer} checks (parity:
 * the reference's writeBridgePointer mtime-refresh idiom). A malformed sessionId is
 * rejected (never persist garbage). Best-effort: a crash-recovery aid must never
 * itself crash the session, so a write failure is swallowed.
 */
export function writeResumePointer(sessionDir: string, pointer: ResumePointer): void {
  if (!isValidSessionId(pointer.sessionId)) return;
  const payload: ResumePointer = {
    sessionId: pointer.sessionId,
    ...(typeof pointer.surface === 'string' && pointer.surface ? { surface: pointer.surface } : {}),
  };
  try {
    secureMkdirSync(sessionDir);
    atomicWriteFileSync(resumePointerPath(sessionDir), JSON.stringify(payload));
  } catch { /* best effort — never crash on a recovery-aid write */ }
}

/**
 * Clear the crash-recovery resume pointer (clean shutdown, or GC of a stale/corrupt
 * pointer during a read). Best-effort — a missing file is a no-op. Parity: the reference's
 * clearBridgePointer on clean exit.
 */
export function clearResumePointer(sessionDir: string): void {
  try { fs.unlinkSync(resumePointerPath(sessionDir)); } catch { /* already gone */ }
}

// ---------------------------------------------------------------------------
// Transcript integrity — JSONL transcript files used by headless / Agent SDK
// sessions.  A crash can truncate the last line; resuming must detect and
// drop the corrupted tail rather than losing the entire file.
// ---------------------------------------------------------------------------

export const TRANSCRIPT_FILE_EXTENSION = '.jsonl';

/** Synchronous bounded sleep (no busy-spin) for the append-lock retry loop. */
export function sleepSync(ms: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

/** A resume pointer older than this (measured by the file MTIME — NOT an embedded
 *  timestamp — so a periodic no-content-change re-write serves as a liveness
 *  refresh) is treated as stale and GC'd on read, so a crash-recovery offer never
 *  keeps re-firing after a session is long abandoned (parity: the reference's bridge
 *  pointer 4h rolling TTL). */
export const RESUME_POINTER_TTL_MS = 4 * 60 * 60 * 1000; // 4h

/**
 * Read the crash-recovery resume pointer for a session store, returning the pointer
 * plus its `ageMs` (ms since last write, derived from the file MTIME — the rolling
 * staleness anchor) or `null`. A missing / unreadable / schema-invalid / STALE
 * (older than {@link RESUME_POINTER_TTL_MS}) pointer yields `null`; an invalid or
 * stale pointer is additionally DELETED on read so a crashed session's offer
 * self-heals and never re-fires forever (parity: the reference's readBridgePointer
 * read-time GC). `now` is injectable for deterministic TTL tests.
 */
export function readResumePointer(
  sessionDir: string,
  now: () => number = Date.now,
): (ResumePointer & { ageMs: number }) | null {
  const file = resumePointerPath(sessionDir);
  let mtimeMs: number;
  let raw: string;
  try {
    // stat for mtime (the staleness anchor) then read; mtime IS returned data, not
    // a TOCTOU guard — a vanished/unreadable file simply yields null below.
    mtimeMs = fs.statSync(file).mtimeMs;
    raw = fs.readFileSync(file, 'utf-8');
  } catch {
    return null; // missing / unreadable
  }
  let parsed: unknown;
  try { parsed = JSON.parse(raw); } catch { parsed = null; }
  const sessionId = (parsed as { sessionId?: unknown } | null)?.sessionId;
  if (typeof sessionId !== 'string' || !isValidSessionId(sessionId)) {
    clearResumePointer(sessionDir); // corrupt / foreign — GC so it can't wedge
    return null;
  }
  const ageMs = Math.max(0, now() - mtimeMs);
  if (ageMs > RESUME_POINTER_TTL_MS) {
    clearResumePointer(sessionDir); // stale — GC and decline the offer
    return null;
  }
  const surface = (parsed as { surface?: unknown }).surface;
  return {
    sessionId,
    ...(typeof surface === 'string' ? { surface } : {}),
    ageMs,
  };
}

