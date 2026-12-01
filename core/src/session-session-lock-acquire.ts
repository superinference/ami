// Split from session.ts (move-only; session lock acquire / check / sweep).

import * as fs from 'fs';
import * as path from 'path';
import { fsHooks, OWNER_ONLY_DIR_MODE, OWNER_ONLY_FILE_MODE } from './utils/fs-atomic';
import { type ProcessIdentity, readProcessStartTimeMsSync, probeProcessIdentitySync, isSafeToSteal, isProvenAlive, mintSpawnToken } from './utils/process-identity';
import { isWSL } from './utils/env';
import {
  LOCK_RETRY_DEFAULT_DELAY_MS,
  LOCK_RETRY_MAX_DELAY_MS,
  SESSION_LOCK_FILE,
  formatSessionLockConflict,
  getProcessCommand,
  isPidAlive,
  isSessionLockingDisabled,
  nextFenceAfter,
  readLockPayload,
  withLockConflictMessage,
} from './session-session-diff-tracker';
import type { SessionLockCheck, SessionLockDeps, SessionLockOptions, SessionLockPayload } from './session-session-diff-tracker';
import { sleepSync } from './session-safe-append-transcript';
import type { LockInfo } from './session-safe-append-transcript';

/** A lock older than this whose holder identity cannot be verified (e.g. a PID
 *  from another host on an NFS/SMB-mounted session dir) is treated as stale, so
 *  cross-host locks self-heal instead of wedging --resume forever. */
export const LOCK_FALLBACK_STALE_MS = 2 * 60 * 60 * 1000; // 2h

const DEFAULT_LOCK_DEPS: SessionLockDeps = {
  isPidAlive,
  getProcessCommand,
  readProcessStartTimeMs: (pid: number) => readProcessStartTimeMsSync(pid),
  now: Date.now,
  isWsl: () => isWSL(),
};

/**
 * Spawn token for THIS process, minted once. Recorded in every lock payload this
 * process writes so a reclaimer that can echo it back (future wiring) can prove
 * reuse; today it rides alongside the start time as secondary identity evidence.
 */
const PROCESS_SPAWN_TOKEN = mintSpawnToken();

/** Is the lock currently held by a live process that is really one of ours?
 *  A dead PID, a sentinel PID, a reused PID now running an unrelated program, or
 *  an old lock we can't verify (NFS/cross-host) are all treated as NOT held. */
function lockHolderActive(
  payload: SessionLockPayload,
  deps: SessionLockDeps,
  staleMs: number = LOCK_FALLBACK_STALE_MS,
): boolean {
  const { pid } = payload;
  // PID-reuse-safe path: a lock written by a reuse-aware build carries identity
  // (a start time — possibly null — and/or a spawn token). For those locks we
  // DO NOT fall back to "steal on mtime-stale"; instead we run the fail-closed
  // four-state probe. Only a PROVABLY-gone owner (pid absent, or a verified
  // identity mismatch from PID reuse) is reclaimable; a verified-live owner, OR
  // an owner we cannot verify (indeterminate), keeps the lock held — so two
  // writers never land on one transcript. This is the deliberate opposite of the
  // legacy steal-on-(pid-dead OR mtime-stale) heuristic below.
  const hasIdentity = payload.processStartTimeMs !== undefined || payload.spawnToken !== undefined;
  if (hasIdentity) {
    if (pid === process.pid) return true;
    const identity: ProcessIdentity = {
      pid,
      processStartTimeMs: payload.processStartTimeMs ?? null,
      spawnToken: payload.spawnToken ?? null,
    };
    const probe = probeProcessIdentitySync(identity, {
      isPidPresent: (p) => deps.isPidAlive(p),
      readProcessStartTimeMs: (p) => deps.readProcessStartTimeMs(p),
    });
    if (isProvenAlive(probe)) return true;
    // `exited` / `identity-mismatch` ⇒ safe to steal ⇒ not held. `indeterminate`
    // ⇒ fail closed ⇒ held (never reclaimed on an unverifiable owner).
    return !isSafeToSteal(probe);
  }
  if (!deps.isPidAlive(pid)) {
    // WSL cross-OS boundary guard: when the session dir is shared with a
    // Windows-native AMI (symlink / AMI_DATA_DIR on /mnt), the holder's PID is a
    // Windows PID that is NOT probeable from WSL and `isPidAlive` reports it dead.
    // Reclaiming on liveness alone would evict a live cross-OS holder, so under
    // WSL we fall through to the time-based fallback: the lock is treated as held
    // until it ages past {@link LOCK_FALLBACK_STALE_MS} (bounded self-heal), never
    // reclaimed purely because an un-probeable PID "looks dead" (parity: the reference's
    // `getPlatform() !== 'wsl'` guard before a stale-session sweep).
    if (deps.isWsl()) return deps.now() - payload.startedAt <= staleMs;
    return false;                                // dead / sentinel → stale
  }
  if (pid === process.pid) return true;          // it's us → held
  const command = deps.getProcessCommand(pid);
  if (command === null) {
    // Can't verify identity — trust the PID check unless the lock is very old
    // (self-heal cross-host / NFS locks whose PID is meaningless locally).
    const age = deps.now() - payload.startedAt;
    return age <= staleMs;
  }
  // Verify the live process looks like ours; otherwise the PID was reused.
  const c = command.toLowerCase();
  const execHint = payload.execPath ? path.basename(payload.execPath).toLowerCase() : '';
  return c.includes('ami') || (!!execHint && c.includes(execHint));
}

function makeLockPayload(deps: SessionLockDeps, runtimeFence = 1): string {
  const payload: SessionLockPayload = {
    pid: process.pid,
    startedAt: deps.now(),
    execPath: process.execPath,
    // Reuse-safe identity: record OUR start time + spawn token so a later
    // reclaimer runs the fail-closed probe instead of the mtime heuristic.
    processStartTimeMs: deps.readProcessStartTimeMs(process.pid),
    spawnToken: PROCESS_SPAWN_TOKEN,
    // Monotonic single-writer fence: 1 for a fresh lock, prior+1 on reclaim.
    runtimeFence,
  };
  return JSON.stringify(payload);
}

// Release handlers for locks held by THIS process, run on graceful exit so a
// lock is freed even if the caller never invokes release() (signal / crash /
// forgotten cleanup). Mirrors the reference's registerCleanup-at-acquire.
const activeLockReleases = new Set<() => void>();

// Zero-syscall ownership map: the lock paths this process currently holds a fresh
// (un-released) handle for. Added when a fresh acquire wins, removed on release —
// so {@link isSessionLockHeldLocally} can answer "do I hold this?" with no disk I/O
// (parity: the reference's `isLockHeldLocally`, used to gate a per-turn release so a
// non-holding turn never touches disk).
const locallyHeldLockPaths = new Set<string>();

/**
 * Zero-syscall check: does THIS process currently believe it holds the session
 * lock for `sessionDir`? True iff a fresh {@link acquireSessionLock} won the lock
 * here and its `release()` has not run yet. No filesystem access — purely the
 * in-process ownership map. Parity: the reference's `isLockHeldLocally()`.
 */
export function isSessionLockHeldLocally(sessionDir: string): boolean {
  return locallyHeldLockPaths.has(path.join(sessionDir, SESSION_LOCK_FILE));
}
let exitHookInstalled = false;
function installExitHook(): void {
  if (exitHookInstalled) return;
  exitHookInstalled = true;
  process.once('exit', releaseAllSessionLocks);
}

/** Release every session lock this process still holds. Registered as the
 *  process-exit cleanup and callable directly (introspection / shutdown). */
export function releaseAllSessionLocks(): void {
  for (const release of [...activeLockReleases]) {
    try { release(); } catch { /* best effort */ }
  }
}

function makeAcquiredHandle(
  lockPath: string,
  onCompromised?: (reason: string) => void,
  runtimeFence?: number,
): { acquired: true; fresh: true; runtimeFence?: number; release: () => void } {
  let released = false;
  const release = (): void => {
    if (released) return;
    released = true;
    activeLockReleases.delete(release);
    locallyHeldLockPaths.delete(lockPath);
    // Ownership-verified release: only unlink the lock if it STILL belongs to us.
    // If another live process judged our lock stale (dead PID / cross-host fallback)
    // and reclaimed it, the file now carries their pid — deleting it would wipe a
    // lock we no longer own (boundary violation). A missing/corrupt lock is a no-op.
    const payload = readLockPayload(lockPath);
    if (payload && payload.pid !== process.pid) {
      // Our held lock was taken over by another process while we ran — surface the
      // compromise so the caller can react (abort the write, warn, re-acquire)
      // instead of silently losing exclusivity (parity: proper-lockfile
      // onCompromised). A throwing callback must never break release().
      if (onCompromised) {
        try { onCompromised(`session lock at ${lockPath} taken over by pid ${payload.pid}`); }
        catch { /* a recovery callback must never break release */ }
      }
      return;
    }
    try { fsHooks.unlinkSync(lockPath); } catch { /* already gone */ }
  };
  activeLockReleases.add(release);
  locallyHeldLockPaths.add(lockPath);
  installExitHook();
  return { acquired: true, fresh: true, runtimeFence, release };
}

export function acquireSessionLock(
  sessionDir: string,
  depsOverride?: Partial<SessionLockDeps>,
  options: SessionLockOptions = {},
): { acquired: boolean; fresh?: boolean; pid?: number; runtimeFence?: number; message?: string; release: () => void } {
  // Force-disabled: report an un-fresh, no-op "acquired" so every caller behaves as
  // if it owns the dir, without ever touching the filesystem (no lock written, no
  // exit hook, no reclaim). `fresh:false` so a fresh-gated side effect does not fire.
  if (isSessionLockingDisabled()) {
    return { acquired: true, fresh: false, pid: process.pid, release: () => {} };
  }
  const deps: SessionLockDeps = { ...DEFAULT_LOCK_DEPS, ...depsOverride };
  const staleMs = options.stale ?? LOCK_FALLBACK_STALE_MS;
  const retries = options.retries !== undefined && options.retries > 0 ? options.retries : 0;
  const baseDelay = options.retryDelayMs !== undefined && options.retryDelayMs >= 0
    ? options.retryDelayMs
    : LOCK_RETRY_DEFAULT_DELAY_MS;
  const lockPath = path.join(sessionDir, SESSION_LOCK_FILE);
  // Create the dir owner-only when absent; do NOT chmod an existing dir here so
  // a deliberately read-only session dir still surfaces the write EACCES (the
  // save() path tightens pre-existing dir perms via secureMkdirSync instead).
  if (!fs.existsSync(sessionDir)) {
    fs.mkdirSync(sessionDir, { recursive: true, mode: OWNER_ONLY_DIR_MODE });
  }

  // A single acquire attempt (with the inner bounded stale-reclaim retry). Returns
  // the final result; `blockedByLiveHolder` tells the outer contended-retry loop
  // whether waiting could help (a live holder may release) vs. giving up now.
  const tryAcquireOnce = (): {
    result: { acquired: boolean; fresh?: boolean; pid?: number; release: () => void };
    blockedByLiveHolder: boolean;
  } => {
    // Bounded: at most one stale-reclaim retry (replaces unbounded self-recursion
    // that a racing writer recreating the lock could blow the stack with).
    // `reclaimFence` starts at 1 (a brand-new lock) and is bumped to prior+1 when
    // we reclaim a stale lock, so the fence advances monotonically on every
    // takeover and a superseded owner's write can be fenced out.
    let reclaimFence = 1;
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        fsHooks.writeFileSync(lockPath, makeLockPayload(deps, reclaimFence), { flag: 'wx', mode: OWNER_ONLY_FILE_MODE });
      } catch (err: any) {
        if (err?.code !== 'EEXIST') throw err;
        const payload = readLockPayload(lockPath);
        // Re-entrant: this process already holds the lock for this dir. Report an
        // acquired, NON-fresh result with a no-op release (the original fresh handle
        // still owns the on-disk lock and is the one that unlinks it) — so a caller
        // can fire an "entered" side effect only on `fresh` and never double-unlink
        // (parity: the reference's AcquireResult `{kind:'acquired',fresh:false}` reentrant).
        if (payload && payload.pid === process.pid) {
          return { result: { acquired: true, fresh: false, pid: payload.pid, release: () => {} }, blockedByLiveHolder: false };
        }
        if (payload && lockHolderActive(payload, deps, staleMs)) {
          return { result: { acquired: false, pid: payload.pid, release: () => {} }, blockedByLiveHolder: true };
        }
        // Stale / corrupt / unreadable → reclaim and retry the exclusive create,
        // advancing the monotonic fence past the reclaimed owner's.
        reclaimFence = nextFenceAfter(payload?.runtimeFence);
        try { fsHooks.unlinkSync(lockPath); } catch { /* raced away */ }
        continue;
      }
      // Verify we actually won the create (a racer may have recreated the lock
      // between our unlink and this wx-write, which would have thrown EEXIST; if
      // instead both reclaimed and one overwrote, re-read confirms ownership).
      const verify = readLockPayload(lockPath);
      if (verify?.pid !== process.pid) {
        return { result: { acquired: false, pid: verify?.pid, release: () => {} }, blockedByLiveHolder: true };
      }
      return { result: makeAcquiredHandle(lockPath, options.onCompromised, verify.runtimeFence), blockedByLiveHolder: false };
    }
    // Lost the recovery race after the bounded retry.
    const payload = readLockPayload(lockPath);
    return { result: { acquired: false, pid: payload?.pid, release: () => {} }, blockedByLiveHolder: true };
  };

  // Outer contended-retry loop: when a LIVE holder blocks us and the caller asked
  // for retries, wait (bounded linear backoff) and re-probe — the holder may have
  // released in the meantime (parity: proper-lockfile LockOptions.retries).
  for (let round = 0; ; round++) {
    const { result, blockedByLiveHolder } = tryAcquireOnce();
    if (result.acquired || !blockedByLiveHolder || round >= retries) {
      return withLockConflictMessage(result, sessionDir);
    }
    sleepSync(Math.min(baseDelay * (round + 1), LOCK_RETRY_MAX_DELAY_MS));
  }
}

export function isSessionLocked(
  sessionDir: string,
  depsOverride?: Partial<SessionLockDeps>,
): boolean {
  if (isSessionLockingDisabled()) return false;
  const deps: SessionLockDeps = { ...DEFAULT_LOCK_DEPS, ...depsOverride };
  const lockPath = path.join(sessionDir, SESSION_LOCK_FILE);
  if (!fs.existsSync(lockPath)) return false;
  const payload = readLockPayload(lockPath);
  if (!payload) return false;
  return lockHolderActive(payload, deps);
}

/**
 * Check the session lock for `sessionDir` WITHOUT acquiring it, yet still perform
 * stale-PID recovery: a lock whose holder is dead / a reused PID / a cross-host
 * lock aged past the fallback window (and a corrupt/unparseable lock) is UNLINKED
 * during the check so a crashed session's lock can't block a pure "may I?" query —
 * but no new lock is created (the caller defers the real acquire). Returns:
 *  - `{kind:'free'}` — no lock, or a stale one that was just recovered;
 *  - `{kind:'held_by_self',pid}` — this process already holds it (zero-syscall
 *    local ownership first, else the on-disk pid matches);
 *  - `{kind:'blocked',pid}` — a live, verified other holder owns it.
 * Parity: the reference's `checkComputerUseLock` (the `defersLockAcquire` contract).
 */
export function checkSessionLock(
  sessionDir: string,
  depsOverride?: Partial<SessionLockDeps>,
  options: Pick<SessionLockOptions, 'stale'> = {},
): SessionLockCheck {
  // Force-disabled: every dir reads as free, so a deferred-acquire caller never
  // treats a live holder as blocking (matches acquireSessionLock's always-succeed).
  if (isSessionLockingDisabled()) return { kind: 'free' };
  const deps: SessionLockDeps = { ...DEFAULT_LOCK_DEPS, ...depsOverride };
  const staleMs = options.stale ?? LOCK_FALLBACK_STALE_MS;
  const lockPath = path.join(sessionDir, SESSION_LOCK_FILE);
  if (!fs.existsSync(lockPath)) return { kind: 'free' };
  const payload = readLockPayload(lockPath);
  if (!payload) {
    // Corrupt/unparseable — can't identify a holder; recover so it can't wedge.
    try { fsHooks.unlinkSync(lockPath); } catch { /* raced away */ }
    return { kind: 'free' };
  }
  if (isSessionLockHeldLocally(sessionDir) || payload.pid === process.pid) {
    return { kind: 'held_by_self', pid: payload.pid };
  }
  if (lockHolderActive(payload, deps, staleMs)) {
    return { kind: 'blocked', pid: payload.pid, message: formatSessionLockConflict(sessionDir, payload.pid) };
  }
  // Stale (dead / reused PID / cross-host-expired) — recover, but do NOT acquire.
  try { fsHooks.unlinkSync(lockPath); } catch { /* raced away */ }
  return { kind: 'free' };
}

/**
 * Diagnostics for the session lock in `sessionDir`: returns a {@link LockInfo}
 * snapshot, or `null` when no lock file exists or it is corrupt/unparseable.
 * Read-only — never acquires, reclaims, or deletes. Parity: the reference's per-lock
 * diagnostics read.
 */
export function getSessionLockInfo(
  sessionDir: string,
  depsOverride?: Partial<SessionLockDeps>,
): LockInfo | null {
  const deps: SessionLockDeps = { ...DEFAULT_LOCK_DEPS, ...depsOverride };
  const lockPath = path.join(sessionDir, SESSION_LOCK_FILE);
  if (!fs.existsSync(lockPath)) return null;
  const payload = readLockPayload(lockPath);
  if (!payload) return null;
  return {
    path: lockPath,
    pid: payload.pid,
    startedAt: payload.startedAt,
    execPath: payload.execPath,
    ageMs: deps.now() - payload.startedAt,
    active: lockHolderActive(payload, deps),
    self: payload.pid === process.pid,
  };
}

/**
 * Bulk lock introspection across several session directories: returns a
 * {@link LockInfo} for every dir that currently holds a (parseable) lock, skipping
 * dirs with no/corrupt lock. Per-dir errors are isolated so one unreadable dir
 * never aborts the sweep. Parity: the reference's `getAllLockInfo` bulk diagnostics.
 */
export function getAllLockInfo(
  sessionDirs: string[],
  depsOverride?: Partial<SessionLockDeps>,
): LockInfo[] {
  const out: LockInfo[] = [];
  for (const dir of sessionDirs) {
    try {
      const info = getSessionLockInfo(dir, depsOverride);
      if (info) out.push(info);
    } catch { /* best effort — skip an unreadable dir */ }
  }
  return out;
}

/**
 * Bulk reclaim stale session locks across a set of session directories, returning
 * the number swept. For each dir's `.session.lock`: a corrupt/unparseable lock,
 * or one whose holder is no longer active ({@link lockHolderActive} — a dead,
 * sentinel, reused, or cross-host-expired PID), is UNLINKED so a crashed/abandoned
 * session can't wedge `--resume` for that directory forever. A lock currently held
 * by THIS process ({@link isSessionLockHeldLocally}) is never swept, and per-dir
 * errors are isolated so one unreadable dir never aborts the sweep.
 *
 * This is the proactive counterpart to the lazy reclaim in {@link acquireSessionLock}
 * (which only reclaims when a NEW acquire hits the same dir): it garbage-collects
 * orphaned locks in dirs that are never re-acquired. Parity: the reference's
 * `cleanupStaleLocks(locksDir)` directory sweep, adapted to AMI's one-lock-per-
 * session-dir model (callers pass {@link SessionManager.listProjectSessionDirs}).
 */
export function cleanupStaleLocks(
  sessionDirs: string[],
  depsOverride?: Partial<SessionLockDeps>,
): number {
  const deps: SessionLockDeps = { ...DEFAULT_LOCK_DEPS, ...depsOverride };
  let cleaned = 0;
  for (const dir of sessionDirs) {
    try {
      const lockPath = path.join(dir, SESSION_LOCK_FILE);
      if (!fs.existsSync(lockPath)) continue;
      // Never sweep a lock this process still owns.
      if (isSessionLockHeldLocally(dir)) continue;
      const payload = readLockPayload(lockPath);
      if (payload && lockHolderActive(payload, deps)) continue; // live, verified holder
      // Corrupt/unparseable OR dead-holder lock → reclaim.
      try {
        fsHooks.unlinkSync(lockPath);
        cleaned++;
      } catch { /* raced away — already gone */ }
    } catch { /* per-dir error isolated — never abort the sweep */ }
  }
  return cleaned;
}
