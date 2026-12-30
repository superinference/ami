// Split from process-manager.ts (hand extraction; stall watchdog, pause clock, safe I/O, output reads).
import * as child_process from 'child_process';
import * as fs from 'fs';
import { STALL_THRESHOLD_MS } from './process-manager-build-completion-summary';
import {
  looksLikePrompt,
  readOutputFileNoFollow,
  readOutputTailBytes,
  openOutputForRead, secureReadFlags,
} from './process-manager-background-process';
import { fsHooks, pmLogHooks } from './process-manager-build-completion-summary';
import type { InternalProcess } from './process-manager-killed-task-event';

/** Wall-clock ms at which a terminal task may be auto-evicted (endTime + retention). */
export function setTerminalEvictDeadline(entry: InternalProcess, retentionMs: number): void {
  if (entry.endTime !== undefined) entry.evictAfter = entry.endTime + retentionMs;
}

/** Close an open pause window into {@link BackgroundProcess.totalPausedMs}. */
export function settlePauseOnEntry(entry: InternalProcess, now: number = Date.now()): void {
  if (entry._pausedAt === undefined) return;
  entry.totalPausedMs = (entry.totalPausedMs ?? 0) + (now - entry._pausedAt);
  entry._pausedAt = undefined;
}

/**
 * Collapse a KILLED agent's transcript buffer to its final message (memory release).
 * Clears the foreground sync cursor so a later re-foreground starts fresh.
 */
export function releaseKilledAgentTranscript(entry: InternalProcess): void {
  if (entry.messages && entry.messages.length > 1) {
    entry.messages = [entry.messages[entry.messages.length - 1]];
  }
  entry._lastSyncedMessagesLength = undefined;
}

/**
 * Write a chunk to a task-output fd, surviving a transient fs error (retry once).
 * Returns true when the bytes were written, false when dropped.
 */
export function safeWriteTaskOutput(fd: number, buf: Buffer): boolean {
  try {
    fsHooks.writeSync(fd, buf);
    return true;
  } catch (err) {
    const e = err as NodeJS.ErrnoException;
    if (e.code === 'EBADF') return false;
    pmLogHooks.onWriteError(e, true);
    try {
      fsHooks.writeSync(fd, buf);
      return true;
    } catch (err2) {
      pmLogHooks.onWriteError(err2 as NodeJS.ErrnoException, false);
      return false;
    }
  }
}

/** Destroy child stdio streams before kill to avoid EBADF noise on pipe drain. */
export function destroyChildProcessStreams(proc: child_process.ChildProcess): void {
  for (const stream of [proc.stdout, proc.stderr, proc.stdin]) {
    if (stream && !stream.destroyed) {
      try { stream.destroy(); } catch { /* EBADF is expected */ }
    }
  }
}

/** Model-facing hint written into the task output when a stall on a prompt is detected. */
export function buildStallInteractiveHint(description: string): string {
  return (
    `\n[background task "${description}" appears to be waiting for interactive input. ` +
    `The command is likely blocked on an interactive prompt. Kill this task and re-run ` +
    `with piped input (e.g. \`echo y | command\`) or a non-interactive flag if one exists.]\n`
  );
}

export interface StallWatchdogTailRead {
  output: string;
}

export interface StallWatchdogContext {
  taskId: string;
  entry: InternalProcess;
  lastSize: number;
  now: number;
  stallTailBytes: number;
  getCurrentOutputSize: (taskId: string) => number;
  readTailForStallCheck: (taskId: string, maxBytes: number) => StallWatchdogTailRead | null;
  pauseTask: (taskId: string) => boolean;
  resumeTask: (taskId: string) => boolean;
  onStallDetected: (entry: InternalProcess, tail: string) => number;
}

/**
 * One stall-watchdog poll tick for a running background task (extracted from
 * ProcessManager.stallTick). Monitor tasks skip stall detection. Returns the latest
 * observed output size for the next tick.
 */
export function runStallWatchdogTick(ctx: StallWatchdogContext): number {
  const { taskId, entry, lastSize, now, stallTailBytes } = ctx;
  if (entry.status !== 'running') return lastSize;
  if (entry.kind === 'monitor') return lastSize;
  const currentSize = ctx.getCurrentOutputSize(taskId);
  if (currentSize !== lastSize) {
    entry._lastGrowthAt = now;
    if (entry._pausedAt !== undefined) ctx.resumeTask(taskId);
    return currentSize;
  }
  if (entry._lastGrowthAt === undefined) {
    entry._lastGrowthAt = now;
    return currentSize;
  }
  if (now - entry._lastGrowthAt < STALL_THRESHOLD_MS) return currentSize;
  if (!entry._stallNotified) {
    const result = ctx.readTailForStallCheck(taskId, stallTailBytes);
    if (result && looksLikePrompt(result.output)) {
      entry._stallNotified = true;
      ctx.pauseTask(taskId);
      return ctx.onStallDetected(entry, result.output);
    }
  }
  return currentSize;
}

export interface FileModeCapCheckInput {
  status: string;
  fileMode?: boolean;
  maxOutputBytes?: number;
  outputFd: number | null;
}

/**
 * Whether a FILE MODE task's on-disk output has reached its byte cap (runaway watchdog).
 * Does not kill — the caller invokes kill after writing the diagnostic.
 */
export function fileModeOutputExceedsCap(
  input: FileModeCapCheckInput,
  observedSize: number,
  managerCap: number,
): boolean {
  if (input.status !== 'running' || !input.fileMode) return false;
  const cap = input.maxOutputBytes ?? managerCap;
  return observedSize >= cap;
}

export type StallNotifyPayload = {
  taskId: string;
  description: string;
  outputPath: string;
  tail: string;
};

/** Apply attention + hint side effects when a stall is confirmed (parity stall notify). */
export function applyStallAttentionState(
  entry: InternalProcess,
  tail: string,
  writeHint: (fd: number, hint: Buffer) => boolean,
): StallNotifyPayload {
  entry.attentionState = 'needs_input';
  const hint = buildStallInteractiveHint(entry.description);
  if (entry.outputFd !== null) {
    writeHint(entry.outputFd, Buffer.from(hint));
  }
  return {
    taskId: entry.taskId,
    description: entry.description,
    outputPath: entry.outputPath,
    tail,
  };
}

export interface TaskOutputReadResult {
  output: string;
  bytesTotal?: number;
  bytesOmitted?: number;
  totalLinesEstimate?: number;
  readErrorOutput?: string;
}

export interface TaskOutputReadInput {
  outputPath: string;
  registeredAgent?: boolean;
  tailLines: number;
  filter?: string | RegExp;
  maxReadBytes?: number;
}

/**
 * Read and shape a task's on-disk output (filter, tail lines, byte-bounded tail read).
 * Extracted from ProcessManager.getOutput — errno diagnostics are returned via
 * readErrorOutput when the read fails for a tracked bash output file.
 */
export function readFormattedTaskOutput(input: TaskOutputReadInput): TaskOutputReadResult {
  let re: RegExp | undefined;
  if (input.filter !== undefined) {
    try {
      re = input.filter instanceof RegExp ? input.filter : new RegExp(input.filter);
    } catch {
      re = /(?!)/;
    }
  }

  let output = '';
  let bytesTotal: number | undefined;
  let bytesOmitted: number | undefined;
  let totalLinesEstimate: number | undefined;
  let readErrorOutput: string | undefined;

  try {
    let content: string;
    let sampleBytesRead = 0;
    if (input.maxReadBytes !== undefined && Number.isFinite(input.maxReadBytes) && input.maxReadBytes > 0) {
      const read = readOutputTailBytes(input.outputPath, Math.floor(input.maxReadBytes));
      content = read.content;
      bytesTotal = read.bytesTotal;
      bytesOmitted = read.bytesOmitted;
      sampleBytesRead = read.bytesRead;
    } else {
      content = readOutputFileNoFollow(input.outputPath);
      bytesTotal = Buffer.byteLength(content, 'utf-8');
      bytesOmitted = 0;
    }
    const allLines = content.split('\n');
    const sampleLines = content === '' ? 0 : allLines.length;
    totalLinesEstimate = bytesOmitted > 0 && sampleBytesRead > 0
      ? Math.round((bytesTotal / sampleBytesRead) * sampleLines)
      : sampleLines;
    let lines = allLines;
    if (re) {
      lines = lines.filter((line) => re!.test(line));
    }
    if (input.tailLines > 0) {
      output = lines.slice(-input.tailLines).join('\n');
    } else {
      output = re ? lines.join('\n') : content;
    }
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    const notYetCreated = (!!input.registeredAgent || !input.outputPath) && code === 'ENOENT';
    if (input.outputPath && !notYetCreated) {
      readErrorOutput = `<task output unavailable: ${input.outputPath} could not be read (${code ?? 'unknown'})>`;
    }
  }

  return { output: readErrorOutput ?? output, bytesTotal, bytesOmitted, totalLinesEstimate, readErrorOutput };
}

export interface IncrementalOutputTail {
  output: string;
  offset: number;
  reset: boolean;
  bytesOmitted?: number;
}

/** Incremental tail read for background output deltas (extracted from getOutputTail). */
export function readIncrementalTaskOutputTail(
  outputPath: string,
  fromOffset = 0,
  maxBytes?: number,
): IncrementalOutputTail {
  try {
    const size = fs.statSync(outputPath).size;
    let start = fromOffset;
    let reset = false;
    if (fromOffset < 0 || fromOffset > size) {
      start = 0;
      reset = true;
    }
    if (start >= size) {
      return { output: '', offset: size, reset };
    }
    let readStart = start;
    let bytesOmitted = 0;
    if (maxBytes !== undefined && maxBytes > 0 && size - start > maxBytes) {
      readStart = size - maxBytes;
      bytesOmitted = readStart - start;
    }
    const fd = openOutputForRead(outputPath);
    let output = '';
    try {
      const length = size - readStart;
      const buf = Buffer.allocUnsafe(length);
      const bytesRead = fs.readSync(fd, buf, 0, length, readStart);
      output = buf.subarray(0, bytesRead).toString('utf-8');
    } finally {
      fs.closeSync(fd);
    }
    return maxBytes === undefined
      ? { output, offset: size, reset }
      : { output, offset: size, reset, bytesOmitted };
  } catch {
    return { output: '', offset: 0, reset: false };
  }
}

/**
 * Trim an over-cap UTF-8 output delta string to at most maxBytes (defensive residual trim).
 * Returns trimmed output and additional bytes counted as omitted.
 */
export function trimOutputDeltaUtf8(output: string, maxBytes: number): { output: string; extraOmitted: number } {
  const buf = Buffer.from(output, 'utf-8');
  if (buf.length <= maxBytes) return { output, extraOmitted: 0 };
  const sliced = buf.subarray(buf.length - maxBytes);
  const trimmed = sliced.toString('utf-8');
  return { output: trimmed, extraOmitted: buf.length - Buffer.byteLength(trimmed, 'utf-8') };
}

export interface ProgressCountState {
  toolCount?: number;
  tokenCount?: number;
  _lastReportedToolCount?: number;
  _lastReportedTokenCount?: number;
  _progressBaselined?: boolean;
}

export interface ProgressDeltaResult {
  toolCountDelta: number;
  tokenCountDelta: number;
  firstReport: boolean;
}

/** Latching progress delta for a background agent (extracted from reportProgressDelta). */
export function latchProgressDelta(state: ProgressCountState): ProgressDeltaResult {
  const curTool = state.toolCount ?? 0;
  const curTok = state.tokenCount ?? 0;
  const firstReport = state._progressBaselined !== true;
  const prevTool = state._lastReportedToolCount ?? 0;
  const prevTok = state._lastReportedTokenCount ?? 0;
  state._lastReportedToolCount = curTool;
  state._lastReportedTokenCount = curTok;
  state._progressBaselined = true;
  return {
    toolCountDelta: firstReport ? 0 : Math.max(0, curTool - prevTool),
    tokenCountDelta: firstReport ? 0 : Math.max(0, curTok - prevTok),
    firstReport,
  };
}