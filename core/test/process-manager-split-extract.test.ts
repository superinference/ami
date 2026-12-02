/**
 * Behavioral gate for process-manager.ts hand-extraction (stall watchdog + output reads).
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { STALL_THRESHOLD_MS } from '../src/process-manager-build-completion-summary';
import {
  applyStallAttentionState,
  buildStallInteractiveHint,
  fileModeOutputExceedsCap,
  latchProgressDelta,
  readFormattedTaskOutput,
  readIncrementalTaskOutputTail,
  releaseKilledAgentTranscript,
  runStallWatchdogTick,
  setTerminalEvictDeadline,
  settlePauseOnEntry,
  trimOutputDeltaUtf8,
} from '../src/process-manager-stall-watchdog';
import type { InternalProcess } from '../src/process-manager-killed-task-event';

function stubEntry(overrides: Partial<InternalProcess> = {}): InternalProcess {
  return {
    taskId: 'bg-test',
    pid: 1,
    command: 'echo',
    description: 'echo',
    status: 'running',
    kind: 'bash',
    exitCode: null,
    outputPath: '',
    startTime: Date.now(),
    proc: { pid: 1, kill: () => {} } as InternalProcess['proc'],
    outputFd: null,
    bytesWritten: 0,
    ...overrides,
  };
}

describe('process-manager split — stall watchdog', () => {
  it('runStallWatchdogTick skips monitor tasks', () => {
    const entry = stubEntry({ kind: 'monitor' });
    const out = runStallWatchdogTick({
      taskId: entry.taskId,
      entry,
      lastSize: 0,
      now: 0,
      stallTailBytes: 1024,
      getCurrentOutputSize: () => 99,
      readTailForStallCheck: () => null,
      pauseTask: () => true,
      resumeTask: () => true,
      onStallDetected: () => 0,
    });
    assert.equal(out, 0);
  });

  it('runStallWatchdogTick detects stall after threshold and invokes onStallDetected', () => {
    const entry = stubEntry({ _lastGrowthAt: 0 });
    const now = STALL_THRESHOLD_MS + 1;
    let stalled = false;
    runStallWatchdogTick({
      taskId: entry.taskId,
      entry,
      lastSize: 5,
      now,
      stallTailBytes: 64,
      getCurrentOutputSize: () => 5,
      readTailForStallCheck: () => ({ output: 'Continue? (y/n)' }),
      pauseTask: () => true,
      resumeTask: () => true,
      onStallDetected: () => { stalled = true; return 8; },
    });
    assert.equal(stalled, true);
    assert.equal(entry._stallNotified, true);
  });

  it('buildStallInteractiveHint includes the task description', () => {
    assert.match(buildStallInteractiveHint('my-task'), /my-task/);
  });

  it('applyStallAttentionState sets needs_input', () => {
    const entry = stubEntry();
    const payload = applyStallAttentionState(entry, 'Password:', () => true);
    assert.equal(entry.attentionState, 'needs_input');
    assert.equal(payload.tail, 'Password:');
  });
});

describe('process-manager split — pause and eviction helpers', () => {
  it('settlePauseOnEntry folds pause time into totalPausedMs', () => {
    const entry = stubEntry({ _pausedAt: 1000, totalPausedMs: 0 });
    settlePauseOnEntry(entry, 2500);
    assert.equal(entry._pausedAt, undefined);
    assert.equal(entry.totalPausedMs, 1500);
  });

  it('setTerminalEvictDeadline sets evictAfter from endTime', () => {
    const entry = stubEntry({ endTime: 1000 });
    setTerminalEvictDeadline(entry, 500);
    assert.equal(entry.evictAfter, 1500);
  });

  it('releaseKilledAgentTranscript keeps only the final message', () => {
    const entry = stubEntry({
      messages: [{ role: 'user', content: 'a' }, { role: 'assistant', content: 'b' }],
    });
    releaseKilledAgentTranscript(entry);
    assert.equal(entry.messages?.length, 1);
    assert.equal(entry.messages?.[0].content, 'b');
  });
});

describe('process-manager split — output reads and deltas', () => {
  it('readFormattedTaskOutput tails lines and filters', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-pm-split-'));
    const file = path.join(tmp, 'out.log');
    try {
      fs.writeFileSync(file, 'line1\nwarn\nline2\n');
      const read = readFormattedTaskOutput({ outputPath: file, tailLines: 1, filter: /warn/ });
      assert.equal(read.output, 'warn');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('readIncrementalTaskOutputTail reads only appended bytes', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-pm-split-'));
    const file = path.join(tmp, 'out.log');
    try {
      fs.writeFileSync(file, 'abc');
      const first = readIncrementalTaskOutputTail(file, 0);
      assert.equal(first.output, 'abc');
      fs.appendFileSync(file, 'def');
      const second = readIncrementalTaskOutputTail(file, first.offset);
      assert.equal(second.output, 'def');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('latchProgressDelta reports growth on second call', () => {
    const state = { toolCount: 2, tokenCount: 10 };
    assert.deepEqual(latchProgressDelta(state), { toolCountDelta: 0, tokenCountDelta: 0, firstReport: true });
    state.toolCount = 5;
    const second = latchProgressDelta(state);
    assert.equal(second.firstReport, false);
    assert.equal(second.toolCountDelta, 3);
  });

  it('trimOutputDeltaUtf8 caps over-large UTF-8 strings', () => {
    const big = 'x'.repeat(20);
    const trimmed = trimOutputDeltaUtf8(big, 8);
    assert.ok(Buffer.byteLength(trimmed.output, 'utf-8') <= 8);
    assert.ok(trimmed.extraOmitted >= 0);
  });

  it('fileModeOutputExceedsCap is false for pipe mode', () => {
    assert.equal(fileModeOutputExceedsCap(
      { status: 'running', fileMode: false, outputFd: 1 },
      999,
      100,
    ), false);
  });
});