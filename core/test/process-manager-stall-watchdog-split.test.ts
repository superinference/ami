import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  buildStallInteractiveHint,
  settlePauseOnEntry,
  setTerminalEvictDeadline,
} from '../src/process-manager-stall-watchdog';
import type { InternalProcess } from '../src/process-manager-killed-task-event';

describe('process-manager-stall-watchdog split', () => {
  it('settlePauseOnEntry accumulates paused wall time', () => {
    const entry = { totalPausedMs: 0, _pausedAt: 1000 } as InternalProcess;
    settlePauseOnEntry(entry, 2500);
    assert.equal(entry.totalPausedMs, 1500);
    assert.equal(entry._pausedAt, undefined);
  });

  it('setTerminalEvictDeadline keys off endTime plus retention', () => {
    const entry = { endTime: 1000 } as InternalProcess;
    setTerminalEvictDeadline(entry, 500);
    assert.equal(entry.evictAfter, 1500);
  });

  it('buildStallInteractiveHint names the background task', () => {
    const hint = buildStallInteractiveHint('npm test');
    assert.match(hint, /npm test/);
    assert.match(hint, /interactive input/);
  });
});