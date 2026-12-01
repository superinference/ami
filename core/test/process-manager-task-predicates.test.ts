/**
 * Unit coverage for process-manager task predicates and stall tail prompt detection
 * (extracted from process-manager.ts).
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  isActiveTaskStatus,
  isBackgroundTask,
  TERMINAL_RETENTION_MS,
  STDERR_TAIL_CAP,
  OUTPUT_DELTA_MAX_BYTES,
  MAX_OUTPUT_BYTES,
} from '../src/process-manager-task-predicates';
import { looksLikePrompt } from '../src/process-manager-background-process';

describe('process-manager-task-predicates', () => {
  it('isActiveTaskStatus treats running AND pending as active', () => {
    assert.equal(isActiveTaskStatus('running'), true);
    assert.equal(isActiveTaskStatus('pending'), true);
    assert.equal(isActiveTaskStatus('completed'), false);
    assert.equal(isActiveTaskStatus(undefined), false);
    assert.equal(isActiveTaskStatus('bogus'), false);
  });

  it('isBackgroundTask respects foreground exclusion', () => {
    assert.equal(isBackgroundTask({ status: 'running' }), true);
    assert.equal(isBackgroundTask({ status: 'running', isBackgrounded: false }), false);
    assert.equal(isBackgroundTask({ status: 'completed', isBackgrounded: true }), false);
  });

  it('exposes stable caps and retention constants', () => {
    assert.equal(TERMINAL_RETENTION_MS, 5 * 60_000);
    assert.equal(STDERR_TAIL_CAP, 64 * 1024);
    assert.equal(OUTPUT_DELTA_MAX_BYTES, 4 * 1024);
    assert.equal(MAX_OUTPUT_BYTES, 5 * 1024 * 1024);
  });
});

describe('process-manager-background-process — looksLikePrompt', () => {
  it('matches interactive prompt tails used by the stall watchdog', () => {
    assert.equal(looksLikePrompt('warn\nContinue? '), true);
    assert.equal(looksLikePrompt('log line\n(y/n)'), true);
    assert.equal(looksLikePrompt('Press any key to continue...'), true);
    assert.equal(looksLikePrompt('Do you want to continue? '), true);
    assert.equal(looksLikePrompt('plain log line only'), false);
    assert.equal(looksLikePrompt(''), false);
  });
});