import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { buildCompletionSummary, procHooks, pmLogHooks } from '../src/process-manager-build-completion-summary';

describe('process-manager summary defaults', () => {
  it('words a failed workflow run without an exit code', () => {
    assert.equal(buildCompletionSummary('failed', null, 'workflow'), 'workflow run failed');
    assert.equal(buildCompletionSummary('failed', 2, 'workflow'), 'workflow run failed (exit code 2)');
  });
  it('default process hooks probe this process with signal 0 only', () => {
    assert.equal(procHooks.isAlive(process.pid), true);
    // Signal 0 checks existence and never delivers a signal.
    assert.doesNotThrow(() => procHooks.kill(process.pid, 0));
  });
  it('the default write-error hook is a no-op', () => {
    const err = Object.assign(new Error('x'), { code: 'EMFILE' });
    assert.equal(pmLogHooks.onWriteError(err, true), undefined);
  });
});
