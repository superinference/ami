import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import { tmuxSocketHooks, ensureTmuxIsolationDir, __resetTmuxSocketStateForTest } from '../src/utils/tmux-socket';

afterEach(() => {
  mock.restoreAll();
  __resetTmuxSocketStateForTest();
});

describe('ensureTmuxIsolationDir — shared failing init', () => {
  it('every concurrent caller degrades to null when the shared setup rejects, and a later call retries', async () => {
    mock.method(tmuxSocketHooks, 'probeTmuxAvailable', () => true);
    mock.method(tmuxSocketHooks, 'onDebug', () => {});
    const teardown = mock.method(tmuxSocketHooks, 'registerTeardown', () => {});
    let calls = 0;
    mock.method(tmuxSocketHooks, 'mkdirAsync', async () => { calls++; if (calls === 1) throw new Error('EACCES'); return undefined; });
    const base = '/nonexistent-cov-sz-base';
    const [a, b] = await Promise.all([ensureTmuxIsolationDir(base), ensureTmuxIsolationDir(base)]);
    assert.equal(a, null);
    assert.equal(b, null);
    assert.equal(calls, 1);
    const retry = await ensureTmuxIsolationDir(base);
    assert.equal(typeof retry, 'string');
    assert.equal(calls, 2);
    assert.equal(teardown.mock.callCount(), 1);
  });
});
