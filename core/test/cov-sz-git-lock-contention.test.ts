import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { gitFailureText, isGitLockContentionFailure, retryOnGitLockContention } from '../src/worktree-manager-parse-pr-reference';

const lockErr = () => Object.assign(new Error('git failed'), { stderr: Buffer.from("fatal: Unable to create '/r/.git/index.lock': File exists.") });

describe('git lock contention helpers', () => {
  it('reads a Buffer stderr and ignores non-string parts', () => {
    assert.match(gitFailureText({ stderr: Buffer.from('boom'), stdout: 7, message: 'm' }), /^boom\nm$/);
    assert.equal(isGitLockContentionFailure(lockErr()), true);
  });

  it('retries once per delay, then surfaces the last failure', () => {
    let calls = 0;
    assert.throws(() => retryOnGitLockContention(() => { calls++; throw lockErr(); }, [0, 0]), /git failed/);
    assert.equal(calls, 3);
  });

  it('returns as soon as an attempt succeeds and never retries a non-lock error', () => {
    let calls = 0;
    assert.equal(retryOnGitLockContention(() => { if (++calls < 2) throw lockErr(); return 'ok'; }, [0, 0]), 'ok');
    assert.equal(calls, 2);
    calls = 0;
    assert.throws(() => retryOnGitLockContention(() => { calls++; throw new Error('other'); }, [0]), /other/);
    assert.equal(calls, 1);
    assert.throws(() => retryOnGitLockContention(() => { throw lockErr(); }, [0], () => true), /aborted/);
  });
});
