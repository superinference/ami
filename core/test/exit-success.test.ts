/**
 * isSuccessfulExit is the one rule for whether a run succeeded: it completed, or
 * the stop policy ended it because it is confident the task is done.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { isSuccessfulExit, EXIT_REASONS } from '../src/types';

describe('isSuccessfulExit', () => {
  it('counts a completed run', () => {
    assert.equal(isSuccessfulExit({ exitReason: 'completed' }), true);
  });

  it('counts a confident policy stop', () => {
    assert.equal(isSuccessfulExit({ exitReason: 'superinference_stop', stopReason: 'confidence' }), true);
  });

  it('does not count a policy stop for budget or diminishing returns, or one with no reason', () => {
    for (const stopReason of ['budget', 'diminishing_returns', undefined]) {
      assert.equal(isSuccessfulExit({ exitReason: 'superinference_stop', stopReason }), false, String(stopReason));
    }
  });

  it('does not count any other exit reason, whatever the stop reason', () => {
    for (const exitReason of EXIT_REASONS.filter((r) => r !== 'completed' && r !== 'superinference_stop')) {
      assert.equal(isSuccessfulExit({ exitReason, stopReason: 'confidence' }), false, exitReason);
    }
    assert.equal(isSuccessfulExit({}), false);
  });
});
