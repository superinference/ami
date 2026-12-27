// A high-confidence match without a description still approves, with an empty reason, on both the pre-prompt grace
// race and the while-open path.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SpeculativeClassifierCache, PendingPromptLatch, type SpeculativeClassifierResult } from '../src/speculative-classifier';

const BARE: SpeculativeClassifierResult = { matches: true, confidence: 'high' };

describe('speculative classifier match without a description', () => {
  it('resolveApproval returns an empty reason', async () => {
    const cache = new SpeculativeClassifierCache({ classifier: async () => BARE });
    cache.prime('ls');
    assert.equal(await cache.resolveApproval('ls', 1000), '');
  });

  it('resolveWhileOpen approves the open prompt with an empty reason', async () => {
    const cache = new SpeculativeClassifierCache({ classifier: async () => BARE });
    cache.prime('ls');
    const latch = new PendingPromptLatch();
    assert.equal(await cache.resolveWhileOpen('ls', latch), '');
  });
});
