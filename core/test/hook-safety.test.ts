import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { MAX_HOOK_TIMEOUT_MS, validateHookTimeout } from '../src/hooks';

describe('Hook safety constants', () => {
  it('MAX_HOOK_TIMEOUT_MS is 600000 (10 min — the reference parity)', () => {
    assert.equal(MAX_HOOK_TIMEOUT_MS, 600_000);
  });

    });

describe('validateHookTimeout', () => {
  it('clamps low values to 100', () => {
    assert.equal(validateHookTimeout(0), 100);
    assert.equal(validateHookTimeout(50), 100);
    assert.equal(validateHookTimeout(-1), 100);
  });

  it('clamps high values to MAX_HOOK_TIMEOUT_MS', () => {
    assert.equal(validateHookTimeout(700_000), MAX_HOOK_TIMEOUT_MS);
    assert.equal(validateHookTimeout(9_999_999), MAX_HOOK_TIMEOUT_MS);
    assert.equal(validateHookTimeout(60_000), 60_000); // 60s is now under the 10-min ceiling
  });

  it('passes valid values through', () => {
    assert.equal(validateHookTimeout(100), 100);
    assert.equal(validateHookTimeout(5000), 5000);
    assert.equal(validateHookTimeout(MAX_HOOK_TIMEOUT_MS), MAX_HOOK_TIMEOUT_MS);
    assert.equal(validateHookTimeout(10_000), 10_000);
  });
});
