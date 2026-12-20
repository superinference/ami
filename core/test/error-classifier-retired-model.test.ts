import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { classifyError } from '../src/error-classifier';
import { friendlyErrorMessage } from '../src/error-classifier-friendly-error-message';

// Reproducer for demo-canary issues #58/#68: DeepSeek answers a model name it does not serve with a
// 400 that lists the ones it does (text copied from its live API). That used to surface as a raw,
// truncated "HTTP 400: The supported API model names are deepseek-flas…" with no next step.
const DEEPSEEK_400 = 'HTTP 400: The supported API model names are deepseek-flash, deepseek-v4-pro, but you passed deepseek-v3.';

describe('a model the provider does not serve', () => {
  it('is a permanent model error, not retried', () => {
    const c = classifyError(DEEPSEEK_400);
    assert.equal(c.category, 'model_unavailable');
    assert.equal(c.retryable, false);
    assert.equal(c.shouldFallback, true);
  });
  it('tells the user to pick another model and keeps the provider list', () => {
    const msg = friendlyErrorMessage(classifyError(DEEPSEEK_400));
    assert.match(msg, /deepseek-flash, deepseek-v4-pro/);
    assert.match(msg, /\/model/);
  });
  for (const text of [
    'HTTP 400: model gpt-4-0314 has been deprecated and is no longer available',
    'HTTP 404: The model `claude-2.0` was retired on 2026-07-21',
  ]) {
    it(`recognises: ${text}`, () => {
      const c = classifyError(text);
      assert.equal(c.category, 'model_unavailable');
      assert.equal(c.retryable, false);
    });
  }
  it('does not claim unrelated 400s or transient overloads', () => {
    assert.notEqual(classifyError('HTTP 400: invalid JSON in request body').category, 'model_unavailable');
    const overload = classifyError('HTTP 529: the model is overloaded');
    assert.equal(overload.category, 'model_unavailable');
    assert.equal(overload.retryable, true);
  });
});
