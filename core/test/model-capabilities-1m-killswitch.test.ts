import { describe, it, afterEach, before } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  is1mContextDisabled,
  supportsOneMillionContextBeta,
  getContextWindow,
} from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';

describe('1M-context kill-switch', () => {
  before(() => {
    replaceInstalledModelFacts({ 'claude-sonnet-4-6': { contextWindow: 1_000_000 } });
  });
  afterEach(() => { delete process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT; });

  it('is off by default and follows the published window', () => {
    assert.equal(is1mContextDisabled(), false);
    assert.equal(supportsOneMillionContextBeta('claude-sonnet-4-6'), true);
    assert.equal(getContextWindow('claude-sonnet-4-6'), 1_000_000);
    assert.equal(supportsOneMillionContextBeta('claude-sonnet-4'), false);
  });

  for (const val of ['1', 'true', 'yes', 'TRUE']) {
    it(`honors SUPERINFERENCE_DISABLE_1M_CONTEXT=${val}`, () => {
      process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT = val;
      assert.equal(is1mContextDisabled(), true);
      assert.equal(supportsOneMillionContextBeta('claude-sonnet-4-6'), false);
      assert.equal(getContextWindow('claude-sonnet-4-6'), 1_000_000);
    });
  }

  it('does not invent a window from a [1m] marker when the switch is on', () => {
    process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT = '1';
    assert.equal(getContextWindow('claude-sonnet-4[1m]'), 128_000);
    assert.equal(supportsOneMillionContextBeta('claude-sonnet-4-6'), false);
  });

  it('treats an empty / falsey value as not-disabled', () => {
    process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT = '0';
    assert.equal(is1mContextDisabled(), false);
    process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT = '';
    assert.equal(is1mContextDisabled(), false);
  });
});
