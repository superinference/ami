/**
 * U065 — provider-aware model deprecation parity additions:
 *  - DEPRECATED_MODELS now carries PER-HOSTING-CLASS retirement dates and
 *    getModelDeprecationWarning resolves the date for the active provider.
 *    Ref utils/model/deprecation.ts:L21-L101 (provider-keyed retirementDates).
 *  - toApiProviderClass maps an AMI provider id to firstParty/bedrock/vertex/
 *    foundry. Ref utils/model/providers.ts (APIProvider union).
 *
 * Run: cd core/core && node --import tsx --test test/model-capabilities-u065.test.ts
 */
import { describe, it, before } from 'node:test';
import * as assert from 'node:assert/strict';

import {
  getModelDeprecationWarning,
  toApiProviderClass,
} from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';

describe('toApiProviderClass (U065)', () => {
  it('maps bedrock / vertex / foundry providers', () => {
    assert.equal(toApiProviderClass('amazon-bedrock'), 'bedrock');
    assert.equal(toApiProviderClass('anthropic-vertex'), 'vertex');
    assert.equal(toApiProviderClass('google-vertex'), 'vertex');
    assert.equal(toApiProviderClass('azure-openai'), 'foundry');
  });

  it('defaults anything else (incl. undefined/null) to firstParty', () => {
    assert.equal(toApiProviderClass('anthropic'), 'firstParty');
    assert.equal(toApiProviderClass('openrouter'), 'firstParty');
    assert.equal(toApiProviderClass(undefined), 'firstParty');
    assert.equal(toApiProviderClass(null), 'firstParty');
  });
});

describe('getModelDeprecationWarning — catalog date (U065)', () => {
  before(() => {
    replaceInstalledModelFacts({
      'claude-3-7-sonnet': { deprecationDate: '2026-02-19', successor: 'claude-sonnet-4-6' },
    });
  });

  it('uses the published date and names the hosting class', () => {
    const w = getModelDeprecationWarning('claude-3-7-sonnet');
    assert.match(w ?? '', /2026-02-19/);
    assert.match(w ?? '', /firstParty/);
    assert.match(w ?? '', /claude-sonnet-4-6/);
  });

  it('names the host from the provider but does not invent a per-host date', () => {
    assert.match(getModelDeprecationWarning('claude-3-7-sonnet', 'amazon-bedrock') ?? '', /bedrock/);
    assert.match(getModelDeprecationWarning('claude-3-7-sonnet', 'amazon-bedrock') ?? '', /2026-02-19/);
    assert.match(getModelDeprecationWarning('claude-3-7-sonnet', 'anthropic-vertex') ?? '', /vertex/);
  });

  it('returns null when the row has no retirement date', () => {
    assert.equal(getModelDeprecationWarning('claude-3-5-haiku', 'anthropic'), null);
  });

  it('returns null for current models and empty/non-string ids', () => {
    assert.equal(getModelDeprecationWarning('claude-opus-4-6', 'anthropic'), null);
    assert.equal(getModelDeprecationWarning('', 'anthropic'), null);
    assert.equal(getModelDeprecationWarning(null), null);
    assert.equal(getModelDeprecationWarning(undefined), null);
  });
});
