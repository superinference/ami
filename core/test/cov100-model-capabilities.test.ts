import { describe, it, after, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  getContextWindow,
  discoverFromModelList,
  getModelCapabilities,
  isReasoningModel,
  requiresResponsesAPI,
  clearDynamicCapabilities,
  DEFAULT_CONTEXT_WINDOW,
} from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';

// These tests target the specific branch arms that the existing model-*
// test files leave uncovered (branch% 97.78). Each asserts the REAL behaviour
// of the uncovered path, not merely that the function can be called.

describe('getContextWindow: a 1M marker does not invent a window', () => {
  it('keeps the default for an unknown model with a -1m suffix', () => {
    assert.equal(getContextWindow('zzz-custom-1m'), DEFAULT_CONTEXT_WINDOW);
  });

  it('strips a [1m] marker and still uses the default when unpublished', () => {
    assert.equal(getContextWindow('wholly-unknown[1m]'), DEFAULT_CONTEXT_WINDOW);
  });

  it('still returns the default for an unknown model without the marker', () => {
    // Sanity contrast: same no-table-match path, marker absent -> default.
    assert.equal(getContextWindow('zzz-custom-xyz'), DEFAULT_CONTEXT_WINDOW);
  });
});

describe('parseGptMajorVersion via discoverFromModelList', () => {
  // parseGptMajorVersion is internal; it is reached through
  // discoverFromModelList -> classifyOpenAIModel. The existing tests only hit
  // the "digitEnd !== -1" arm (e.g. "gpt-5.6" splits at the dot). These cover
  // the two untouched arms.
  beforeEach(() => {
    clearDynamicCapabilities();
    replaceInstalledModelFacts({ 'gpt-7': {}, 'gpt-oss': {} });
  });
  after(() => clearDynamicCapabilities());

  it('ignores live /models ids that are not in the published catalog', () => {
    const result = discoverFromModelList([{ id: 'gpt-not-in-catalog' }]);
    assert.ok(!result.registered.includes('gpt-not-in-catalog'));
    assert.equal(getModelCapabilities('gpt-not-in-catalog'), null);
    assert.equal(isReasoningModel('gpt-not-in-catalog'), false);
  });

  it('does not invent reasoning for a catalog id seen only in /models', () => {
    const result = discoverFromModelList([{ id: 'gpt-7' }]);
    assert.ok(result.registered.includes('gpt-7'));
    assert.equal(getModelCapabilities('gpt-7'), null);
    assert.equal(isReasoningModel('gpt-7'), false);
  });

  it('non-digit-first gpt id (empty majorStr) classifies as null', () => {
    // afterPrefix "oss" starts with a non-digit -> digitEnd === 0 ->
    // majorStr === "" -> the `if (!majorStr) return null;` arm fires, so the
    // model is registered with a null capability set.
    const result = discoverFromModelList([{ id: 'gpt-oss' }]);
    assert.ok(result.registered.includes('gpt-oss'));
    // Registered explicitly as null (distinct from "never seen").
    assert.equal(getModelCapabilities('gpt-oss'), null);
    assert.equal(isReasoningModel('gpt-oss'), false);
  });
});

describe('requiresResponsesAPI: gpt id without a leading version number', () => {
  // Covers the `if (!versionMatch) return false;` arm (line 381): the id is a
  // gpt-* model but the text after "gpt-" does not start with digits, so no
  // version can be parsed and the model does not require /v1/responses.
  it('returns false when no version number follows the gpt- prefix', () => {
    assert.equal(requiresResponsesAPI('gpt-oss'), false);
  });

  it('does not require the responses API from a version number alone', () => {
    assert.equal(requiresResponsesAPI('gpt-5.6-luna'), false);
  });

  it('contrast: a < 5.6 version does not require the responses API', () => {
    assert.equal(requiresResponsesAPI('gpt-4.1'), false);
  });
});

describe('getModelCapabilities: non-string input guard', () => {
  // Covers `if (typeof modelId !== 'string') return null;` (line 410). Callers
  // can pass runtime values that are not strings; the guard must return null
  // rather than throw on .toLowerCase().
  it('returns null for a numeric model id', () => {
    assert.equal(getModelCapabilities(123 as unknown as string), null);
  });

  it('returns null for undefined', () => {
    assert.equal(getModelCapabilities(undefined as unknown as string), null);
  });

  it('isReasoningModel is false for a non-string id', () => {
    assert.equal(isReasoningModel({} as unknown as string), false);
  });
});
