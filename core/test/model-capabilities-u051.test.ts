/**
 * U051 — model-capabilities parity additions:
 *  - getContextWindow: exact-match-first + longest-id-first substring resolution
 *    (ref utils/model/modelCapabilities.ts:L53-L83 sortForMatching / exact-before-substring).
 *  - THINKING_LEVEL_DESCRIPTIONS / getThinkingLevelDescription (ref commands/effort/effort.tsx:L173-L176).
 *  - getModelDeprecationWarning + DEPRECATED_MODELS (ref utils/model/deprecation.ts:L28-L101).
 *
 * Run: cd core/core && node --import tsx --test test/model-capabilities-u051.test.ts
 */
import { describe, it, afterEach, before } from 'node:test';
import { replaceInstalledModelFacts } from '../src/model-facts';
import * as assert from 'node:assert/strict';

import {
  getContextWindow,
  registerModelCapabilities,
  clearDynamicCapabilities,
  discoverFromModelList,
  THINKING_LEVELS,
  THINKING_LEVEL_DESCRIPTIONS,
  getThinkingLevelDescription,
  getModelDeprecationWarning,
} from '../src/model-capabilities';

afterEach(() => {
  clearDynamicCapabilities();
  delete process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT;
  delete process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS;
});

describe('getContextWindow — exact id, not a substring (U051)', () => {
  before(() => {
    replaceInstalledModelFacts({
      'claude-opus-4': { contextWindow: 200_000 },
      'gpt-4o': { contextWindow: 128_000 },
      'qwen2.5-7b': { contextWindow: 131_072 },
      'qwen2.5': { contextWindow: 32_768 },
      // discoverFromModelList only overlays ids already in the published catalog.
      'acme-7b': {},
      'acme-7b-turbo-20250101': {},
      'fancy-model-xl': {},
    });
  });

  it('resolves an installed window and the default for an unpublished id', () => {
    assert.equal(getContextWindow('claude-opus-4'), 200_000);
    assert.equal(getContextWindow('gpt-4o'), 128_000);
    assert.equal(getContextWindow('gpt-4o-2024-08-06'), 128_000);
    assert.equal(getContextWindow('unknown-model-xyz'), 128_000);
    assert.equal(getContextWindow('claude-sonnet-4'), 128_000);
  });

  it('prefers an exact id and does not let a shorter key claim a longer one', () => {
    assert.equal(getContextWindow('qwen2.5-7b'), 131_072);
    assert.equal(getContextWindow('qwen2.5'), 32_768);
    assert.equal(getContextWindow('qwen2.5-7b-extra'), 128_000);
  });

  it('resolves a discovered id exactly and not by substring', () => {
    discoverFromModelList([
      { id: 'acme-7b', max_input_tokens: 40000 },
      { id: 'acme-7b-turbo-20250101', max_input_tokens: 90000 },
    ]);
    assert.equal(getContextWindow('acme-7b-turbo-20250101'), 90000);
    assert.equal(getContextWindow('vendor/acme-7b-turbo-20250101'), 90000);
    assert.equal(getContextWindow('vendor/acme-7b-turbo-20250101-preview'), 128_000);
    assert.equal(getContextWindow('acme-7b'), 40000);
  });

  it('honors a registered id that is an exact (case-insensitive) match', () => {
    discoverFromModelList([{ id: 'Fancy-Model-XL', context_length: 262144 }]);
    assert.equal(getContextWindow('fancy-model-xl'), 262144);
    assert.equal(getContextWindow('FANCY-MODEL-XL'), 262144);
  });
});

describe('THINKING_LEVEL_DESCRIPTIONS / getThinkingLevelDescription (U051)', () => {
  it('has a description for every thinking level', () => {
    for (const level of THINKING_LEVELS) {
      const d = THINKING_LEVEL_DESCRIPTIONS[level];
      assert.equal(typeof d, 'string');
      assert.ok(d.length > 0, `level ${level} must have a non-empty description`);
    }
  });

  it('getThinkingLevelDescription returns the description for a valid level', () => {
    assert.equal(getThinkingLevelDescription('max'), THINKING_LEVEL_DESCRIPTIONS.max);
    assert.equal(getThinkingLevelDescription('off'), THINKING_LEVEL_DESCRIPTIONS.off);
  });

  it('getThinkingLevelDescription returns undefined for an unknown level', () => {
    assert.equal(getThinkingLevelDescription('bogus'), undefined);
    assert.equal(getThinkingLevelDescription(''), undefined);
  });
});

describe('getModelDeprecationWarning (U051)', () => {
  it('warns from the published date and successor', () => {
    replaceInstalledModelFacts({
      'claude-3-opus': { deprecationDate: '2026-01-05', successor: 'claude-opus-4-6' },
    });
    const w = getModelDeprecationWarning('claude-3-opus-20240229');
    assert.ok(w);
    assert.match(w!, /retired on 2026-01-05/);
    assert.match(w!, /claude-opus-4-6/);
    assert.match(w!, /firstParty/);
  });

  it('returns null when the catalog has no retirement date', () => {
    assert.equal(getModelDeprecationWarning('claude-opus-4-6'), null);
    assert.equal(getModelDeprecationWarning('gpt-4o'), null);
  });

  it('returns null for an empty / non-string id', () => {
    assert.equal(getModelDeprecationWarning(''), null);
    assert.equal(getModelDeprecationWarning(null), null);
    assert.equal(getModelDeprecationWarning(undefined), null);
    assert.equal(getModelDeprecationWarning(123 as unknown as string), null);
  });
});
