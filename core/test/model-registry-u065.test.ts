/**
 * U065 — model-registry human-readable metadata parity additions:
 *  - getModelDisplayName: friendly display name for a model id + raw-id fallback
 *    (marketing label for a raw id). Ref utils/model/model.ts:L344-L415,
 *    utils/model/modelOptions.ts:L431-L459.
 *  - getModelDescription: per-model picker description. Ref
 *    utils/model/modelOptions.ts:L96-L209, utils/model/antModels.ts:L4-L16.
 *  - getModelMetadata: combined { displayName, description } option annotation.
 *    Ref components/ModelPicker.tsx:L88-L124.
 *
 * Run: cd core/core && node --import tsx --test test/model-registry-u065.test.ts
 */
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';

import {
  getModelDisplayName,
  getModelDescription,
  getModelMetadata,
} from '../src/model-registry';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { replaceModelDisplayWords } from '../src/model-display-patterns';

// Rows owned by this test: display names and descriptions come from the catalog, so the
// assertions follow the rows, not any published model.
const ROWS = {
  'zeta-pro-4-6': { inputPerMillion: 5, outputPerMillion: 25, contextWindow: 1_000_000, capabilities: { reasoning: true } },
  'zeta-pro-4-5-20251022': { inputPerMillion: 3, outputPerMillion: 15, contextWindow: 200_000 },
  'gpt-9o': { inputPerMillion: 2.5, outputPerMillion: 10, contextWindow: 128_000 },
  'gpt-9o-mini': { inputPerMillion: 0.15, outputPerMillion: 0.6, contextWindow: 128_000 },
  'zeta-3-7-lite': {},
};
before(() => { replaceInstalledModelFacts(ROWS as never); replaceModelDisplayWords({ gpt: 'GPT-' }); });
after(() => { replaceInstalledModelFacts({}); replaceModelDisplayWords({}); });

describe('getModelDisplayName — names from the catalog', () => {
  it('names a listed model from its id: words capitalised, number runs joined by dots', () => {
    assert.equal(getModelDisplayName('zeta-pro-4-6'), 'Zeta Pro 4.6');
    assert.equal(getModelDisplayName('zeta-3-7-lite'), 'Zeta 3.7 Lite');
  });

  it('dated, host-prefixed and dotted spellings name the same row', () => {
    assert.equal(getModelDisplayName('zeta-pro-4-5-20251022'), 'Zeta Pro 4.5');
    assert.equal(getModelDisplayName('openrouter/somehost/zeta-pro-4.6'), 'Zeta Pro 4.6');
  });

  it('appends the 1M-context suffix label', () => {
    assert.equal(getModelDisplayName('zeta-pro-4-6[1m]'), 'Zeta Pro 4.6 (1M context)');
  });

  it('spells words as the catalog data says (a trailing dash joins the next word)', () => {
    assert.equal(getModelDisplayName('gpt-9o'), 'GPT-9o');
    assert.equal(getModelDisplayName('gpt-9o-mini'), 'GPT-9o Mini');
  });

  it('falls back to the raw id for unknown/custom models', () => {
    assert.equal(getModelDisplayName('my-private-finetune-v2'), 'my-private-finetune-v2');
    assert.equal(getModelDisplayName('  spaced-model  '), 'spaced-model');
  });

  it('returns an empty string for an empty/whitespace id', () => {
    assert.equal(getModelDisplayName(''), '');
    assert.equal(getModelDisplayName('   '), '');
  });
});

describe('getModelDescription — catalog facts', () => {
  it('states price, context and reasoning for a listed model', () => {
    assert.equal(getModelDescription('zeta-pro-4-6'), '$5 / $25 per M tokens · 1M context · reasoning');
    assert.equal(getModelDescription('gpt-9o-mini'), '$0.15 / $0.60 per M tokens · 128K context');
  });

  it('a listed row with no facts has no description; an unlisted model none either', () => {
    assert.equal(getModelDescription('zeta-3-7-lite'), undefined);
    assert.equal(getModelDescription('my-private-finetune-v2'), undefined);
    assert.equal(getModelDescription(''), undefined);
  });
});

describe('getModelMetadata — combined option annotation', () => {
  it('bundles a display name and description for a listed model', () => {
    const meta = getModelMetadata('zeta-pro-4-6');
    assert.equal(meta.displayName, 'Zeta Pro 4.6');
    assert.match(meta.description ?? '', /1M context/);
  });

  it('keeps the raw id and omits description for a custom model', () => {
    const meta = getModelMetadata('acme/custom-llm');
    assert.equal(meta.displayName, 'acme/custom-llm');
    assert.equal(meta.description, undefined);
  });
});
