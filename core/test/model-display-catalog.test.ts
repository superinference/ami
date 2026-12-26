// Display names and comparison facts come from the installed catalog: every id here is a
// test-owned row, so the expectations follow the rows and no published model is named.
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import { replaceInstalledModelFacts, setKnownModelMakers } from '../src/model-facts';
import { formatModelFacts, formatPrice, getModelDisplayName, getModelFacts, replaceModelDisplayWords } from '../src/model-display-patterns';
import { getModelDescriptionForModel } from '../src/model-registry-get-agent-model-options';

const ROWS = {
  'zeta-pro-4-6': { inputPerMillion: 5, outputPerMillion: 25, contextWindow: 1_000_000, capabilities: { reasoning: true } },
  'zeta-mini-2': { inputPerMillion: 0.25, outputPerMillion: 1.1, contextWindow: 32_000 },
  'zeta-ctx-only': { contextWindow: 1_500_000 },
  'zeta-ultra_9_1': {},
  'xg-7-nova': {},
};
before(() => { replaceInstalledModelFacts(ROWS as never); replaceModelDisplayWords({ xg: 'XG-' }); setKnownModelMakers(['acme']); });
after(() => { replaceInstalledModelFacts({}); replaceModelDisplayWords({}); setKnownModelMakers([]); });

describe('getModelDisplayName — the catalog row an id spells', () => {
  it('a region and maker prefix, a version pin and a date snapshot all name the bare row', () => {
    assert.equal(getModelDisplayName('us.acme.zeta-pro-4-6'), 'Zeta Pro 4.6');
    assert.equal(getModelDisplayName('zeta-pro-4-6@001'), 'Zeta Pro 4.6');
    assert.equal(getModelDisplayName('host/zeta-pro-4-6'), 'Zeta Pro 4.6');
  });

  it('underscores split words like dashes; a dotted number run keeps joining', () => {
    assert.equal(getModelDisplayName('zeta-ultra_9_1'), 'Zeta Ultra 9.1');
  });

  it('a spelling ending in a dash joins the next word, and only that one', () => {
    assert.equal(getModelDisplayName('xg-7-nova'), 'XG-7 Nova');
  });

  it('the [1m] suffix reads as a long-context label; an unlisted id is kept', () => {
    assert.equal(getModelDisplayName('zeta-pro-4-6[1m]'), 'Zeta Pro 4.6 (1M context)');
    assert.equal(getModelDisplayName('us.acme.unlisted-1'), 'us.acme.unlisted-1');
    assert.equal(getModelDisplayName(undefined as unknown as string), '');
  });
});

describe('model facts', () => {
  it('formatPrice shows whole dollars bare and cents with two places', () => {
    assert.equal(formatPrice(5), '$5');
    assert.equal(formatPrice(1.1), '$1.10');
  });

  it('formatModelFacts lists what the row has: thousands, fractional millions, no price', () => {
    assert.equal(formatModelFacts('zeta-mini-2'), '$0.25 / $1.10 per M tokens · 32K context');
    assert.equal(formatModelFacts('zeta-ctx-only'), '1.5M context');
    assert.equal(formatModelFacts('zeta-ultra_9_1'), undefined);
    assert.equal(formatModelFacts('unlisted'), undefined);
  });

  it('getModelFacts reads a [1m] spelling from its base row and reports reasoning', () => {
    assert.deepEqual(getModelFacts('zeta-pro-4-6[1m]'), { input: 5, output: 25, context: 1_000_000, reasoning: true });
    assert.equal(getModelFacts(undefined as unknown as string), undefined);
  });

  it('the model-facing description spells the facts out for comparison', () => {
    assert.equal(
      getModelDescriptionForModel('zeta-pro-4-6'),
      'Costs $5 input / $25 output per million tokens. Context window 1,000,000 tokens. Supports extended reasoning.',
    );
    assert.equal(getModelDescriptionForModel('zeta-ultra_9_1'), 'No extended reasoning.');
    assert.equal(getModelDescriptionForModel('unlisted'), undefined);
  });
});
