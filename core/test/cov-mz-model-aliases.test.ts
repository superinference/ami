// Alias resolution edge cases on test-owned catalog rows: versions of unequal
// length, versions that compare equal, a family with no rows, non-string input.
import { describe, it, before } from 'node:test';
import * as assert from 'node:assert/strict';
import { replaceInstalledModelFacts, replaceModelSelector } from '../src/model-facts';
import {
  aliasTarget,
  cheapestAliasTarget,
  modelShortKeys,
  normalizeAlias,
  replaceModelAliases,
  resolveModelAlias,
} from '../src/model-aliases';
import { modelStringsInitHooks } from '../src/model-registry-model-env-toggles';

before(() => {
  replaceModelSelector(null);
  replaceInstalledModelFacts({
    'zeta-q-2': { outputPerMillion: 3 },
    'zeta-q-2-0': {},
    'zeta-q-1-9': {},
    'zeta-r-4': {},
    'zeta-s-5-0': {},
    'zeta-s-5': {},
  } as never);
  replaceModelAliases(
    { q: '^zeta-q-(\\d+(?:-\\d+)?)$', empty: '^zeta-none-(\\d+)$', r: '^zeta-r-(\\d+)$', s: '^zeta-s-(\\d+(?:-\\d+)?)$' },
    { alt: { family: 'empty' } },
  );
});

describe('model aliases: version comparison and empty families', () => {
  it('a shorter version equal to a longer one padded with zeros keeps the first row seen', () => {
    // 2 and 2-0 compare equal, so the newest stays the first row found.
    assert.equal(aliasTarget('q'), 'zeta-q-2');
    const keys = modelShortKeys();
    assert.equal(keys.q19, 'zeta-q-1-9');
    assert.equal(keys.q2, 'zeta-q-2');
    assert.equal(keys.q20, 'zeta-q-2-0');
    assert.equal(aliasTarget('s'), 'zeta-s-5-0');
  });

  it('a family with no installed rows names no model, directly or through an extra', () => {
    assert.equal(aliasTarget('empty'), undefined);
    assert.equal(resolveModelAlias('alt'), undefined);
  });

  it('the cheapest target skips a family without a target and one without a price', () => {
    assert.equal(cheapestAliasTarget(), 'zeta-q-2');
  });

  it('normalizes only strings', () => {
    assert.equal(normalizeAlias(42 as unknown as string), '');
    assert.equal(resolveModelAlias(undefined as unknown as string), undefined);
  });
});

describe('model-string init hooks', () => {
  it('the default Bedrock profile source resolves to the environment list', async () => {
    const saved = process.env.AWS_BEDROCK_INFERENCE_PROFILES;
    delete process.env.AWS_BEDROCK_INFERENCE_PROFILES;
    try {
      const profiles = await modelStringsInitHooks.resolveBedrockProfiles();
      assert.ok(Array.isArray(profiles));
    } finally {
      if (saved !== undefined) process.env.AWS_BEDROCK_INFERENCE_PROFILES = saved;
    }
  });
});
