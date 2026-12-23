import { aliasTarget } from '../src/model-registry-model-env-toggles';
import { CLAUDE_TOP, GPT_MAIN } from './helpers/catalog-pricing';
import { describe, it, before } from 'node:test';
import * as assert from 'node:assert/strict';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import {
  MODEL_ALIASES,
  MODEL_FAMILY_ALIASES,
  isModelAlias,
  isModelFamilyAlias,
  resolveModelAlias,
  validateModel,
} from '../src/model-registry';
import { resolveSubagentModel } from '../src/tools/task';
import type { ProviderConfig } from '../src/types';

function cfg(overrides: Partial<ProviderConfig>): ProviderConfig {
  return { provider: 'openai', apiKey: 'k', baseUrl: '', model: 'm', ...overrides } as ProviderConfig;
}

describe('model aliases — canonical table', () => {
  it('MODEL_ALIASES is the reference\'s canonical 7-value set', () => {
    assert.deepEqual([...MODEL_ALIASES], [
      'sonnet', 'opus', 'haiku', 'best', 'sonnet[1m]', 'opus[1m]', 'opusplan',
    ]);
  });

  it('MODEL_FAMILY_ALIASES is the bare family trio', () => {
    assert.deepEqual([...MODEL_FAMILY_ALIASES], ['sonnet', 'opus', 'haiku']);
  });

  it('isModelAlias recognizes every alias, case-insensitively and trimmed', () => {
    assert.equal(isModelAlias('opus'), true);
    assert.equal(isModelAlias('OPUS'), true);
    assert.equal(isModelAlias('  opus  '), true);
    assert.equal(isModelAlias('opus[1m]'), true);
    assert.equal(isModelAlias('best'), true);
    assert.equal(isModelAlias('opusplan'), true);
    // Full/unknown ids are NOT aliases.
    assert.equal(isModelAlias(CLAUDE_TOP), false);
    assert.equal(isModelAlias(GPT_MAIN), false);
    assert.equal(isModelAlias(''), false);
  });

  it('isModelFamilyAlias is true only for the bare family trio', () => {
    for (const f of ['sonnet', 'opus', 'haiku', 'SONNET', ' opus ']) {
      assert.equal(isModelFamilyAlias(f), true, `${f} should be a family alias`);
    }
    for (const n of ['best', 'opusplan', 'sonnet[1m]', 'opus[1m]', CLAUDE_TOP, '']) {
      assert.equal(isModelFamilyAlias(n), false, `${n} should NOT be a family alias`);
    }
  });

  it('resolveModelAlias maps each alias to its canonical family-default id', () => {
    assert.equal(resolveModelAlias('sonnet'), aliasTarget('sonnet'));
    assert.equal(resolveModelAlias('Opus'), aliasTarget('opus'));
    assert.equal(resolveModelAlias('  HAIKU '), aliasTarget('haiku'));
    assert.equal(resolveModelAlias('best'), aliasTarget('opus'));
    assert.equal(resolveModelAlias('opusplan'), aliasTarget('opus'));
    assert.equal(resolveModelAlias('opus[1m]'), aliasTarget('opus'));
    assert.equal(resolveModelAlias('sonnet[1m]'), aliasTarget('sonnet'));
    // A full/unknown id is not an alias — resolver returns undefined so the
    // caller passes it through verbatim.
    assert.equal(resolveModelAlias(CLAUDE_TOP), undefined);
    assert.equal(resolveModelAlias(GPT_MAIN), undefined);
    assert.equal(resolveModelAlias(''), undefined);
  });
});

describe('model aliases — consolidated subagent resolution (tools/task)', () => {
  // The subagent path now shares the canonical table, so the EXPANDED aliases
  // ('best'/'opusplan'/[1m]) resolve there too (previously only sonnet/opus/haiku
  // were understood and anything else passed through verbatim).
  it('resolves the expanded alias set for a subagent model override', () => {
    assert.equal(resolveSubagentModel('best', undefined), aliasTarget('opus'));
    assert.equal(resolveSubagentModel('opusplan', undefined), aliasTarget('opus'));
    assert.equal(resolveSubagentModel('opus[1m]', undefined), aliasTarget('opus'));
  });

  it('still honors anti-downgrade + verbatim pass-through for full ids', () => {
    // bare family alias inherits the parent's exact same-family model
    assert.equal(resolveSubagentModel('opus', 'claude-opus-4-8'), 'claude-opus-4-8');
    // non-family alias does NOT trigger anti-downgrade
    assert.equal(resolveSubagentModel('best', 'claude-opus-4-8'), aliasTarget('opus'));
    // full/unknown id returned verbatim (case preserved)
    assert.equal(resolveSubagentModel('GPT-4o', 'claude-opus-4-8'), 'GPT-4o');
  });
});

describe('model aliases — validateModel resolves aliases before matching', () => {
  before(() => {
    installBakedCatalogForCoreTests();
  });

  it('accepts the alias "best" once it resolves to a catalog id', async () => {
    const res = await validateModel(cfg({ provider: 'anthropic', baseUrl: '' }), 'best');
    assert.equal(res.valid, true);
  });

  it('accepts a bare family alias when the target is in the catalog', async () => {
    const res = await validateModel(cfg({ provider: 'anthropic', baseUrl: '' }), 'opus');
    assert.equal(res.valid, true);
  });

  it('still validates a full concrete id unchanged (non-alias pass-through)', async () => {
    const res = await validateModel(cfg({ provider: 'openai', baseUrl: '' }), GPT_MAIN);
    assert.equal(res.valid, true);
  });
});
