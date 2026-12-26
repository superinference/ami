/**
 * U065 — provider-aware default subagent/teammate model.
 *
 * Gap: the reference's getHardcodedTeammateModelFallback (utils/swarm/teammateModel.ts:L1-L10)
 * returns a PROVIDER-CORRECT model id for a teammate the user never configured
 * (firstParty/bedrock/vertex/foundry). AMI's task tool, when NO model is resolvable
 * from any source, previously could dispatch an empty model id. These tests pin the
 * new provider-aware default:
 *  - getDefaultSubagentModel(config) → the model the catalog starts that provider on
 *    (never another provider's model: an Azure run does not get a first-party id),
 *  - routed through the SINGLE canonical Bedrock resolver (resolveBedrockModelId) on
 *    Amazon Bedrock so a declared inference profile / cross-region prefix wins,
 *  - defaultSubagentModelFallback keeps a non-empty model (AMI's inherit perk) and
 *    only substitutes the default for the genuinely-unset case.
 *
 * Run: cd core/core && node --import tsx --test test/model-registry-u065-subagent-default.test.ts
 */
import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';

import { getDefaultSubagentModel } from '../src/model-registry';
import { startingModel } from '../src/model-facts';
import { resolveBedrockModelId } from '../src/bedrock';
import { defaultSubagentModelFallback } from '../src/tools/task';
import { BEDROCK_INFERENCE_PROFILES_ENV, BEDROCK_REGION_PREFIX_ENV } from '../src/bedrock';
import type { ProviderConfig } from '../src/types';

const base: ProviderConfig = { baseUrl: '', apiKey: '', model: '' };

afterEach(() => {
  delete process.env[BEDROCK_INFERENCE_PROFILES_ENV];
  delete process.env[BEDROCK_REGION_PREFIX_ENV];
});

describe('getDefaultSubagentModel — provider-aware catalog default (U065)', () => {
  it('is the catalog starting model of the detected provider', () => {
    for (const provider of ['anthropic', 'anthropic-vertex', 'azure-openai', 'openai']) {
      assert.equal(getDefaultSubagentModel({ ...base, provider }), startingModel(provider), provider);
    }
  });

  it('an Azure run gets a model Azure serves, not the first-party default', () => {
    assert.notEqual(startingModel('azure-openai'), startingModel('anthropic'), 'the fixture has distinct defaults');
    assert.equal(getDefaultSubagentModel({ ...base, provider: 'azure-openai' }), startingModel('azure-openai'));
  });

  it('resolves the default to a declared Bedrock inference profile when provisioned', () => {
    const canonical = startingModel('amazon-bedrock');
    const profile = `eu.${canonical.replace(/^[a-z]{2}\./, '')}`;
    process.env[BEDROCK_INFERENCE_PROFILES_ENV] = `${profile}, us.unrelated.model-v1:0`;
    assert.equal(getDefaultSubagentModel({ ...base, provider: 'amazon-bedrock' }), resolveBedrockModelId(canonical, [profile, 'us.unrelated.model-v1:0']));
  });

  it('with no profile declared, Bedrock gets its catalog starting model through the one remap', () => {
    const canonical = startingModel('amazon-bedrock');
    assert.equal(getDefaultSubagentModel({ ...base, provider: 'amazon-bedrock' }), resolveBedrockModelId(canonical, []));
  });
});

describe('defaultSubagentModelFallback — additive, keeps inherit perk (U065)', () => {
  it('passes a configured/inherited model through untouched', () => {
    assert.equal(
      defaultSubagentModelFallback('claude-opus-4-6', { ...base, provider: 'anthropic' }),
      'claude-opus-4-6',
    );
  });

  it('substitutes the provider-aware default when the model is empty, undefined or whitespace', () => {
    for (const m of ['', undefined, '   ']) {
      assert.equal(defaultSubagentModelFallback(m, { ...base, provider: 'anthropic' }), startingModel('anthropic'));
    }
  });
});
