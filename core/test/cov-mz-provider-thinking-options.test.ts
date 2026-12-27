// Thinking options for an unrecognised level on test-owned rows, and the budget a
// Gemini-maker request carries with and without an explicit budget.
import { describe, it, before, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { replaceCatalogModelMakers } from '../src/catalog-model-maker';
import { buildThinkingOptions, requestThinkingBudget } from '../src/provider-build-thinking-options';
import { ALWAYS_ENABLE_EFFORT_ENV_VARS } from '../src/provider-convert-messages';

const reasoning = { reasoning: true };

before(() => {
  replaceCatalogModelMakers({ 'maker-g-native': 'google', 'maker-o-native': 'openai' }, []);
  replaceInstalledModelFacts({
    'zeta-levels': { provider: 'maker-o-native', capabilities: reasoning, reasoningEffortLevels: ['low', 'medium', 'high'] },
    'zeta-oai': { provider: 'openai', capabilities: reasoning },
    'zeta-gem': { provider: 'maker-g-native', capabilities: reasoning },
    'zeta-plain': { provider: 'maker-o-native' },
  } as never);
});

afterEach(() => { for (const k of ALWAYS_ENABLE_EFFORT_ENV_VARS) delete process.env[k]; });

const odd = { enabled: true, level: 'zeta-level' } as never;

describe('thinking options: unrecognised level', () => {
  it('a published-levels row maps it to medium', () => {
    assert.deepEqual(buildThinkingOptions('zeta-levels', odd), { providerOptions: { openai: { reasoningEffort: 'medium' } } });
  });

  it('an openai reasoning row maps it to medium', () => {
    assert.deepEqual(buildThinkingOptions('zeta-oai', odd), { providerOptions: { openai: { reasoningEffort: 'medium' } } });
  });

  it('the always-enable-effort override maps it to medium', () => {
    process.env[ALWAYS_ENABLE_EFFORT_ENV_VARS[0]] = '1';
    assert.deepEqual(buildThinkingOptions('zeta-plain', odd), { providerOptions: { openai: { reasoningEffort: 'medium' } } });
  });
});

describe('requestThinkingBudget', () => {
  it('a Gemini-maker request carries only an explicit budget', () => {
    assert.equal(requestThinkingBudget('zeta-gem', { enabled: true, level: 'medium', budgetTokens: 2048 } as never), 2048);
    assert.equal(requestThinkingBudget('zeta-gem', { enabled: true, level: 'medium' } as never), undefined);
    assert.equal(requestThinkingBudget('zeta-plain', { enabled: true, level: 'medium' } as never), undefined);
  });
});
