// What the published catalog lets a session select, price and send.
import { resolveModelForProvider } from '../src/provider';
import { afterEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import {
  catalogClock,
  catalogDefaultModelPreferences,
  catalogModelsForDetectedProvider,
  defaultCatalogModel,
  lookupInstalledModelFact,
  lookupModelFactForProvider,
  mergeInstalledModelFacts,
  catalogAliasTarget,
  replaceCatalogRules,
  acceptsUnlistedModels,
  replaceModelSelector,
  nonChatModelReason,
  replaceCatalogDefaultModels,
  replaceCatalogProviderBridge,
  replaceInstalledModelFacts,
  setCatalogSessionProvider,
} from '../src/model-facts';
import { catalogFactFromRow } from '../src/catalog-fact-from-row';
import { resolveCatalogWirePlan } from '../src/catalog-wire-plan';
import { configTool } from '../src/tools/config-tool';
import { generateModelSection, validateModelOnWrite } from '../src/tools/config-tool-generate-model-section';
import { estimateUsageCost, _resetPricingCache } from '../src/cost-tracker';
import { buildThinkingOptions } from '../src/provider-build-thinking-options';

const PROVIDERS = ['anthropic', 'anthropic-vertex', 'amazon-bedrock', 'azure-foundry', 'openai', 'azure-openai',
  'google', 'google-vertex', 'deepseek', 'xai', 'moonshot', 'minimax', 'zai', 'groq', 'mistral', 'togetherai',
  'cohere', 'fireworks', 'perplexity', 'deepinfra', 'cerebras', 'alibaba', 'nvidia'];

afterEach(() => {
  setCatalogSessionProvider('');
  installBakedCatalogForCoreTests();
  _resetPricingCache();
});

describe('default model without a plugged-in policy', () => {
  it('takes the first published preference the provider offers, else its first model', () => {
    replaceModelSelector(null);
    replaceCatalogProviderBridge({ p: ['p'] });
    replaceCatalogRules({});
    replaceInstalledModelFacts({ a: { provider: 'p' }, b: { provider: 'p' } });
    replaceCatalogDefaultModels({ p: ['missing', 'b'] });
    assert.equal(defaultCatalogModel('p'), 'b');
    replaceCatalogDefaultModels({});
    assert.equal(defaultCatalogModel('p'), 'a');
    replaceInstalledModelFacts({});
    assert.equal(defaultCatalogModel('p'), undefined);
  });

  it('follows a plugged-in policy for defaults and aliases', () => {
    replaceModelSelector({ defaultModel: () => 'picked', aliasTarget: (family) => `${family}-next` });
    try {
      assert.equal(defaultCatalogModel('p'), 'picked');
      assert.equal(catalogAliasTarget('opus'), 'opus-next');
    } finally {
      replaceModelSelector(null);
    }
  });
});

describe('host rows', () => {
  it("lists, prices and spells a host's models from its own rows", () => {
    installBakedCatalogForCoreTests();
    setCatalogSessionProvider('amazon-bedrock');
    const bedrock = catalogModelsForDetectedProvider('amazon-bedrock');
    assert.ok(bedrock.includes('anthropic.claude-sonnet-5-5'));
    assert.ok(!bedrock.some((id) => id.includes('/')), 'regional price rows are not models');
    assert.equal(resolveModelForProvider('claude-sonnet-5-5', 'amazon-bedrock'), 'anthropic.claude-sonnet-5-5');
    assert.ok(lookupInstalledModelFact('claude-sonnet-5-5')!.provider!.startsWith('bedrock'));
    for (const provider of ['anthropic-vertex', 'azure-foundry']) {
      assert.ok(catalogModelsForDetectedProvider(provider).every((id) => /^claude-[^/@]+$/.test(id)), provider);
    }
    setCatalogSessionProvider('');
  });

  it('offers nothing for a provider that publishes nothing, and everything for an unknown one', () => {
    installBakedCatalogForCoreTests();
    assert.deepEqual(catalogModelsForDetectedProvider('luma'), []);
    const everything = catalogModelsForDetectedProvider('my-own-gateway');
    assert.ok(everything.length > catalogModelsForDetectedProvider('openai').length);
    assert.ok(everything.length > 100, String(everything.length));
    assert.equal(acceptsUnlistedModels('luma'), true);
  });
});

describe('chat capability', () => {
  it('lists and accepts only models that can run a text turn', () => {
    replaceCatalogProviderBridge({ p: ['p'] });
    replaceInstalledModelFacts({
      chat: { provider: 'p', mode: 'chat' },
      resp: { provider: 'p', mode: 'responses' },
      alias: { provider: 'p' },
      pic: { provider: 'p', mode: 'image_generation' },
      speaks: { provider: 'p', mode: 'chat', outputModalities: ['audio'] },
      films: { provider: 'p', mode: 'chat', outputModalities: ['text', 'video'] },
      'x-audio-1': { provider: 'p', mode: 'chat' },
      'llama-guard-4': { provider: 'p', mode: 'chat' },
    });
    assert.deepEqual(catalogModelsForDetectedProvider('p'), ['alias', 'chat', 'resp']);
    assert.match(nonChatModelReason('pic')!, /image generation model/);
    assert.match(nonChatModelReason('speaks')!, /audio or video model/);
    assert.equal(nonChatModelReason('chat'), null);
    assert.equal(nonChatModelReason('unlisted'), null);
  });
});

describe('hosted providers', () => {
  it('offers the id the host expects, in its published case, and prices that host', () => {
    replaceCatalogProviderBridge({ h1: ['h1'], h2: ['h2'] });
    replaceInstalledModelFacts({
      'h1/Org/Model': { provider: 'h1', inputPerMillion: 1, outputPerMillion: 1 },
      'h2/Org/Model': { provider: 'h2', inputPerMillion: 9, outputPerMillion: 9 },
    });
    assert.deepEqual(catalogModelsForDetectedProvider('h2'), ['Org/Model']);
    setCatalogSessionProvider('h2');
    assert.equal(lookupInstalledModelFact('Org/Model')?.inputPerMillion, 9);
    setCatalogSessionProvider('h1');
    assert.equal(lookupInstalledModelFact('Org/Model')?.inputPerMillion, 1);
    mergeInstalledModelFacts({ plain: { provider: 'h1' } });
    assert.equal(lookupInstalledModelFact('plain')?.publishedId, undefined);
  });
});

describe('published prices', () => {
  const row = {
    litellm_provider: 'p', mode: 'chat',
    input_cost_per_token: 1e-6, output_cost_per_token: 2e-6,
    cache_read_input_token_cost: 3e-7, cache_creation_input_token_cost: 1.5e-6,
    cache_creation_input_token_cost_above_1hr: 4e-6,
    input_cost_per_token_above_200k_tokens: 2e-6, output_cost_per_token_above_200k_tokens: 4e-6,
    cache_read_input_token_cost_above_200k_tokens: 6e-7, cache_creation_input_token_cost_above_200k_tokens: 3e-6,
    input_cost_per_token_above_500k_tokens: 8e-6,
  };
  const M = 1_000_000;
  const use = (over: Partial<Parameters<typeof estimateUsageCost>[1]>) =>
    estimateUsageCost('tiered', { uncachedPromptTokens: 0, cachedPromptTokens: 0, cacheCreationTokens: 0, completionTokens: 0, ...over });

  it('carries cache, one-hour and long-context prices from the row', () => {
    const fact = catalogFactFromRow(row);
    assert.deepEqual([fact.cacheReadPerMillion, fact.cacheWritePerMillion, fact.cacheWrite1hPerMillion], [0.3, 1.5, 4]);
    assert.deepEqual(fact.priceTiers?.map((t) => t.aboveTokens), [200_000, 500_000]);
  });

  it('bills the step the prompt size falls in', () => {
    replaceInstalledModelFacts({ tiered: catalogFactFromRow(row) });
    const near = (a: number, b: number) => assert.ok(Math.abs(a - b) < 1e-9, `${a} != ${b}`);
    near(use({ uncachedPromptTokens: 200_000 }), 0.2);
    near(use({ uncachedPromptTokens: 300_000 }), 0.6);
    // The step is chosen by the whole prompt, cached tokens included.
    near(use({ cachedPromptTokens: 300_000 }), 0.3 * 0.6);
    near(use({ cacheCreationTokens: 300_000 }), 0.3 * 3);
    // A step that publishes only input keeps the previous step's other prices.
    near(use({ uncachedPromptTokens: 600_000, completionTokens: M }), 0.6 * 8 + 4);
    near(use({ cacheCreationTokens: 100_000, cacheCreation1hTokens: 100_000 }), 0.4);
  });
});

describe('reasoning parameters', () => {
  const effort = (model: string, level: 'low' | 'medium' | 'high' | 'max') =>
    (buildThinkingOptions(model, { enabled: true, level }) as any).providerOptions;
  const reasoning = (provider: string, extra: Record<string, unknown> = {}) =>
    catalogFactFromRow({ litellm_provider: provider, mode: 'chat', supports_reasoning: true, max_output_tokens: 64_000, ...extra });

  it('sends a budget to any non-adaptive Claude model, whatever its family name', () => {
    replaceInstalledModelFacts({ 'claude-haiku-x': reasoning('anthropic') });
    assert.equal(effort('claude-haiku-x', 'low').anthropic.thinking.type, 'enabled');
  });

  it('sends a published effort level, never one above the request', () => {
    replaceInstalledModelFacts({
      three: reasoning('zai', { reasoning_effort_levels: ['low', 'high', 'max'] }),
      only: reasoning('openai', { reasoning_effort_levels: ['high'] }),
    });
    assert.equal(effort('three', 'medium').openai.reasoningEffort, 'low');
    assert.equal(effort('three', 'high').openai.reasoningEffort, 'high');
    assert.equal(effort('three', 'max').openai.reasoningEffort, 'max');
    assert.equal(effort('only', 'low').openai.reasoningEffort, 'high');
  });

  it('sends Gemini thinking to Gemini models by provider, not by name', () => {
    replaceInstalledModelFacts({ 'gemini-9': reasoning('vertex_ai'), 'gem-latest': reasoning('gemini') });
    for (const id of ['gemini-9', 'gem-latest']) {
      assert.equal(effort(id, 'low').google.thinkingConfig.includeThoughts, true);
      assert.equal((buildThinkingOptions(id, { enabled: true, level: 'low' }) as any).reasoning, 'low');
    }
  });
});

describe('retired and hidden rows', () => {
  it('resolve but are not offered', () => {
    const today = catalogClock.today;
    catalogClock.today = () => '2030-06-01';
    try {
      replaceCatalogProviderBridge({ p: ['p'] });
      replaceInstalledModelFacts({
        gone: { provider: 'p', deprecationDate: '2030-05-31' },
        lastday: { provider: 'p', deprecationDate: '2030-06-01' },
        secret: catalogFactFromRow({ litellm_provider: 'p', mode: 'chat', ami_listed: false }),
      });
      assert.deepEqual(catalogModelsForDetectedProvider('p'), ['lastday']);
      assert.ok(lookupInstalledModelFact('gone'));
      assert.ok(lookupInstalledModelFact('secret'));
    } finally {
      catalogClock.today = today;
    }
    assert.match(today(), /^\d{4}-\d{2}-\d{2}$/);
  });
});

describe('id spellings', () => {
  it('resolves Vertex pins, fine-tunes and dotted Claude versions', () => {
    replaceInstalledModelFacts({
      'claude-sonnet-4-6': { inputPerMillion: 3 },
      'claude-haiku-4-5-20251001': { inputPerMillion: 1 },
      'gpt-4o-2024-08-06': { inputPerMillion: 2 },
    });
    assert.equal(lookupInstalledModelFact('claude-sonnet-4-6@20260101')?.inputPerMillion, 3);
    assert.equal(lookupInstalledModelFact('claude-haiku-4-5@20251001')?.inputPerMillion, 1);
    assert.equal(lookupInstalledModelFact('ft:gpt-4o-2024-08-06:acme::abc123')?.inputPerMillion, 2);
    assert.equal(lookupInstalledModelFact('openrouter/anthropic/claude-sonnet-4.6')?.inputPerMillion, 3);
  });
});

describe('wire plan', () => {
  const plan = (model: string, configuredProvider: string) => {
    installBakedCatalogForCoreTests();
    return resolveCatalogWirePlan(model, { configuredProvider })!;
  };

  it('names the native adapter and its API, whatever maker name the row carries', () => {
    assert.equal(plan('gemini-3.1-pro-preview', 'google').sdkRoute, 'native @ai-sdk/google → :generateContent');
    assert.equal(plan('claude-sonnet-5-5', 'anthropic').sdkRoute, 'native @ai-sdk/anthropic → /v1/messages');
    assert.equal(plan('claude-opus-5-5', 'anthropic-vertex').sdkRoute, 'native @ai-sdk/anthropic-vertex → /v1/messages');
  });

  it('names the OpenAI-compatible client for the clouds that use it', () => {
    for (const slug of ['amazon-bedrock', 'azure-foundry']) {
      assert.equal(plan('claude-sonnet-5-5', slug).sdkKind, 'openai_compatible', slug);
    }
  });
});

describe('config tool and the catalog', () => {
  const many = Array.from({ length: 500 }, (_, i) => `vendor-model-${i}`);

  it('keeps its description the same size however many models a provider publishes', () => {
    const section = generateModelSection(() => [{ id: 'openrouter', models: many }]);
    assert.match(section, /openrouter: .*\(\+496 more\)/);
    assert.ok(section.length < 4000, `model section is ${section.length} chars`);
    assert.ok(configTool.description.length < 12000, `config description is ${configTool.description.length} chars`);
  });

  it('applies the /model rules when saving a model', async () => {
    installBakedCatalogForCoreTests();
    mergeInstalledModelFacts({ 'an-embedder': { provider: 'openai', mode: 'embedding' } as never });
    const check = (model: string, provider: string) =>
      validateModelOnWrite(model, { _providerConfig: { provider, model: 'x', apiKey: 'k', baseUrl: '' } } as never);
    assert.match((await check('an-embedder', 'openai')).error!, /embedding model/);
    assert.equal((await check('my-local-llama', 'ollama')).valid, true);
    const unknown = await check('no-such-model', 'openai');
    assert.equal(unknown.valid, false);
    assert.match(unknown.error!, /Available: /);
  });
});

describe('a model sold by its maker and by a gateway', () => {
  it('resolves to the maker\'s own row for the maker\'s session', () => {
    replaceCatalogProviderBridge({ openai: ['openai'], openrouter: ['openrouter'] });
    replaceCatalogRules({ hosts: {}, open: ['openrouter'] });
    mergeInstalledModelFacts({
      'openai/zz-maker-model': { provider: 'openrouter', mode: 'chat' },
      'zz-maker-model': { provider: 'openai', mode: 'chat', inputPerMillion: 1, outputPerMillion: 2 },
    });
    assert.equal(lookupModelFactForProvider('openai', 'zz-maker-model')?.provider, 'openai');
    assert.equal(lookupModelFactForProvider('openai', 'openai/zz-maker-model')?.provider, 'openrouter', 'asked for by name');
  });
});
