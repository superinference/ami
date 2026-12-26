import { afterEach, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { resolveModel } from '../src/provider-resolve-model';
import {
  catalogSessionMatchesApiFamily,
  catalogVendorForModel,
  litellmFamiliesForSession,
  openAiCompatUsesResponses,
  resolveCatalogApiSurface,
  resolveCatalogWirePlan,
} from '../src/catalog-wire-plan';
import type { ProviderConfig } from '../src/types';
import { catalogFactFromRow } from '../src/catalog-fact-from-row';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import { catalogRevision, mergeInstalledModelFacts, replaceCatalogProviderBridge, replaceInstalledModelFacts } from '../src/model-facts';

before(() => {
  installBakedCatalogForCoreTests();
  mergeInstalledModelFacts({
    'catalog-responses-fixture': catalogFactFromRow({
      mode: 'responses',
      litellm_provider: 'openai',
      max_input_tokens: 128_000,
      supports_reasoning: true,
    }),
  });
});

describe('catalog wire plan — deepseek-flash', () => {
  it('selects chat completions from supported_endpoints + mode chat', () => {
    assert.equal(resolveCatalogApiSurface('deepseek-flash'), 'chat_completions');
  });

  it('treats openai provider + DeepSeek base URL as compatible with catalog deepseek', () => {
    assert.ok(litellmFamiliesForSession('openai', 'https://api.deepseek.com/v1').has('deepseek'));
    assert.equal(
      catalogSessionMatchesApiFamily('deepseek', 'openai', 'https://api.deepseek.com/v1'),
      true,
    );
    const plan = resolveCatalogWirePlan('deepseek-flash', {
      configuredProvider: 'openai',
      baseUrl: 'https://api.deepseek.com/v1',
    })!;
    assert.equal(plan.apiSurface, 'chat_completions');
    assert.equal(plan.sdkKind, 'openai_compatible');
    assert.equal(plan.sessionCompatible, true);
    assert.equal(plan.upstreamProvider, 'deepseek');
    assert.ok(plan.supportedEndpoints?.some((e) => e.includes('chat/completions')));
    assert.match(plan.sdkRoute, /chat\/completions/);
  });

  it('resolveModel uses chat/completions for openai→DeepSeek OpenAI-compatible wire', () => {
    const m: { modelId: string; config: { url: (args: { path: string; modelId: string }) => string } } =
      resolveModel({
        provider: 'openai',
        apiKey: 'sk-test',
        model: 'deepseek-flash',
        baseUrl: 'https://api.deepseek.com/v1',
      } as ProviderConfig) as never;
    assert.equal(m.modelId, 'deepseek-flash');
    assert.equal(
      m.config.url({ path: '/chat/completions', modelId: m.modelId }),
      'https://api.deepseek.com/v1/chat/completions',
    );
  });
});

describe('catalog wire plan — responses API', () => {
  it('the catalog surface follows mode; the OpenAI host still prefers Responses when listed', () => {
    assert.equal(openAiCompatUsesResponses('deepseek-flash', '', 'https://api.deepseek.com/v1'), false);
    assert.equal(resolveCatalogApiSurface('gpt-5.6-luna'), 'chat_completions');
    // Listed as chat but supports /v1/responses: on OpenAI's own host it uses Responses,
    // since chat completions rejects function tools while reasoning is on.
    assert.equal(openAiCompatUsesResponses('gpt-5.6-luna', '', 'https://api.openai.com/v1'), true);
  });

  it('mode responses selects /v1/responses on first-party OpenAI', () => {
    assert.equal(resolveCatalogApiSurface('catalog-responses-fixture'), 'responses');
    assert.equal(
      openAiCompatUsesResponses('catalog-responses-fixture', '', 'https://api.openai.com/v1'),
      true,
    );
  });

  it('does not force responses on third-party hosts when the catalog says chat', () => {
    assert.equal(
      openAiCompatUsesResponses('deepseek-flash', 'https://api.deepseek.com/v1', 'https://api.deepseek.com/v1'),
      false,
    );
  });
});
describe('catalogVendorForModel (rows owned by the test)', () => {
  const install = () => {
    replaceCatalogProviderBridge({
      openai: ['openai'], deepseek: ['deepseek'], groq: ['groq', 'shared_host'], togetherai: ['together_ai', 'shared_host'],
    });
    replaceInstalledModelFacts({
      'zz-own': { provider: 'deepseek' },
      'zz-first-party': { provider: 'openai' },
      'zz-two-hosts': { provider: 'shared_host' },
      'zz-nobody': { provider: 'unheard_of' },
    });
  };
  afterEach(() => installBakedCatalogForCoreTests());

  it('names the one vendor that publishes the model, and nothing when it is ambiguous or unknown', () => {
    install();
    assert.equal(catalogVendorForModel('zz-own'), 'deepseek');
    assert.equal(catalogVendorForModel('zz-first-party'), undefined);
    assert.equal(catalogVendorForModel('zz-two-hosts'), undefined);
    assert.equal(catalogVendorForModel('zz-nobody'), undefined);
    assert.equal(catalogVendorForModel('zz-not-listed'), undefined);
    assert.equal(catalogVendorForModel(''), undefined);
  });

  it('the revision moves whenever what a lookup depends on is replaced', () => {
    const before = catalogRevision();
    install();
    assert.ok(catalogRevision() > before);
  });
});
