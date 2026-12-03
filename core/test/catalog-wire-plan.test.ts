import { before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { resolveModel } from '../src/provider-resolve-model';
import {
  catalogSessionMatchesApiFamily,
  litellmFamiliesForSession,
  openAiCompatUsesResponses,
  resolveCatalogApiSurface,
  resolveCatalogWirePlan,
} from '../src/catalog-wire-plan';
import type { ProviderConfig } from '../src/types';
import { catalogFactFromRow } from '../src/catalog-fact-from-row';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import { mergeInstalledModelFacts } from '../src/model-facts';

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
  it('uses responses surface only when mode or capabilities require it', () => {
    assert.equal(openAiCompatUsesResponses('deepseek-flash', '', 'https://api.deepseek.com/v1'), false);
    assert.equal(resolveCatalogApiSurface('gpt-5.6-luna'), 'chat_completions');
    assert.equal(openAiCompatUsesResponses('gpt-5.6-luna', '', 'https://api.openai.com/v1'), false);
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