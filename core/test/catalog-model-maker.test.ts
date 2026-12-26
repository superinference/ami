/**
 * A model's maker comes from its catalog row, never from its name.
 *
 * Red without the change: buildThinkingOptions gave every reasoning row served by the
 * multi-maker `bedrock` host Anthropic's thinking shape, so another maker's reasoning
 * model there was sent an Anthropic `thinking` block; and a model was routed as
 * Anthropic or Google because its id started with a family name.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { installProviderBridge } from '../src/catalog-install';
import { catalogModelMaker, isAnthropicMakerModel, isGoogleMakerModel, replaceCatalogModelMakers } from '../src/catalog-model-maker';
import { buildThinkingOptions } from '../src/provider-build-thinking-options';

const reasoning = { reasoning: true } as never;
afterEach(() => { replaceInstalledModelFacts({}); replaceCatalogModelMakers({}, []); });

function install(): void {
  replaceCatalogModelMakers({ 'maker-a-native': 'anthropic', 'maker-g-native': 'google' }, ['bedrock']);
  replaceInstalledModelFacts({
    'zeta-one': { provider: 'maker-a-native', capabilities: reasoning },
    'zeta-two': { provider: 'maker-g-native', capabilities: reasoning },
    'us.anthropic.zeta-three-v1:0': { provider: 'bedrock', capabilities: reasoning },
    'in.openai.zeta-four': { provider: 'bedrock', capabilities: reasoning },
    'amazon.zeta-five-v1:0': { provider: 'bedrock' },
    // Regions are derived from the catalog: `us`/`us-gov` prefix ids whose next segment
    // also starts ids of its own (`anthropic.…`, `openai.…`).
    'anthropic.zeta-six': { provider: 'bedrock' },
    'openai.zeta-seven': { provider: 'bedrock' },
    'us-gov.anthropic.zeta-eight': { provider: 'bedrock' },
    'deepseek.v3.2-zeta': { provider: 'bedrock' },
    'bare-on-multi': { provider: 'bedrock' },
    'us.9x.zeta': { provider: 'bedrock' },
    '9a.zeta': { provider: 'bedrock' },
    'served-elsewhere': { provider: 'some-gateway' },
    'no-provider-row': {},
  } as never);
}

describe('catalogModelMaker', () => {
  it('reads the maker from a single-maker provider or from a multi-maker host id', () => {
    install();
    assert.equal(catalogModelMaker('zeta-one'), 'anthropic');
    assert.equal(catalogModelMaker('zeta-two'), 'google');
    assert.equal(catalogModelMaker('us.anthropic.zeta-three-v1:0'), 'anthropic');
    assert.equal(catalogModelMaker('in.openai.zeta-four'), 'openai');
    assert.equal(catalogModelMaker('amazon.zeta-five-v1:0'), 'amazon');
    assert.equal(catalogModelMaker('us-gov.anthropic.zeta-eight'), 'anthropic');
    // A dotted version is not a region: `v3.…` starts no ids of its own.
    assert.equal(catalogModelMaker('deepseek.v3.2-zeta'), 'deepseek');
  });

  it('says nothing when the catalog cannot place the model', () => {
    install();
    assert.equal(catalogModelMaker(''), undefined);
    assert.equal(catalogModelMaker('not-listed'), undefined);
    assert.equal(catalogModelMaker('bare-on-multi'), undefined);
    assert.equal(catalogModelMaker('us.9x.zeta'), undefined, 'a region followed by no maker word');
    assert.equal(catalogModelMaker('9a.zeta'), undefined, 'no word before the first dot');
    assert.equal(catalogModelMaker('served-elsewhere'), undefined);
    assert.equal(catalogModelMaker('no-provider-row'), undefined);
  });

  it('never infers a maker from a family-looking name', () => {
    install();
    // Not in the catalog: the name alone decides nothing; the configured provider does.
    assert.equal(isAnthropicMakerModel('claude-anything'), false);
    assert.equal(isGoogleMakerModel('gemini-anything'), false);
    assert.equal(isAnthropicMakerModel('claude-anything', 'anthropic'), true);
    assert.equal(isAnthropicMakerModel('anything', 'anthropic-vertex'), true);
    assert.equal(isGoogleMakerModel('anything', 'google-vertex'), true);
    // Listed: the row wins over the configured provider.
    assert.equal(isAnthropicMakerModel('in.openai.zeta-four', 'anthropic'), false);
    assert.equal(isGoogleMakerModel('zeta-one', 'google'), false);
  });

  it('is installed from the provider bridge rule sections', () => {
    installProviderBridge({ _model_makers: { _comment: 'x', hostx: 'anthropic', bad: 3 }, _maker_in_id: ['multiy', 4] });
    replaceInstalledModelFacts({ m1: { provider: 'hostx' }, m2: { provider: 'bad' }, 'eu.openai.m3': { provider: 'multiy' }, 'openai.m4': { provider: 'multiy' } } as never);
    assert.equal(catalogModelMaker('m1'), 'anthropic');
    assert.equal(catalogModelMaker('m2'), undefined);
    assert.equal(catalogModelMaker('eu.openai.m3'), 'openai');
    installProviderBridge({ _model_makers: ['not', 'a', 'map'] });
    assert.equal(catalogModelMaker('m1'), undefined);
  });
});

describe('model-hub organisation', () => {
  it('an <org>/<model> id names its maker, even on a row served over another wire', () => {
    replaceCatalogModelMakers({ openai: 'openai' }, [], { qwenorg: 'qwen' });
    replaceInstalledModelFacts({ 'qwenorg/zeta-27b': { provider: 'openai' }, 'zeta-plain': { provider: 'openai' } } as never);
    assert.equal(catalogModelMaker('qwenorg/zeta-27b'), 'qwen');
    assert.equal(catalogModelMaker('host/runpod/qwenorg/zeta-unlisted'), 'qwen');
    assert.equal(catalogModelMaker('zeta-plain'), 'openai');
    assert.equal(catalogModelMaker('otherorg/zeta-unlisted'), undefined);
  });
});

describe('region cache', () => {
  it('recomputes regions when the multi-maker host list changes', () => {
    replaceInstalledModelFacts({ 'eu.x.a1': { provider: 'host-one' }, 'x.a2': { provider: 'host-one' }, 'us.openai.b1': { provider: 'host-two' }, 'openai.b2': { provider: 'host-two' } } as never);
    replaceCatalogModelMakers({}, ['host-one']);
    assert.equal(catalogModelMaker('eu.x.a1'), 'x');
    replaceCatalogModelMakers({}, ['host-two']);
    assert.equal(catalogModelMaker('us.openai.b1'), 'openai');
  });

  it('a host with no region-shaped ids has no regions: the first word is the maker', () => {
    replaceInstalledModelFacts({ 'us.9x.c1': { provider: 'host-three' } } as never);
    replaceCatalogModelMakers({}, ['host-three']);
    assert.equal(catalogModelMaker('us.9x.c1'), 'us');
  });
});

describe('thinking options follow the catalog maker', () => {
  const on = { enabled: true, level: 'medium' } as never;

  it("another maker's reasoning model on a multi-maker host does not get Anthropic thinking", () => {
    install();
    const opts = buildThinkingOptions('in.openai.zeta-four', on) as { providerOptions?: Record<string, unknown> };
    assert.equal(opts.providerOptions?.anthropic, undefined);
  });

  it("an Anthropic model on a multi-maker host, or on its own host, gets Anthropic thinking", () => {
    install();
    for (const id of ['us.anthropic.zeta-three-v1:0', 'zeta-one']) {
      const opts = buildThinkingOptions(id, on) as { providerOptions?: { anthropic?: { thinking?: { type: string } } } };
      assert.equal(opts.providerOptions?.anthropic?.thinking?.type, 'enabled', id);
    }
  });

  it('a Google reasoning model gets Google thinking; a family-looking unlisted id does not', () => {
    install();
    const g = buildThinkingOptions('zeta-two', on) as { providerOptions?: { google?: unknown } };
    assert.ok(g.providerOptions?.google);
    const unlisted = buildThinkingOptions('gemini-3-unlisted', on) as { providerOptions?: { google?: unknown } };
    assert.equal(unlisted.providerOptions?.google, undefined);
  });
});

describe('resolveModel routes by the catalog maker, not the id, when no provider is set', () => {
  const keyVars = Object.keys(process.env).filter((k) => /_API_KEY$|_BASE_URL$|USE_VERTEX|USE_BEDROCK|VERTEX_PROJECT/.test(k));
  const saved = new Map(keyVars.map((k) => [k, process.env[k]]));
  const clearEnv = (): void => { for (const k of keyVars) delete process.env[k]; };
  const restoreEnv = (): void => { for (const [k, v] of saved) if (v !== undefined) process.env[k] = v; };

  it('a catalog Anthropic model goes to the native SDK; an unlisted family-looking id does not', async () => {
    const { resolveModel } = await import('../src/provider-resolve-model');
    install();
    clearEnv();
    try {
      const listed = resolveModel({ model: 'zeta-one', apiKey: 'test-key' } as never) as { provider: string };
      assert.ok(listed.provider.startsWith('anthropic'), listed.provider);
      const unlisted = resolveModel({ model: 'claude-unlisted', apiKey: 'test-key' } as never) as { provider: string };
      assert.ok(!unlisted.provider.startsWith('anthropic'), unlisted.provider);
      // An explicit gateway session keeps its own path for an Anthropic model.
      const gw = resolveModel({ model: 'zeta-one', apiKey: 'test-key', provider: 'openrouter', baseUrl: 'https://openrouter.ai/api/v1' } as never) as { provider: string };
      assert.ok(!gw.provider.startsWith('anthropic'), gw.provider);
    } finally {
      restoreEnv();
    }
  });
});
