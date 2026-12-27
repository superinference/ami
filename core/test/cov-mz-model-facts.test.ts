// Catalog lookups on test-owned rows: host keys without a prefix, gateway rows
// skipped by id resolution, provider metadata, wire ids and the start-model fallback.
import { describe, it, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  catalogModelsForDetectedProvider,
  lookupLitellmProviderMeta,
  modelFactCandidateKeys,
  replaceCatalogDefaultModels,
  replaceCatalogProviderBridge,
  replaceCatalogRules,
  replaceInstalledModelFacts,
  replaceLitellmProviderMeta,
  replaceModelSelector,
  resolveCatalogModelId,
  setCatalogSessionProvider,
  startingModel,
} from '../src/model-facts';

beforeEach(() => {
  replaceModelSelector(null);
  replaceCatalogDefaultModels({});
  replaceCatalogProviderBridge({});
  replaceCatalogRules({});
  replaceInstalledModelFacts({});
  setCatalogSessionProvider('');
});

describe('model facts: host keys and id resolution', () => {
  it('a host with no prefix contributes only its alias spelling', () => {
    replaceCatalogRules({ hosts: { zh: { prefix: '', match: '.*', aliasPrefix: 'mk.' } } });
    setCatalogSessionProvider('zh');
    assert.deepEqual(modelFactCandidateKeys('zeta-a').slice(0, 2), ['mk.zeta-a', 'zeta-a']);
  });

  it('rejects an empty or non-string id', () => {
    assert.equal(resolveCatalogModelId('  '), undefined);
    assert.equal(resolveCatalogModelId(7 as unknown as string), undefined);
  });

  it("skips a gateway's row for a host key, but keeps own, provider-less and non-gateway rows", () => {
    replaceCatalogProviderBridge({ zs: ['zsl'], gw: ['gwl'] });
    replaceCatalogRules({ hosts: { zs: { prefix: 'pre/', match: '.*' } }, open: ['gw'] });
    setCatalogSessionProvider('zs');
    replaceInstalledModelFacts({
      'pre/zeta-g': { provider: 'gwl' }, 'zeta-g': {},
      'pre/zeta-own': { provider: 'zsl' },
      'pre/zeta-none': {},
      'pre/zeta-other': { provider: 'elsewhere', publishedId: 'Pre/Zeta-Other' },
    } as never);
    assert.equal(resolveCatalogModelId('zeta-g'), 'zeta-g');
    assert.equal(resolveCatalogModelId('zeta-own'), 'pre/zeta-own');
    assert.equal(resolveCatalogModelId('zeta-none'), 'pre/zeta-none');
    assert.equal(resolveCatalogModelId('zeta-other'), 'Pre/Zeta-Other');
    assert.equal(resolveCatalogModelId('zeta-missing'), undefined);
  });
});

describe('model facts: metadata, wire ids, start model', () => {
  it('provider metadata needs a slug', () => {
    replaceLitellmProviderMeta({ zl: { displayName: 'Zeta' } });
    assert.equal(lookupLitellmProviderMeta(''), undefined);
    assert.deepEqual(lookupLitellmProviderMeta('zl'), { displayName: 'Zeta' });
  });

  it('a bridged row with no provider keeps its whole key as the wire id', () => {
    replaceCatalogProviderBridge({ zp: [''] });
    replaceInstalledModelFacts({ 'zeta-np': { mode: 'chat' } } as never);
    assert.deepEqual(catalogModelsForDetectedProvider('zp'), ['zeta-np']);
  });

  it('with no catalog at all the built-in fallback is used', () => {
    const id = startingModel('zeta-nobody');
    assert.equal(typeof id, 'string');
    assert.ok(id.length > 0);
  });
});
