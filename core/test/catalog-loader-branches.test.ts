/** Catalog loader, successor/retirement messages and capability-refresh failures, on rows the test owns. */
import { after, afterEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { installCatalogRows, installProviderBridge, installProviderEndpoints } from '../src/catalog-install';
import {
  catalogModelsForDetectedProvider,
  installedCatalogModelIds,
  lookupLitellmProviderMeta,
  replaceCatalogProviderBridge,
  replaceInstalledModelFacts,
} from '../src/model-facts';
import { getAvailableContextUpgrade, getModelDeprecationWarning } from '../src/model-capabilities-get-available-context-upgrade';
import { refreshAdvertisedModelCapabilities } from '../src/model-registry';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';

afterEach(() => installBakedCatalogForCoreTests());

describe('catalog loader tolerates partial files', () => {
  it('skips rows that are not objects', () => {
    installCatalogRows({ a: { litellm_provider: 'p' }, b: null, c: 'text', d: [1] });
    assert.deepEqual(installedCatalogModelIds(), ['a']);
  });
  it('a bridge without default models or rules, and a section that is not a list', () => {
    installCatalogRows({ a: { litellm_provider: 'p', mode: 'chat' } });
    installProviderBridge({ _comment: 'x', p: ['p'], broken: 'no' });
    assert.deepEqual(catalogModelsForDetectedProvider('p'), ['a']);
  });
  it('an endpoints file with no providers, and a provider with no endpoint list', () => {
    installProviderEndpoints({});
    assert.equal(lookupLitellmProviderMeta('p'), undefined);
    installProviderEndpoints({ providers: { p: { url: 'u' } } });
    assert.equal(lookupLitellmProviderMeta('p')?.chatCompletions, false);
    assert.equal(lookupLitellmProviderMeta('p')?.responses, false);
  });
});

describe('larger-context successor and retirement warning', () => {
  const install = () => {
    replaceCatalogProviderBridge({ p: ['p'] });
    replaceInstalledModelFacts({
      small: { provider: 'p', contextWindow: 200_000, successor: 'big' },
      big: { provider: 'p', contextWindow: 1_000_000 },
      same: { provider: 'p', contextWindow: 200_000, successor: 'small' },
      alone: { provider: 'p', contextWindow: 200_000 },
      old: { provider: 'p', deprecationDate: '2030-13-02' },
      older: { provider: 'p', deprecationDate: 'soon', successor: 'big' },
    });
  };
  it('offers only a successor with more room', () => {
    install();
    assert.deepEqual(getAvailableContextUpgrade('small'), { alias: 'big', name: 'big', multiplier: 5 });
    assert.equal(getAvailableContextUpgrade('small', 900_000)?.multiplier, 2);
    for (const id of ['same', 'alone', 'big', '', null]) assert.equal(getAvailableContextUpgrade(id), null, String(id));
  });
  it('words the date and the replacement from the row', () => {
    install();
    assert.match(getModelDeprecationWarning('old')!, /13 2, 2030.*newer model/);
    assert.match(getModelDeprecationWarning('older')!, /retired on soon\. Consider switching to /);
    assert.equal(getModelDeprecationWarning('alone'), null);
    assert.equal(getModelDeprecationWarning(''), null);
  });
});

describe('capability refresh failures', () => {
  const server = http.createServer((_req, res) => { res.writeHead(200); res.end('not json'); });
  after(() => server.close());

  it('refuses without a base URL', async () => {
    await assert.rejects(
      refreshAdvertisedModelCapabilities({ provider: 'openai', model: 'm', apiKey: 'k', baseUrl: '' } as never),
      /baseUrl is required/,
    );
  });
  it('reports a body that is not JSON', async () => {
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()));
    const port = (server.address() as { port: number }).port;
    await assert.rejects(
      refreshAdvertisedModelCapabilities({ provider: 'openai-compatible', model: 'm', apiKey: 'k', baseUrl: `http://127.0.0.1:${port}/v1` } as never),
      /Invalid JSON/,
    );
  });
});
