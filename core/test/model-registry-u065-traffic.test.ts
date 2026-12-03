/**
 * U065 — essential-traffic-only opt-out before live capability refresh.
 */
import { describe, it, before, after, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'http';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import {
  listModels,
  listModelsDiagnostic,
  refreshAdvertisedModelCapabilities,
} from '../src/model-registry';
import type { ProviderConfig } from '../src/types';

describe('capability refresh honors essential-traffic-only (U065)', () => {
  let server: http.Server;
  let port: number;
  let requestCount = 0;
  const ENV = 'SUPERINFERENCE_DISABLE_NONESSENTIAL_TRAFFIC';
  let prev: string | undefined;

  before(async () => {
    server = http.createServer(async (req, res) => {
      requestCount++;
      for await (const _ of req) { /* drain */ }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'gpt-from-network' }] }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', () => resolve()));
    port = (server.address() as { port: number }).port;
  });

  after(() => {
    server.close();
    installBakedCatalogForCoreTests();
  });

  beforeEach(() => {
    requestCount = 0;
    prev = process.env[ENV];
  });
  afterEach(() => {
    if (prev === undefined) delete process.env[ENV];
    else process.env[ENV] = prev;
  });

  const cfg = (): ProviderConfig => ({
    baseUrl: `http://127.0.0.1:${port}/v1`,
    apiKey: 'test-key',
    provider: 'openai',
  } as ProviderConfig);

  it('listModels never hits the network (catalog only)', async () => {
    process.env[ENV] = '1';
    const models = await listModels(cfg());
    assert.equal(requestCount, 0);
    assert.ok(models.length > 0);
    assert.ok(!models.some(m => m.id === 'gpt-from-network'));
  });

  it('listModelsDiagnostic surfaces the skip message under the opt-out', async () => {
    process.env[ENV] = '1';
    const res = await listModelsDiagnostic(cfg());
    assert.equal(requestCount, 0);
    assert.ok(res.models.length > 0);
    assert.match(String(res.diagnostic), /nonessential network traffic is disabled/i);
  });

  it('refreshAdvertisedModelCapabilities rejects under the opt-out', async () => {
    process.env[ENV] = '1';
    await assert.rejects(() => refreshAdvertisedModelCapabilities(cfg()), /nonessential/);
    assert.equal(requestCount, 0);
  });

  it('refresh hits the network when the opt-out is NOT set', async () => {
    delete process.env[ENV];
    const result = await refreshAdvertisedModelCapabilities(cfg());
    assert.ok(requestCount > 0);
    assert.ok(result.advertised.some(m => m.id === 'gpt-from-network'));
  });

  it('listModelsDiagnostic triggers refresh (catalog list unchanged)', async () => {
    delete process.env[ENV];
    const res = await listModelsDiagnostic(cfg());
    assert.ok(requestCount > 0);
    assert.ok(res.models.length > 0);
    assert.ok(!res.models.some(m => m.id === 'gpt-from-network'));
    assert.equal(res.diagnostic, null);
  });

  it('honors the Claude-compatible alias env var', async () => {
    const alias = 'CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC';
    const prevAlias = process.env[alias];
    process.env[alias] = 'true';
    delete process.env[ENV];
    try {
      await assert.rejects(() => refreshAdvertisedModelCapabilities(cfg()), /nonessential/);
      assert.equal(requestCount, 0);
    } finally {
      if (prevAlias === undefined) delete process.env[alias];
      else process.env[alias] = prevAlias;
    }
  });

  it('reports skip when catalog is empty for the provider', async () => {
    process.env[ENV] = '1';
    replaceInstalledModelFacts({});
    const res = await listModelsDiagnostic({
      baseUrl: `http://127.0.0.1:${port}/v1`,
      apiKey: 'k',
      provider: 'unknownprov',
    } as ProviderConfig);
    assert.equal(requestCount, 0);
    assert.equal(res.models.length, 0);
    assert.match(String(res.diagnostic), /nonessential/i);
    replaceInstalledModelFacts({});
  });
});