/**
 * Proxy / mTLS / fresh-connection dispatchers when undici cannot be loaded
 * at all: each wrapper falls back to the plain fetch, and the cached
 * "no agent" result is reused on the next request.
 */
import { describe, it, before } from 'node:test';
import assert from 'node:assert/strict';
import { withProxyDispatcher, withFreshConnection } from '../src/provider-resolve-model';
import { proxyTransportHooks } from '../src/provider-record-network-trust-diagnostics';

const PEM = '-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n';

function recorder() {
  const inits: Array<Record<string, unknown> | undefined> = [];
  const f = (async (_i: unknown, init?: Record<string, unknown>) => { inits.push(init); return new Response('ok'); }) as unknown as typeof fetch;
  return { f, inits };
}

describe('dispatchers when undici is missing', () => {
  before(() => { proxyTransportHooks.importUndici = async () => { throw new Error('Cannot find module undici'); }; });

  it('proxy: no agent → plain fetch, twice (cached)', async () => {
    const { f, inits } = recorder();
    const wrapped = withProxyDispatcher(f, { HTTPS_PROXY: 'http://proxy.invalid:3128' })!;
    await wrapped('https://api.example.com/v1', {});
    await wrapped('https://api.example.com/v1', {});
    assert.equal(inits.length, 2);
    assert.equal(inits.every((i) => !i || !('dispatcher' in i)), true);
  });

  it('mTLS: no agent → plain fetch, twice (cached)', async () => {
    const { f, inits } = recorder();
    const wrapped = withProxyDispatcher(f, { AMI_CLIENT_CA: PEM })!;
    await wrapped('https://api.example.com/v1', {});
    await wrapped('https://api.example.com/v1', {});
    assert.equal(inits.length, 2);
    assert.equal(inits.every((i) => !i || !('dispatcher' in i)), true);
  });

  it('fresh connection: no agent → plain fetch', async () => {
    const { f, inits } = recorder();
    await withFreshConnection(f)('https://api.example.com/v1', {});
    assert.equal(inits.length, 1);
    assert.equal(inits[0] && 'dispatcher' in inits[0], false);
  });
});
