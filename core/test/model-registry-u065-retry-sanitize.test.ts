/**
 * U065 — model-list fetch hardening (sanitize + retry) for capability refresh.
 */
import { describe, it, before, after, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'http';
import type { AddressInfo } from 'net';

import {
  sanitizeHeaderValue,
  refreshAdvertisedModelCapabilities,
  modelListRetryHooks,
} from '../src/model-registry';
import type { ProviderConfig } from '../src/types';

describe('sanitizeHeaderValue — CRLF/NUL header-injection defense (U065)', () => {
  it('strips CR, LF, and NUL bytes', () => {
    assert.equal(sanitizeHeaderValue('sk-test\r\nX-Evil: 1'), 'sk-testX-Evil: 1');
    assert.equal(sanitizeHeaderValue('a\rb\nc\x00d'), 'abcd');
  });

  it('passes a clean value through unchanged', () => {
    assert.equal(sanitizeHeaderValue('sk-ant-abc123'), 'sk-ant-abc123');
  });

  it('returns an empty string for a nullish value', () => {
    assert.equal(sanitizeHeaderValue(undefined), '');
    // @ts-expect-error — defensive: a non-string must not become "undefined"
    assert.equal(sanitizeHeaderValue(null), '');
  });
});

describe('refreshAdvertisedModelCapabilities — header-injection neutralized', () => {
  let server: http.Server;
  let port: number;
  let lastHeaders: http.IncomingHttpHeaders = {};

  before(async () => {
    server = http.createServer(async (req, res) => {
      for await (const _ of req) { /* drain */ }
      lastHeaders = req.headers;
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'gpt-4o', object: 'model' }] }));
    });
    await new Promise<void>(r => server.listen(0, '127.0.0.1', () => r()));
    port = (server.address() as AddressInfo).port;
  });
  after(() => server.close());

  it('sends a sanitized Authorization header and no injected header', async () => {
    const cfg = {
      provider: 'openai',
      baseUrl: `http://127.0.0.1:${port}`,
      apiKey: 'sk-test\r\nX-Evil: pwned',
    } as ProviderConfig;
    const result = await refreshAdvertisedModelCapabilities(cfg);
    assert.deepEqual(result.advertised.map(m => m.id), ['gpt-4o']);
    assert.equal(lastHeaders['x-evil'], undefined);
    assert.equal(lastHeaders.authorization, 'Bearer sk-testX-Evil: pwned');
  });
});

describe('refreshAdvertisedModelCapabilities — transient-failure retry (U065)', () => {
  let server: http.Server;
  let port: number;
  let attempts = 0;

  const cfg = (): ProviderConfig => ({
    provider: 'openai',
    baseUrl: `http://127.0.0.1:${port}`,
    apiKey: 'sk-x',
  } as ProviderConfig);

  beforeEach(() => {
    attempts = 0;
    modelListRetryHooks.random = () => 0;
    modelListRetryHooks.sleep = async () => {};
  });

  afterEach(() => {
    modelListRetryHooks.random = Math.random;
    modelListRetryHooks.sleep = (ms: number) => new Promise(r => setTimeout(r, ms));
  });

  before(async () => {
    server = http.createServer(async (req, res) => {
      attempts++;
      for await (const _ of req) { /* drain */ }
      if (attempts < 3) {
        res.writeHead(503, { 'Retry-After': '0' });
        res.end();
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ data: [{ id: 'gpt-4o' }] }));
    });
    await new Promise<void>(r => server.listen(0, '127.0.0.1', () => r()));
    port = (server.address() as AddressInfo).port;
  });
  after(() => server.close());

  it('retries transient 503 and succeeds', async () => {
    const result = await refreshAdvertisedModelCapabilities(cfg());
    assert.equal(attempts, 3);
    assert.deepEqual(result.advertised.map(m => m.id), ['gpt-4o']);
  });

  it('gives up after the max attempts on a persistent 503', async () => {
    server.removeAllListeners('request');
    server.on('request', async (req, res) => {
      attempts++;
      for await (const _ of req) { /* drain */ }
      res.writeHead(503);
      res.end();
    });
    await assert.rejects(() => refreshAdvertisedModelCapabilities(cfg()));
    assert.equal(attempts, 3);
  });
});