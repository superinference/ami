import { describe, it, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'http';
import {
  refreshAdvertisedModelCapabilities, listModelsDiagnostic, modelListRetryHooks, modelStringsInitHooks,
} from '../src/model-registry';

type Handler = (req: http.IncomingMessage, res: http.ServerResponse) => void;
const servers: http.Server[] = [];
after(() => { for (const s of servers) s.close(); });
async function serve(handler: Handler): Promise<string> {
  const s = http.createServer(handler);
  servers.push(s);
  await new Promise<void>((r) => s.listen(0, '127.0.0.1', () => r()));
  return `http://127.0.0.1:${(s.address() as { port: number }).port}`;
}

describe('model list fetch edge paths', () => {
  it('a body without data yields no models; entries without ids stringify to empty', async () => {
    const empty = await serve((_q, res) => { res.end('{}'); });
    assert.deepEqual((await refreshAdvertisedModelCapabilities({ baseUrl: empty, model: 'm', provider: 'openai' } as never, new AbortController().signal)).advertised, []);
    const noId = await serve((_q, res) => { res.end('{"data":[{"owned_by":1}]}'); });
    const r = await refreshAdvertisedModelCapabilities({ baseUrl: noId, model: 'm', provider: 'openai' } as never, new AbortController().signal);
    assert.deepEqual(r.advertised, [{ id: '', name: '', owned_by: undefined }]);
  });

  it('retries a 503 with the real sleep honoring Retry-After', async () => {
    let hits = 0;
    const url = await serve((_q, res) => {
      hits++;
      if (hits === 1) { res.statusCode = 503; res.setHeader('Retry-After', '1'); res.end('busy'); return; }
      res.end('{"data":[{"id":"a"}]}');
    });
    const r = await refreshAdvertisedModelCapabilities({ baseUrl: url, model: 'm', provider: 'openai' } as never, new AbortController().signal);
    assert.equal(hits, 2);
    assert.equal(r.advertised[0]!.id, 'a');
  });

  it('uses jittered backoff without Retry-After', async () => {
    let hits = 0;
    const url = await serve((_q, res) => {
      hits++;
      if (hits === 1) { res.statusCode = 429; res.end('{}'); return; }
      res.end('{"data":[]}');
    });
    const sleep = mock.method(modelListRetryHooks, 'sleep', async () => {});
    try {
      await refreshAdvertisedModelCapabilities({ baseUrl: url, model: 'm', provider: 'openai' } as never, new AbortController().signal);
      assert.equal(sleep.mock.callCount(), 1);
      assert.ok((sleep.mock.calls[0]!.arguments[0] as number) > 0);
    } finally { sleep.mock.restore(); }
  });

  it('rejects with Timeout when the server never answers', async () => {
    const url = await serve(() => { /* hang */ });
    const prev = process.env.SI_MODEL_LIST_TIMEOUT_MS;
    process.env.SI_MODEL_LIST_TIMEOUT_MS = '50';
    try {
      await assert.rejects(
        refreshAdvertisedModelCapabilities({ baseUrl: url, model: 'm', provider: 'openai' } as never, new AbortController().signal),
        /Timeout/,
      );
    } finally {
      if (prev === undefined) delete process.env.SI_MODEL_LIST_TIMEOUT_MS; else process.env.SI_MODEL_LIST_TIMEOUT_MS = prev;
    }
  });

  it('rejects when the response stream is cut mid-body', async () => {
    const url = await serve((_q, res) => {
      res.writeHead(200, { 'Content-Length': '100' });
      res.write('{"data":');
      setTimeout(() => res.socket?.destroy(), 10);
    });
    const sleep = mock.method(modelListRetryHooks, 'sleep', async () => {});
    try {
      await assert.rejects(refreshAdvertisedModelCapabilities({ baseUrl: url, model: 'm', provider: 'openai' } as never, new AbortController().signal));
    } finally { sleep.mock.restore(); }
  });

  it('google never refreshes over the OpenAI-compatible path', async () => {
    await assert.rejects(
      refreshAdvertisedModelCapabilities({ baseUrl: 'http://127.0.0.1:1', model: 'm', provider: 'google' } as never),
      /baseUrl is required/,
    );
  });
});

describe('https and validateModel', () => {
  it('uses the https client for an https base URL', async () => {
    const url = await serve((_q, res) => { res.end('{}'); });
    await assert.rejects(refreshAdvertisedModelCapabilities({ baseUrl: url.replace('http:', 'https:'), model: 'm', provider: 'openai' } as never, new AbortController().signal));
  });
  it('validateModel caches a catalog model with no base URL', async () => {
    const { validateModel } = await import('../src/model-registry');
    const { mergeInstalledModelFacts } = await import('../src/model-facts');
    const id = 'gap-test-model-zz';
    mergeInstalledModelFacts({ [id]: { mode: 'chat' } as never });
    const r = await validateModel({ model: id, apiKey: 'k' } as never, id);
    assert.equal(r.valid, true);
  });
});

describe('listModelsDiagnostic', () => {
  it('awaits the Bedrock profile barrier', async () => {
    const hook = mock.method(modelStringsInitHooks, 'resolveBedrockProfiles', async () => []);
    try {
      const r = await listModelsDiagnostic({ model: 'm', provider: 'amazon-bedrock', apiKey: 'k-gap-test' } as never);
      assert.ok(Array.isArray(r.models));
      assert.ok(hook.mock.callCount() >= 1);
    } finally { hook.mock.restore(); }
  });

  it('a live refresh note replaces the empty-catalog diagnostic', async () => {
    const url = await serve((_q, res) => { res.end('{"data":[]}'); });
    const r = await listModelsDiagnostic({ baseUrl: url, model: 'm', provider: 'no-such-provider-zz' } as never, new AbortController().signal);
    assert.equal(r.diagnostic, 'The model list endpoint returned an empty model list.');
  });
});
