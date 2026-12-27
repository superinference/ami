// streamChatCompletion error parts: how the message is built from a status code,
// a message, a bare string or an opaque value, via the streamTextImpl seam.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { streamChatCompletion } from '../src/provider';
import type { ProviderConfig, StreamChunk } from '../src/types';

const CONFIG: ProviderConfig = { provider: 'openai', apiKey: 'k', model: 'zeta-stream-1', baseUrl: 'http://127.0.0.1:9/v1' };

async function errorFor(error: unknown): Promise<string | undefined> {
  const fake = () => ({ stream: (async function* () { yield { type: 'error', error }; })() });
  const out: StreamChunk[] = [];
  for await (const c of streamChatCompletion(CONFIG, [{ role: 'user', content: 'hi' }], [], new AbortController().signal, {
    streamTextImpl: fake as never,
  })) out.push(c);
  return out.find((c) => c.type === 'error')?.error;
}

describe('streamChatCompletion error parts', () => {
  it('a status code without a message falls back to the stringified error', async () => {
    const e = { statusCode: 502, toString: () => 'bad gateway' };
    assert.match((await errorFor(e))!, /^HTTP 502: bad gateway/);
  });

  it('a status code with a message uses the message', async () => {
    assert.match((await errorFor({ statusCode: 503, message: 'busy' }))!, /^HTTP 503: busy/);
  });

  it('no status: a message, a bare string, or the stringified value', async () => {
    assert.match((await errorFor({ message: 'plain' }))!, /plain/);
    assert.match((await errorFor('just text'))!, /just text/);
    assert.match((await errorFor({ toString: () => 'opaque' }))!, /opaque/);
  });
});
