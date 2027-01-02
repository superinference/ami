/**
 * A stream that stops mid-reply is a failed request, not a finished one. A server that
 * closes it with `[DONE]` and only omits the finish reason is still a finished one.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { EMPTY_STREAM_ERROR, streamChatCompletion } from '../src/provider';
import { classifyError } from '../src/error-classifier';
import type { ProviderConfig, StreamChunk } from '../src/types';

const frame = (delta: object, finish: string | null = null) =>
  `data: ${JSON.stringify({ id: 'c', object: 'chat.completion.chunk', model: 'zeta-1', choices: [{ index: 0, delta, finish_reason: finish }] })}\n\n`;
const TEXT = frame({ role: 'assistant', content: 'half an ans' });
const CALL = frame({ role: 'assistant', tool_calls: [{ index: 0, id: 't1', type: 'function', function: { name: 'zeta', arguments: '{}' } }] });

async function ask(...parts: string[]): Promise<StreamChunk[]> {
  const server = http.createServer(async (req, res) => {
    for await (const _ of req) { /* drain */ }
    res.writeHead(200, { 'Content-Type': 'text/event-stream' });
    for (const part of parts) {
      res.write(part);
      await new Promise((r) => setTimeout(r, 5));
    }
    res.end();
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const config = { provider: 'openai', baseUrl: `http://127.0.0.1:${(server.address() as { port: number }).port}/v1`, apiKey: 'k', model: 'zeta-1' } as ProviderConfig;
  const out: StreamChunk[] = [];
  try {
    for await (const c of streamChatCompletion(config, [{ role: 'user', content: 'hi' }],
      [{ name: 'zeta', description: 'z', inputSchema: { type: 'object', properties: {} }, isReadOnly: true, execute: async () => { throw new Error('not run'); } }],
      new AbortController().signal)) out.push(c);
  } finally { server.close(); }
  return out;
}

const last = (out: StreamChunk[]) => out.at(-1)!;

describe('a reply cut off mid-stream', () => {
  it('is an error after the text that did arrive, and one worth retrying', async () => {
    const out = await ask(TEXT);
    assert.ok(out.some((c) => c.type === 'content_delta' && c.text === 'half an ans'));
    assert.equal(last(out).type, 'error');
    assert.match(last(out).error!, /cut off/);
    const classified = classifyError(last(out).error);
    assert.equal(classified.category, 'network_error');
    assert.equal(classified.retryable, true);
  });

  it('is complete when the server closed the stream and only left out the finish reason', async () => {
    // The marker arrives split across two writes.
    const out = await ask(TEXT, 'data: [DO', 'NE]\n\n');
    assert.deepEqual([last(out).type, last(out).finishReason], ['done', 'stop']);
  });

  it('reports a response with nothing in it as an empty stream, which is retried', async () => {
    const out = await ask('');
    assert.equal(out.length, 1);
    assert.equal(out[0].error, EMPTY_STREAM_ERROR);
  });

  it('keeps the turn going when a complete tool call arrived', async () => {
    const out = await ask(CALL);
    assert.ok(out.some((c) => c.type === 'tool_call_delta'));
    assert.equal(last(out).type, 'done');
  });
});
