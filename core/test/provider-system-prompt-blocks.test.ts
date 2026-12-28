/**
 * What the system prompt looks like on the wire. The part that does not change is its
 * own cached block on the Anthropic path, so a new session, a compaction or a sibling
 * agent reads it from the cache; the separator used to split it is never sent.
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'node:http';
import * as zlib from 'node:zlib';
import type { AddressInfo } from 'node:net';
import { streamChatCompletion, SYSTEM_PROMPT_DYNAMIC_BOUNDARY } from '../src/provider';
import type { Message, ProviderConfig, ToolDefinition } from '../src/types';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';

installBakedCatalogForCoreTests();

type Block = { type: string; text?: string; cache_control?: unknown };
type Body = { system?: Block[]; tools?: Array<{ cache_control?: unknown }>; messages: Array<{ content: string | Block[] }> };

const tool: ToolDefinition = { name: 'noop', description: 'does nothing', inputSchema: { type: 'object', properties: {} }, isReadOnly: true, async execute() { return { output: '', isError: false }; } };

/** Runs one turn against a mock server and returns the body it received. */
async function send(config: (url: string) => ProviderConfig, messages: Message[]): Promise<string> {
  let seen = '';
  const server = http.createServer((req, res) => {
    const parts: Buffer[] = [];
    req.on('data', (c: Buffer) => parts.push(c));
    req.on('end', () => {
      const raw = Buffer.concat(parts);
      seen = (req.headers['content-encoding'] === 'gzip' ? zlib.gunzipSync(raw) : raw).toString('utf8');
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end('{"error":{"type":"invalid_request_error","message":"captured"}}');
    });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  try {
    for await (const _ of streamChatCompletion(config(`http://127.0.0.1:${(server.address() as AddressInfo).port}`), messages, [tool], new AbortController().signal)) { /* drain */ }
  } finally {
    server.closeAllConnections();
    await new Promise<void>((r) => server.close(() => r()));
  }
  return seen;
}

const anthropic = (url: string): ProviderConfig => ({ provider: 'anthropic', apiKey: 'test-key', baseUrl: `${url}/v1`, model: 'zeta-model', maxTokens: 1000, contextWindow: 200_000 });
const history: Message[] = [
  { role: 'system', content: `You are a test assistant.${SYSTEM_PROMPT_DYNAMIC_BOUNDARY}Today is a test day.` },
  { role: 'user', content: 'first question' },
  { role: 'assistant', content: 'first answer' },
  { role: 'user', content: 'second question' },
  { role: 'assistant', content: 'second answer' },
  { role: 'user', content: 'third question' },
];
const marks = (v: unknown): number => JSON.stringify(v).split('"cache_control"').length - 1;

describe('system prompt on the Anthropic path', () => {
  it('sends the unchanging part as its own cached block, and no separator', async () => {
    const text = await send(anthropic, history);
    const body = JSON.parse(text) as Body;
    assert.deepEqual(body.system?.map((b) => [b.text, !!b.cache_control]), [['You are a test assistant.', true], ['Today is a test day.', false]]);
    assert.ok(!text.includes('DYNAMIC_CONTEXT'), 'the separator is not sent');
  });

  it('spends its four cache marks on tools, system and the last two turns', async () => {
    const body = JSON.parse(await send(anthropic, history)) as Body;
    assert.equal(marks(body), 4);
    assert.equal(marks(body.tools), 1);
    assert.equal(marks(body.messages[0]), 0, 'the first message needs no mark once the system prompt has one');
  });

  it('caches a system prompt with no changing part whole', async () => {
    const body = JSON.parse(await send(anthropic, [{ role: 'system', content: 'Only this.' }, { role: 'user', content: 'hi' }])) as Body;
    assert.deepEqual(body.system?.map((b) => [b.text, !!b.cache_control]), [['Only this.', true]]);
  });

  it('sends the same blocks unmarked when caching is off', async () => {
    const body = JSON.parse(await send((u) => ({ ...anthropic(u), skipCacheWrite: true }), history)) as Body;
    assert.deepEqual(body.system?.map((b) => [b.text, !!b.cache_control]), [['You are a test assistant.', false], ['Today is a test day.', false]]);
    assert.equal(marks(body), 0);
  });
});

describe('system prompt elsewhere', () => {
  it('reaches Google without the separator', async () => {
    const text = await send((u) => ({ provider: 'google', apiKey: 'test-key', baseUrl: `${u}/v1beta`, model: 'zeta-model', maxTokens: 1000 }), history);
    assert.ok(text.includes('You are a test assistant.') && text.includes('Today is a test day.'));
    assert.ok(!text.includes('DYNAMIC_CONTEXT'));
  });
});
