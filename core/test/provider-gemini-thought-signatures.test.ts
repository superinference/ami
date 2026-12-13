/**
 * Gemini 3 thought signatures ride with the function calls they belong to.
 *
 * Gemini 3 signs its reasoning on each functionCall part and expects that signature
 * back when the call is replayed. AMI rebuilt history without it, so the Google SDK
 * injected its `skip_thought_signature_validator` sentinel: the request passed, but the
 * model lost its own reasoning across every tool step. The signature is now kept on the
 * tool call and sent back under the same provider, endpoint, key and model only.
 *
 * Real requests through the Google SDK to a local mock Gemini server.
 */
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'node:http';
import type { AddressInfo } from 'node:net';
import { streamChatCompletion } from '../src/provider';
import { thinkingScope } from '../src/thinking-blocks';
import type { Message, ProviderConfig, StreamChunk } from '../src/types';
import { syntheticModel } from './helpers/catalog-pricing';

const MODEL = 'gemini-3.9-pro-ami-sig-test';
const SKIP = 'skip_thought_signature_validator';
const sse = (parts: unknown[], finishReason = 'STOP') => `data: ${JSON.stringify({
  candidates: [{ content: { role: 'model', parts }, finishReason }],
  usageMetadata: { promptTokenCount: 1, candidatesTokenCount: 1, totalTokenCount: 2 },
})}\n\n`;

let server: http.Server;
let baseUrl = '';
let reply = sse([{ text: 'ok' }]);
const bodies: Array<{ contents: Array<{ role: string; parts: Array<Record<string, unknown>> }> }> = [];

before(async () => {
  syntheticModel(MODEL, 'gemini', { reasoning: true, defaultThinkingLevel: 'medium', maxOutputTokens: 65_536 });
  server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      bodies.push(JSON.parse(raw));
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.end(reply);
    });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1beta`;
});
after(() => server.close());

const configFor = (apiKey = 'k1'): ProviderConfig => ({ provider: 'google', apiKey, baseUrl, model: MODEL, maxTokens: 1000, contextWindow: 1_000_000 });

async function call(messages: Message[], apiKey?: string): Promise<StreamChunk[]> {
  const out: StreamChunk[] = [];
  for await (const c of streamChatCompletion(configFor(apiKey), messages, [], new AbortController().signal, { thinking: { enabled: true, level: 'high' } })) out.push(c);
  assert.ok(!out.some((c) => c.type === 'error'), JSON.stringify(out.find((c) => c.type === 'error')));
  return out;
}

const history = (scope: string | undefined): Message[] => [
  { role: 'user', content: 'list files' },
  {
    role: 'assistant', content: null, model: MODEL, thinkingScope: scope,
    tool_calls: [{ id: 'c1', type: 'function', function: { name: 'bash', arguments: '{"command":"ls"}' }, thoughtSignature: 'SIG-G' }],
  },
  { role: 'tool', tool_call_id: 'c1', content: 'a.txt' },
];
const sentSignature = () => bodies.at(-1)!.contents.find((c) => c.role === 'model')!.parts.find((p) => 'functionCall' in p)!.thoughtSignature;

describe('Gemini thought signatures', () => {
  it('the stream carries the signature on its tool call', async () => {
    reply = sse([{ functionCall: { name: 'bash', args: { command: 'ls' } }, thoughtSignature: 'SIG-G' }]);
    const chunks = await call([{ role: 'user', content: 'list files' }]);
    reply = sse([{ text: 'ok' }]);
    const tc = chunks.find((c) => c.type === 'tool_call_delta')?.toolCall;
    assert.equal(tc?.thoughtSignature, 'SIG-G');
  });

  it('the replayed function call carries its own signature, not the skip sentinel', async () => {
    await call(history(thinkingScope(configFor())));
    assert.equal(sentSignature(), 'SIG-G');
  });

  it('under another key the signature is not replayed', async () => {
    await call(history(thinkingScope(configFor())), 'k2');
    assert.notEqual(sentSignature(), 'SIG-G');
  });

  it('a call without a known scope is not replayed with its signature', async () => {
    await call(history(undefined));
    assert.equal(sentSignature(), SKIP);
  });
});
