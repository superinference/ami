/**
 * Thinking blocks are kept for the assistant trajectory and sent back.
 *
 * The reference's rule (query.ts): thinking blocks must be preserved for the duration
 * of an assistant trajectory — the turn, and when it calls a tool, its tool_result
 * and the following assistant message — unmodified, with their signatures. AMI kept
 * only the thinking TEXT for display and dropped the block, so every follow-up after
 * a tool call went out without the model's own reasoning (and, on budget-thinking
 * models, without the thinking block Anthropic requires before tool_use).
 *
 * Guards that keep a sent block valid (each a reference safeguard):
 *  - only complete blocks (signed, or redacted data) are kept;
 *  - blocks are sent only when the request itself carries Anthropic thinking;
 *  - blocks go back only to the model that wrote them (signatures are model-bound);
 *  - an assistant message with nothing but thinking is never sent with it.
 *
 * Real requests through the Anthropic SDK to a local mock server.
 */
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'node:http';
import type { AddressInfo } from 'node:net';
import { streamChatCompletion } from '../src/provider';
import { ThinkingBlockAccumulator, thinkingScope } from '../src/thinking-blocks';
import type { Message, ProviderConfig, StreamChunk, ThinkingBlock, ThinkingConfig } from '../src/types';

const MODEL = 'claude-opus-4-6';
const OTHER = 'claude-sonnet-4-6';
const ON: ThinkingConfig = { enabled: true, level: 'high' };

const events = (list: Array<Record<string, unknown>>): string =>
  list.map((e) => `event: ${e.type}\ndata: ${JSON.stringify(e)}\n\n`).join('');

const THINK_THEN_TOOL = events([
  { type: 'message_start', message: { id: 'm1', type: 'message', role: 'assistant', model: MODEL, content: [], stop_reason: null, stop_sequence: null, usage: { input_tokens: 10, output_tokens: 1 } } },
  { type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: '', signature: '' } },
  { type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'I should list ' } },
  { type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'the files.' } },
  { type: 'content_block_delta', index: 0, delta: { type: 'signature_delta', signature: 'SIG-1' } },
  { type: 'content_block_stop', index: 0 },
  { type: 'content_block_start', index: 1, content_block: { type: 'redacted_thinking', data: 'ENC-1' } },
  { type: 'content_block_stop', index: 1 },
  { type: 'content_block_start', index: 2, content_block: { type: 'tool_use', id: 'toolu_1', name: 'bash', input: {} } },
  { type: 'content_block_delta', index: 2, delta: { type: 'input_json_delta', partial_json: '{"command":"ls"}' } },
  { type: 'content_block_stop', index: 2 },
  { type: 'message_delta', delta: { stop_reason: 'tool_use', stop_sequence: null }, usage: { output_tokens: 20 } },
  { type: 'message_stop' },
]);

const TEXT = events([
  { type: 'message_start', message: { id: 'm2', type: 'message', role: 'assistant', model: MODEL, content: [], stop_reason: null, stop_sequence: null, usage: { input_tokens: 10, output_tokens: 1 } } },
  { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
  { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'done' } },
  { type: 'content_block_stop', index: 0 },
  { type: 'message_delta', delta: { stop_reason: 'end_turn', stop_sequence: null }, usage: { output_tokens: 2 } },
  { type: 'message_stop' },
]);

let server: http.Server;
let baseUrl = '';
let reply = TEXT;
const bodies: Array<{ messages: Array<{ role: string; content: unknown }> }> = [];
const saved: Record<string, string | undefined> = {};

before(async () => {
  for (const k of ['ANTHROPIC_VERTEX_PROJECT_ID', 'CLAUDE_CODE_USE_VERTEX', 'CLAUDE_CODE_USE_BEDROCK', 'AMI_DISABLE_THINKING', 'CLAUDE_CODE_DISABLE_THINKING']) {
    saved[k] = process.env[k];
    delete process.env[k];
  }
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
  baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});
after(() => {
  server.close();
  for (const [k, v] of Object.entries(saved)) if (v === undefined) delete process.env[k]; else process.env[k] = v;
});

const KEY = 'sk-ant-test';
const configFor = (model: string, apiKey = KEY): ProviderConfig => ({ provider: 'anthropic', apiKey, baseUrl, model, maxTokens: 2000, contextWindow: 200_000 });

async function call(model: string, messages: Message[], thinking: ThinkingConfig | undefined, sse = TEXT, apiKey = KEY): Promise<StreamChunk[]> {
  reply = sse;
  const config = configFor(model, apiKey);
  const out: StreamChunk[] = [];
  for await (const c of streamChatCompletion(config, messages, [], new AbortController().signal, { thinking })) out.push(c);
  assert.ok(!out.some((c) => c.type === 'error'), JSON.stringify(out.find((c) => c.type === 'error')));
  return out;
}

// The turn was produced under MODEL with KEY at this endpoint.
const toolTurn = (model: string, thinking: ThinkingBlock[]): Message[] => [
  { role: 'user', content: 'list files' },
  { role: 'assistant', content: null, model, thinking, thinkingScope: thinkingScope(configFor(model)), tool_calls: [{ id: 'toolu_1', type: 'function', function: { name: 'bash', arguments: '{"command":"ls"}' } }] },
  { role: 'tool', tool_call_id: 'toolu_1', content: 'a.txt' },
];

const sentAssistant = () => bodies.at(-1)!.messages.find((m) => m.role === 'assistant')!.content as Array<Record<string, unknown>>;

describe('streaming keeps complete thinking blocks', () => {
  it('a signed block and a redacted block are collected, in order', async () => {
    const chunks = await call(MODEL, [{ role: 'user', content: 'list files' }], ON, THINK_THEN_TOOL);
    const acc = new ThinkingBlockAccumulator();
    for (const c of chunks) acc.add(c);
    assert.deepEqual(acc.blocks(), [
      { text: 'I should list the files.', signature: 'SIG-1' },
      { text: '', redactedData: 'ENC-1' },
    ]);
  });

  it('a block that never received its signature is not kept', () => {
    const acc = new ThinkingBlockAccumulator();
    acc.add({ type: 'thinking_delta', text: 'half a thought', thinkingBlockId: '0' });
    assert.deepEqual(acc.blocks(), []);
  });
});

describe('thinking blocks go back within the trajectory', () => {
  it('signed and redacted blocks precede the tool call they led to', async () => {
    await call(MODEL, toolTurn(MODEL, [{ text: 'plan', signature: 'SIG-1' }, { text: '', redactedData: 'ENC-1' }]), ON);
    const content = sentAssistant();
    assert.deepEqual(content[0], { type: 'thinking', thinking: 'plan', signature: 'SIG-1' });
    assert.deepEqual(content[1], { type: 'redacted_thinking', data: 'ENC-1' });
    assert.equal(content[2]!.type, 'tool_use');
  });

  it('not sent when the request carries no thinking', async () => {
    await call(MODEL, toolTurn(MODEL, [{ text: 'plan', signature: 'SIG-1' }]), { enabled: false, level: 'off' });
    assert.ok(!sentAssistant().some((b) => b.type === 'thinking'));
  });

  it('not sent to a different model (signatures are model-bound)', async () => {
    await call(OTHER, toolTurn(MODEL, [{ text: 'plan', signature: 'SIG-1' }]), ON);
    assert.ok(!sentAssistant().some((b) => b.type === 'thinking'));
  });

  it('not sent under a different credential, same model (signatures are key-bound)', async () => {
    await call(MODEL, toolTurn(MODEL, [{ text: 'plan', signature: 'SIG-1' }]), ON, TEXT, 'sk-ant-other-account');
    assert.ok(!sentAssistant().some((b) => b.type === 'thinking'));
  });

  it('not sent when the message carries no scope (unknown origin)', async () => {
    const turn = toolTurn(MODEL, [{ text: 'plan', signature: 'SIG-1' }]);
    delete (turn[1] as { thinkingScope?: string }).thinkingScope;
    await call(MODEL, turn, ON);
    assert.ok(!sentAssistant().some((b) => b.type === 'thinking'));
  });

  it('an unsigned block is never sent', async () => {
    await call(MODEL, toolTurn(MODEL, [{ text: 'half' }]), ON);
    assert.ok(!sentAssistant().some((b) => b.type === 'thinking'));
  });

  it('a thinking-only assistant message is not sent with its thinking', async () => {
    await call(MODEL, [
      { role: 'user', content: 'hi' },
      { role: 'assistant', content: '', model: MODEL, thinking: [{ text: 'plan', signature: 'SIG-1' }], thinkingScope: thinkingScope(configFor(MODEL)) },
      { role: 'user', content: 'again' },
    ], ON);
    const assistant = bodies.at(-1)!.messages.find((m) => m.role === 'assistant');
    const blocks = Array.isArray(assistant?.content) ? assistant!.content as Array<Record<string, unknown>> : [];
    assert.ok(!blocks.some((b) => b.type === 'thinking'));
  });
});

// Stream parts as the SDKs could emit them, from a fake streamText: the edge shapes a
// real server rarely produces still map cleanly.
describe('thinking parts from the stream, edge shapes', () => {
  const fake = (parts: Array<Record<string, unknown>>) => () => ({ stream: (async function* () { for (const p of parts) yield p; })() });
  async function chunksOf(parts: Array<Record<string, unknown>>): Promise<StreamChunk[]> {
    const out: StreamChunk[] = [];
    const cfg: ProviderConfig = { baseUrl: 'http://127.0.0.1:1', apiKey: 'k', model: 'test-model' };
    for await (const c of streamChatCompletion(cfg, [{ role: 'user', content: 'hi' }], [], new AbortController().signal, { streamTextImpl: fake(parts) as never })) out.push(c);
    return out;
  }

  it('a reasoning delta without a block id carries none; a non-string signature is ignored', async () => {
    const chunks = await chunksOf([
      { type: 'reasoning-delta', text: 'loose' },
      { type: 'reasoning-delta', id: '0', text: '', providerMetadata: { anthropic: { signature: 7 } } },
      { type: 'reasoning-delta', id: '1', text: '', providerMetadata: { anthropic: { signature: '' } } },
    ]);
    const thinking = chunks.filter((c) => c.type === 'thinking_delta');
    assert.equal(thinking[0]!.thinkingBlockId, undefined);
    assert.equal(thinking[0]!.text, 'loose');
    assert.equal(thinking[1]!.thinkingBlockId, '0');
    assert.equal(thinking[1]!.signature, undefined);
    assert.equal(thinking[2]!.signature, undefined);
  });

  it('a reasoning delta with no text yields empty text', async () => {
    const chunks = await chunksOf([{ type: 'reasoning-delta', id: '0' }]);
    assert.equal(chunks.find((c) => c.type === 'thinking_delta')!.text, '');
  });

  it('a redacted block without an id is still kept, under an empty id', async () => {
    const chunks = await chunksOf([{ type: 'reasoning-start', providerMetadata: { anthropic: { redactedData: 'ENC' } } }]);
    const t = chunks.find((c) => c.type === 'thinking_delta')!;
    assert.equal(t.thinkingBlockId, '');
    assert.equal(t.redactedData, 'ENC');
  });

  it('a tool call without a signature carries none', async () => {
    const chunks = await chunksOf([{ type: 'tool-call', toolCallId: 'c', toolName: 'bash', input: {} }]);
    assert.ok(!('thoughtSignature' in chunks.find((c) => c.type === 'tool_call_delta')!.toolCall!));
  });
});
