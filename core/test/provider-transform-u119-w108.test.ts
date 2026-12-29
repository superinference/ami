import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';

import {
  stripUnavailableToolReferences,
  type UnavailableToolReferenceDiagnostics,
} from '../src/provider-transform';
import { streamChatCompletion } from '../src/provider';
import type { Message, StreamChunk, ToolDefinition } from '../src/types';

// ---------------------------------------------------------------------------
// U119 / w108 — strip references to tools no longer in the request's tool set.
// Gap: healOrphanedToolCalls only reconciles id-pairing; it never validates the
// referenced tool NAME against the available set, so a tool_call/tool_result for a
// disconnected MCP server or removed plugin tool is still forwarded to the provider
// (which rejects it). Mirrors the reference's stripUnavailableToolReferencesFromUserMessage.
// ---------------------------------------------------------------------------

const asmCall = (id: string, name: string): Message => ({
  role: 'assistant',
  content: null,
  tool_calls: [{ id, type: 'function', function: { name, arguments: '{}' } }],
});
const toolResult = (id: string, content = 'ok'): Message => ({
  role: 'tool',
  tool_call_id: id,
  content,
});

const contentOf = (m: Message) => String(m.content);

describe('stripUnavailableToolReferences — unit', () => {
  it('writes a call to an unavailable tool and its result as text, so neither is lost', () => {
    const msgs: Message[] = [{ role: 'user', content: 'go' }, asmCall('c1', 'ghost_mcp_tool'), toolResult('c1', 'ghost output')];
    const out = stripUnavailableToolReferences(msgs, new Set(['bash']));
    assert.deepEqual(out.map(m => m.role), ['user', 'assistant', 'user']);
    assert.equal((out[1] as { tool_calls?: unknown }).tool_calls, undefined);
    assert.equal(contentOf(out[1]!), '[I called ghost_mcp_tool with {}]');
    assert.equal(contentOf(out[2]!), '[Result of ghost_mcp_tool]\nghost output');
  });

  it('keeps available calls in place, with their results directly after the assistant turn', () => {
    const msgs: Message[] = [
      {
        role: 'assistant',
        content: null,
        tool_calls: [
          { id: 'c1', type: 'function', function: { name: 'ghost', arguments: '{"a":1}' } },
          { id: 'c2', type: 'function', function: { name: 'bash', arguments: '{}' } },
        ],
      },
      toolResult('c1', 'ghost out'),
      toolResult('c2', 'bash out'),
      { role: 'user', content: 'next' },
    ];
    const out = stripUnavailableToolReferences(msgs, new Set(['bash']));
    assert.deepEqual(out.map(m => [m.role, contentOf(m)]), [
      ['assistant', '[I called ghost with {"a":1}]'],
      ['tool', 'bash out'],
      ['user', '[Result of ghost]\nghost out'],
      ['user', 'next'],
    ]);
    assert.deepEqual((out[0] as { tool_calls: Array<{ id: string }> }).tool_calls.map(c => c.id), ['c2']);
  });

  it('keeps the assistant text before the line for the call', () => {
    const msgs: Message[] = [
      { role: 'assistant', content: 'here is my plan', tool_calls: [{ id: 'c1', type: 'function', function: { name: 'ghost', arguments: '{}' } }] },
      toolResult('c1'),
    ];
    const out = stripUnavailableToolReferences(msgs, new Set(['bash']));
    assert.equal(contentOf(out[0]!), 'here is my plan\n[I called ghost with {}]');
  });

  it('returns the SAME reference (no-op) when every referenced tool is available', () => {
    const msgs: Message[] = [{ role: 'user', content: 'go' }, asmCall('c1', 'bash'), toolResult('c1')];
    assert.strictEqual(stripUnavailableToolReferences(msgs, new Set(['bash', 'grep'])), msgs);
  });

  it('fires onStrip with accurate diagnostics only when something was rewritten', () => {
    const seen: UnavailableToolReferenceDiagnostics[] = [];
    const onStrip = (d: UnavailableToolReferenceDiagnostics) => seen.push(d);
    stripUnavailableToolReferences([asmCall('c1', 'bash'), toolResult('c1')], ['bash'], { onStrip });
    assert.equal(seen.length, 0);
    stripUnavailableToolReferences([asmCall('c1', 'ghost'), toolResult('c1'), asmCall('c2', 'ghost2'), toolResult('c2')], ['bash'], { onStrip });
    assert.deepEqual(seen, [{ toolCallsDropped: 2, toolResultsDropped: 2, droppedToolNames: ['ghost', 'ghost2'] }]);
  });
});

// ---------------------------------------------------------------------------
// Integration / e2e-redgreen — the strip is wired into streamChatCompletion so a
// stale-tool reference never reaches the provider. On revert of the wiring the ghost
// tool name leaks into the outbound request (this test goes RED).
// ---------------------------------------------------------------------------
describe('U119/w108 integration: stale-tool references never reach the provider', () => {
  const KEYS = ['AMI_DIAGNOSTICS_FILE'];
  afterEach(() => { for (const k of KEYS) delete process.env[k]; });

  const tool = (name: string): ToolDefinition => ({
    name,
    description: 'd',
    inputSchema: { type: 'object', properties: {} },
    isReadOnly: true,
    execute: async () => ({ output: '' }),
  });

  async function capture(messages: Message[], tools: ToolDefinition[]): Promise<Record<string, unknown>> {
    let captured: Record<string, unknown> = {};
    const fakeStreamText = (cfg: Record<string, unknown>) => {
      captured = cfg;
      return { stream: (async function* () { /* no parts */ })() };
    };
    const config = { provider: 'anthropic', apiKey: 'sk-x', model: 'claude-opus-4-6' } as never;
    const gen = streamChatCompletion(config, messages, tools, new AbortController().signal, {
      streamTextImpl: fakeStreamText as never,
    });
    const out: StreamChunk[] = [];
    for await (const c of gen) out.push(c);
    return captured;
  }

  it('sends a disconnected-MCP tool call and its result as text, never as a tool part', async () => {
    const messages: Message[] = [
      { role: 'user', content: 'use the mcp tool' },
      {
        role: 'assistant',
        content: null,
        tool_calls: [
          { id: 'c1', type: 'function', function: { name: 'mcp__gone__fetch', arguments: '{}' } },
          { id: 'c2', type: 'function', function: { name: 'bash', arguments: '{}' } },
        ],
      },
      toolResult('c1', 'gone mcp payload'),
      toolResult('c2', 'bash ok'),
    ];
    const cfg = await capture(messages, [tool('bash')]);
    const sent = cfg.messages as Array<{ role: string; content: string | Array<{ type: string; toolName?: string }> }>;
    const toolParts = sent.flatMap(m => (Array.isArray(m.content) ? m.content.filter(p => p.type.startsWith('tool-')) : []));
    assert.deepEqual(toolParts.map(p => p.toolName), ['bash', 'bash'], 'only the offered tool is referred to as a tool');
    const serialized = JSON.stringify(sent);
    assert.ok(serialized.includes('gone mcp payload'), 'the model still reads what the call returned');
    assert.ok(serialized.includes('bash ok'), 'available tool result preserved');
  });

  it('leaves historical tool turns untouched when the request carries no tools', async () => {
    // A deliberately tool-less request keeps its transcript (guard: tools.length>0).
    const messages: Message[] = [
      { role: 'user', content: 'go' },
      asmCall('c1', 'bash'),
      toolResult('c1', 'kept bash output'),
    ];
    const cfg = await capture(messages, []);
    const serialized = JSON.stringify(cfg.messages);
    assert.ok(serialized.includes('kept bash output'), 'tool-less request keeps history');
  });
});
