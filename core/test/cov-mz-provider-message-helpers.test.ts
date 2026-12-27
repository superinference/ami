// Provider message helpers: signed thinking on a plain assistant turn, demoted
// non-string system messages, the per-TTL cache split, Anthropic tool-id
// sanitizing, and the home-directory check of safe mode.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as os from 'node:os';
import { convertMessages, extractCacheCreationSplit, hoistSystemPrompt } from '../src/provider-convert-messages';
import { sanitizeToolCallIds } from '../src/provider-transform-strip-excess-media-items';
import { isHomeDirectory } from '../src/safe-mode';

describe('convertMessages', () => {
  it('a plain assistant turn with signed thinking in scope carries the reasoning first', () => {
    const out = convertMessages([
      { role: 'assistant', content: 'answer', thinking: [{ text: 'why', signature: 'sig' }], thinkingScope: 's1' } as never,
    ], { thinkingScope: 's1' });
    assert.deepEqual(out, [{
      role: 'assistant',
      content: [
        { type: 'reasoning', text: 'why', providerOptions: { anthropic: { signature: 'sig' } } },
        { type: 'text', text: 'answer' },
      ],
    }]);
  });
});

describe('hoistSystemPrompt', () => {
  it('a later system message with structured content is demoted as is', () => {
    const blocks = [{ type: 'text', text: 'nudge' }];
    const r = hoistSystemPrompt([
      { role: 'system', content: 'base' },
      { role: 'user', content: 'hi' },
      { role: 'system', content: blocks } as never,
    ]);
    assert.equal(r.system, 'base');
    assert.equal(r.demoted, 1);
    assert.deepEqual(r.rest[1], { role: 'user', content: blocks });
  });
});

describe('extractCacheCreationSplit', () => {
  it('fills a missing TTL bucket with zero', () => {
    assert.deepEqual(
      extractCacheCreationSplit({ providerMetadata: { anthropic: { cacheCreation: { ephemeral1hInputTokens: 7 } } } }),
      { ephemeral5m: 0, ephemeral1h: 7 },
    );
    assert.deepEqual(
      extractCacheCreationSplit({ providerMetadata: { anthropic: { cache_creation: { ephemeral_5m_input_tokens: 3 } } } }),
      { ephemeral5m: 3, ephemeral1h: 0 },
    );
  });
});

describe('sanitizeToolCallIds', () => {
  it('a tool result whose id is all invalid takes its position among sibling results', () => {
    const out = sanitizeToolCallIds([
      { role: 'assistant', content: '', tool_calls: [
        { id: '!!', type: 'function', function: { name: 'a', arguments: '{}' } },
        { id: '??', type: 'function', function: { name: 'b', arguments: '{}' } },
      ] },
      { role: 'tool', tool_call_id: '!!', content: 'r1' },
      { role: 'tool', tool_call_id: '??', content: 'r2' },
      { role: 'tool', tool_call_id: 'ok.1', content: 'r3' },
    ] as never, 'anthropic') as Array<{ tool_call_id?: string; tool_calls?: Array<{ id: string }> }>;
    assert.deepEqual(out[0]!.tool_calls!.map((t) => t.id), ['tc_0000', 'tc_0001']);
    assert.equal(out[1]!.tool_call_id, 'tc_0000');
    assert.equal(out[2]!.tool_call_id, 'tc_0001');
    assert.equal(out[3]!.tool_call_id, 'ok1');
  });
});

describe('isHomeDirectory', () => {
  it('matches the home directory, and never throws on a bad value', () => {
    assert.equal(isHomeDirectory(os.homedir()), true);
    assert.equal(isHomeDirectory(''), false);
    assert.equal(isHomeDirectory(42 as unknown as string), false);
  });
});
