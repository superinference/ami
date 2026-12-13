/**
 * thinking-blocks: which blocks are kept, which are sent, and that they never reach
 * disk. The wire is checked in provider-thinking-blocks.test.ts.
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ThinkingBlockAccumulator, thinkingPartsFor, thinkingScope, thoughtSignatureOptions, toolCallThoughtSignature, withoutThinking } from '../src/thinking-blocks';
import { SessionManager } from '../src/session';
import type { AssistantMessage, Message } from '../src/types';
import type { Session } from '../src/session';

const SIGNED = { text: 'plan', signature: 'SIG' };
const REDACTED = { text: '', redactedData: 'ENC' };
const msg = (over: Partial<AssistantMessage> = {}): AssistantMessage => ({ role: 'assistant', content: 'ok', model: 'm', thinking: [SIGNED], thinkingScope: 'S', ...over });

describe('ThinkingBlockAccumulator', () => {
  it('ignores chunks that are not thinking or carry no block id', () => {
    const acc = new ThinkingBlockAccumulator();
    acc.add({ type: 'content_delta', text: 'x' });
    acc.add({ type: 'thinking_delta', text: 'no id' });
    assert.deepEqual(acc.blocks(), []);
  });
  it('joins deltas per block, keeps stream order, drops unsigned blocks', () => {
    const acc = new ThinkingBlockAccumulator();
    acc.add({ type: 'thinking_delta', text: 'a', thinkingBlockId: '0' });
    acc.add({ type: 'thinking_delta', text: 'cut', thinkingBlockId: '1' });
    acc.add({ type: 'thinking_delta', text: 'b', thinkingBlockId: '0' });
    acc.add({ type: 'thinking_delta', text: '', thinkingBlockId: '0', signature: 'S0' });
    acc.add({ type: 'thinking_delta', text: 'placeholder', thinkingBlockId: '2', redactedData: 'E2' });
    assert.deepEqual(acc.blocks(), [{ text: 'ab', signature: 'S0' }, { text: '', redactedData: 'E2' }]);
  });
});

describe('thinkingPartsFor', () => {
  it('sends signed and redacted blocks, in order, to the same model', () => {
    assert.deepEqual(thinkingPartsFor(msg({ thinking: [SIGNED, REDACTED, { text: 'unsigned' }] }), 'S'), [
      { type: 'reasoning', text: 'plan', providerOptions: { anthropic: { signature: 'SIG' } } },
      { type: 'reasoning', text: '', providerOptions: { anthropic: { redactedData: 'ENC' } } },
    ]);
  });
  it('sends nothing without request thinking, under another scope, or with no thinking', () => {
    assert.deepEqual(thinkingPartsFor(msg(), undefined), []);
    assert.deepEqual(thinkingPartsFor(msg(), 'other'), []);
    assert.deepEqual(thinkingPartsFor(msg({ thinkingScope: undefined }), 'S'), []);
    assert.deepEqual(thinkingPartsFor(msg({ thinking: undefined }), 'S'), []);
    assert.deepEqual(thinkingPartsFor(msg({ thinking: [] }), 'S'), []);
  });
  it('a thinking-only message (no text, no tool call) is not sent with its thinking', () => {
    assert.deepEqual(thinkingPartsFor(msg({ content: '  ' }), 'S'), []);
    assert.deepEqual(thinkingPartsFor(msg({ content: null }), 'S'), []);
    const withTool = msg({ content: null, tool_calls: [{ id: 't', type: 'function', function: { name: 'x', arguments: '{}' } }] });
    assert.equal(thinkingPartsFor(withTool, 'S').length, 1);
  });
});

describe('thinkingScope', () => {
  const base = { provider: 'anthropic', baseUrl: 'https://a.example', apiKey: 'sk-ant-secret-1', model: 'm' };
  it('is stable for the same endpoint, credential and model', () => {
    assert.equal(thinkingScope(base), thinkingScope({ ...base }));
  });
  it('changes with the credential, the endpoint, the provider or the model', () => {
    const s = thinkingScope(base);
    assert.notEqual(thinkingScope({ ...base, apiKey: 'sk-ant-secret-2' }), s);
    assert.notEqual(thinkingScope({ ...base, baseUrl: 'https://b.example' }), s);
    assert.notEqual(thinkingScope({ ...base, provider: 'bedrock' }), s);
    assert.notEqual(thinkingScope({ ...base, model: 'n' }), s);
  });
  it('a config with no provider, endpoint, key or model still has a stable scope of its own', () => {
    const empty = thinkingScope({} as Parameters<typeof thinkingScope>[0]);
    assert.equal(empty, thinkingScope({ provider: undefined, baseUrl: '', apiKey: '', model: '' }));
    assert.notEqual(empty, thinkingScope(base));
  });
  it('does not reveal the key', () => {
    assert.ok(!thinkingScope(base).includes('secret'));
    assert.match(thinkingScope(base), /^[0-9a-f]{16}$/);
  });
});

describe('thinking across save and resume', () => {
  it('withoutThinking strips only an assistant message\'s thinking', () => {
    const user: Message = { role: 'user', content: 'hi' };
    assert.equal(withoutThinking(user), user);
    const plain: AssistantMessage = { role: 'assistant', content: 'ok', model: 'm' };
    assert.equal(withoutThinking(plain), plain, 'nothing to drop: same object');
    assert.deepEqual(withoutThinking(msg()), { role: 'assistant', content: 'ok', model: 'm' });
    assert.deepEqual(withoutThinking(msg({ thinking: undefined })), { role: 'assistant', content: 'ok', model: 'm' }, 'a stray scope is dropped too');
    const signedCall = msg({ thinking: undefined, thinkingScope: undefined, tool_calls: [{ id: 't', type: 'function', function: { name: 'x', arguments: '{}' }, thoughtSignature: 'G' }] });
    assert.deepEqual(withoutThinking(signedCall), { role: 'assistant', content: 'ok', model: 'm', tool_calls: [{ id: 't', type: 'function', function: { name: 'x', arguments: '{}' } }] }, 'Gemini call signatures go too');
    const unsignedCall = msg({ thinking: undefined, thinkingScope: undefined, tool_calls: [{ id: 't', type: 'function', function: { name: 'x', arguments: '{}' } }] });
    assert.equal(withoutThinking(unsignedCall), unsignedCall);
  });

  it('a saved session keeps thinking, its scope and signatures; never the key', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-thinking-save-'));
    try {
      const sm = new SessionManager(dir);
      const key = 'sk-ant-never-on-disk';
      const scope = thinkingScope({ provider: 'anthropic', baseUrl: 'https://a.example', apiKey: key, model: 'm' });
      const live = msg({
        thinking: [SIGNED, REDACTED],
        thinkingScope: scope,
        tool_calls: [{ id: 't', type: 'function', function: { name: 'x', arguments: '{}' }, thoughtSignature: 'GSIG' }],
      });
      const now = new Date().toISOString();
      const session = { id: 's-think', messages: [{ role: 'user', content: 'go' }, live], createdAt: now, updatedAt: now, provider: { model: 'm', baseUrl: 'http://localhost' } } as unknown as Session;
      sm.save(session);
      const sessionDir = (sm as unknown as { sessionDir: string }).sessionDir;
      const files = (fs.readdirSync(sessionDir, { recursive: true }) as string[]).map((f) => path.join(sessionDir, f)).filter((f) => f.endsWith('.json'));
      assert.ok(files.length > 0, 'the session was written');
      const raw = files.map((f) => fs.readFileSync(f, 'utf8')).join('\n');
      assert.ok(!raw.includes(key), 'the key never reaches disk');
      const loaded = sm.load('s-think')!.messages[1] as AssistantMessage;
      assert.deepEqual(loaded.thinking, [SIGNED, REDACTED]);
      assert.equal(loaded.thinkingScope, scope);
      assert.equal(loaded.tool_calls?.[0]?.thoughtSignature, 'GSIG');
      // Resumed under the same credential the blocks go back; under another, not.
      assert.equal(thinkingPartsFor(loaded, scope).length, 2);
      assert.deepEqual(thinkingPartsFor(loaded, thinkingScope({ provider: 'anthropic', baseUrl: 'https://a.example', apiKey: 'other', model: 'm' })), []);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

});

describe('Gemini thought signatures', () => {
  const tc = { id: 't', type: 'function' as const, function: { name: 'x', arguments: '{}' }, thoughtSignature: 'G' };
  it('reads the signature under each name the Google SDK reports it', () => {
    assert.equal(toolCallThoughtSignature({ providerMetadata: { google: { thoughtSignature: 'a' } } }), 'a');
    assert.equal(toolCallThoughtSignature({ providerMetadata: { vertex: { thoughtSignature: 'b' } } }), 'b');
    assert.equal(toolCallThoughtSignature({ providerMetadata: { googleVertex: { thoughtSignature: 'c' } } }), 'c');
  });
  it('ignores a part with no, empty or non-string signature', () => {
    assert.equal(toolCallThoughtSignature({}), undefined);
    assert.equal(toolCallThoughtSignature({ providerMetadata: {} }), undefined);
    assert.equal(toolCallThoughtSignature({ providerMetadata: { google: { thoughtSignature: '' } } }), undefined);
    assert.equal(toolCallThoughtSignature({ providerMetadata: { google: { thoughtSignature: 42 } } }), undefined);
  });
  it('sends the signature back only under the message\'s own scope', () => {
    const m = msg({ thinking: undefined, tool_calls: [tc] });
    assert.deepEqual(thoughtSignatureOptions(m, tc, 'S'), { providerOptions: { google: { thoughtSignature: 'G' } } });
    assert.deepEqual(thoughtSignatureOptions(m, tc, 'other'), {});
    assert.deepEqual(thoughtSignatureOptions(m, tc, undefined), {});
    assert.deepEqual(thoughtSignatureOptions(m, { ...tc, thoughtSignature: undefined }, 'S'), {});
  });
});
