/**
 * thinking-blocks: which blocks are kept, which are sent, and that they never reach
 * disk. The wire is checked in provider-thinking-blocks.test.ts.
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ThinkingBlockAccumulator, thinkingPartsFor, withoutThinking } from '../src/thinking-blocks';
import { SessionManager } from '../src/session';
import type { AssistantMessage, Message } from '../src/types';
import type { Session } from '../src/session';

const SIGNED = { text: 'plan', signature: 'SIG' };
const REDACTED = { text: '', redactedData: 'ENC' };
const msg = (over: Partial<AssistantMessage> = {}): AssistantMessage => ({ role: 'assistant', content: 'ok', model: 'm', thinking: [SIGNED], ...over });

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
    assert.deepEqual(thinkingPartsFor(msg({ thinking: [SIGNED, REDACTED, { text: 'unsigned' }] }), 'm'), [
      { type: 'reasoning', text: 'plan', providerOptions: { anthropic: { signature: 'SIG' } } },
      { type: 'reasoning', text: '', providerOptions: { anthropic: { redactedData: 'ENC' } } },
    ]);
  });
  it('sends nothing without request thinking, to another model, or with no thinking', () => {
    assert.deepEqual(thinkingPartsFor(msg(), undefined), []);
    assert.deepEqual(thinkingPartsFor(msg(), 'other'), []);
    assert.deepEqual(thinkingPartsFor(msg({ thinking: undefined }), 'm'), []);
    assert.deepEqual(thinkingPartsFor(msg({ thinking: [] }), 'm'), []);
  });
  it('a thinking-only message (no text, no tool call) is not sent with its thinking', () => {
    assert.deepEqual(thinkingPartsFor(msg({ content: '  ' }), 'm'), []);
    assert.deepEqual(thinkingPartsFor(msg({ content: null }), 'm'), []);
    const withTool = msg({ content: null, tool_calls: [{ id: 't', type: 'function', function: { name: 'x', arguments: '{}' } }] });
    assert.equal(thinkingPartsFor(withTool, 'm').length, 1);
  });
});

describe('thinking never reaches disk', () => {
  it('withoutThinking strips only an assistant message\'s thinking', () => {
    const user: Message = { role: 'user', content: 'hi' };
    assert.equal(withoutThinking(user), user);
    const plain = msg({ thinking: undefined });
    assert.equal(withoutThinking(plain), plain);
    assert.deepEqual(withoutThinking(msg()), { role: 'assistant', content: 'ok', model: 'm' });
  });

  it('a saved and reloaded session has no thinking blocks; the live message keeps them', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-thinking-save-'));
    try {
      const sm = new SessionManager(dir);
      const live = msg();
      const now = new Date().toISOString();
      const session = { id: 's-think', messages: [{ role: 'user', content: 'go' }, live], createdAt: now, updatedAt: now, provider: { model: 'm', baseUrl: 'http://localhost' } } as unknown as Session;
      sm.save(session);
      const sessionDir = (sm as unknown as { sessionDir: string }).sessionDir;
      const files = (fs.readdirSync(sessionDir, { recursive: true }) as string[]).map((f) => path.join(sessionDir, f)).filter((f) => f.endsWith('.json'));
      assert.ok(files.length > 0, 'the session was written');
      const raw = files.map((f) => fs.readFileSync(f, 'utf8')).join('\n');
      assert.ok(!raw.includes('SIG'), 'no signature on disk');
      const loaded = sm.load('s-think')!;
      assert.equal((loaded.messages[1] as AssistantMessage).thinking, undefined);
      assert.deepEqual(live.thinking, [SIGNED], 'the in-memory message is untouched');
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
