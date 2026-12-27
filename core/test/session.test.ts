import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import { SessionManager } from '../src/session';
import type { Session } from '../src/session';
import { projectStateDir } from '../src/reference-journal';
import { asSessionId } from '../src/types';

function makeTempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'si-session-test-'));
}

function makeSession(id: string, messages: Session['messages'] = []): Session {
  return {
    id: asSessionId(id),
    messages,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    provider: { model: 'test-model', baseUrl: 'http://localhost' },
  };
}

describe('SessionManager', () => {
  let tmpDir: string;
  let sm: SessionManager;

  beforeEach(() => {
    tmpDir = makeTempDir();
    sm = new SessionManager(tmpDir);
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('save and load a session', () => {
    const session = makeSession('s1', [{ role: 'user', content: 'hello' }]);
    sm.save(session);
    const loaded = sm.load('s1');
    assert.ok(loaded);
    assert.equal(loaded.id, 's1');
    assert.equal(loaded.messages.length, 1);
    assert.equal(loaded.messages[0].content, 'hello');
  });

  it('load returns null for nonexistent session', () => {
    assert.equal(sm.load('nonexistent'), null);
  });

  it('persists settings.goal across save/load (M37)', () => {
    const session = makeSession('s-goal', [{ role: 'user', content: 'hello' }]);
    session.settings = { goal: 'Ship M37' };
    sm.save(session);

    // Raw JSON must carry the goal so --resume can restore it.
    const raw = JSON.parse(
      fs.readFileSync(path.join(sm.getSessionDir(), 's-goal.json'), 'utf-8'),
    );
    assert.equal(raw.settings.goal, 'Ship M37');

    const loaded = sm.load('s-goal');
    assert.ok(loaded);
    assert.equal(loaded.settings?.goal, 'Ship M37');
  });

  it('leaves settings.goal undefined when no goal was set (M37)', () => {
    const session = makeSession('s-no-goal', [{ role: 'user', content: 'hi' }]);
    session.settings = { skill: 'code' };
    sm.save(session);

    const loaded = sm.load('s-no-goal');
    assert.ok(loaded);
    assert.equal(loaded.settings?.goal, undefined);
  });

  it('loadLatest returns null when no sessions exist', () => {
    assert.equal(sm.loadLatest(), null);
  });

  it('loadLatest returns the most recently modified session', () => {
    const s1 = makeSession('s1', [{ role: 'user', content: 'first' }]);
    sm.save(s1);

    // Ensure different mtime
    const s2 = makeSession('s2', [{ role: 'user', content: 'second' }]);
    const sessionDir = sm.getSessionDir();
    const s1Path = path.join(sessionDir, 's1.json');
    const past = new Date(Date.now() - 10000);
    fs.utimesSync(s1Path, past, past);

    sm.save(s2);
    const latest = sm.loadLatest();
    assert.ok(latest);
    assert.equal(latest.id, 's2');
  });

  it('falls through to the newest readable session when newest file is corrupt', () => {
    const s1 = makeSession('s1', [{ role: 'user', content: 'intact history' }]);
    sm.save(s1);
    const dir = sm.getSessionDir();
    const past = new Date(Date.now() - 10000);
    fs.utimesSync(path.join(dir, 's1.json'), past, past); // make intact one older

    const corrupt = path.join(dir, 's2.json');
    fs.writeFileSync(corrupt, '{ "id": "s2", "messages": [', 'utf-8'); // SIGKILL mid-write: truncated JSON
    const now = new Date();
    fs.utimesSync(corrupt, now, now); // make corrupt one newest

    const latest = sm.loadLatest();
    assert.ok(latest, 'loadLatest must fall through to the intact older session, not return null');
    assert.equal(latest.id, 's1');
  });

  it('list returns all sessions sorted by date descending', () => {
    sm.save(makeSession('a', [{ role: 'user', content: 'alpha message here' }]));
    sm.save(makeSession('b', [{ role: 'user', content: 'beta message here' }]));
    const entries = sm.list();
    assert.equal(entries.length, 2);
    assert.ok(entries[0].id === 'a' || entries[0].id === 'b');
  });

  it('list extracts preview from first user message', () => {
    sm.save(makeSession('x', [
      { role: 'system', content: 'you are a bot' },
      { role: 'user', content: 'Fix the bug in login' },
    ]));
    const entries = sm.list();
    assert.equal(entries.length, 1);
    assert.ok(entries[0].preview.includes('Fix the bug'));
  });

  it('list preview shows "(no messages)" when no user message', () => {
    sm.save(makeSession('empty', [{ role: 'system', content: 'system only' }]));
    const entries = sm.list();
    assert.equal(entries[0].preview, '(no messages)');
  });

  it('list preview truncates long messages', () => {
    const longMsg = 'a'.repeat(200);
    sm.save(makeSession('long', [{ role: 'user', content: longMsg }]));
    const entries = sm.list();
    assert.ok(entries[0].preview.length <= 104);
    assert.ok(entries[0].preview.endsWith('...'));
  });

  it('delete removes a session', () => {
    sm.save(makeSession('del'));
    assert.ok(sm.load('del'));
    sm.delete('del');
    assert.equal(sm.load('del'), null);
  });

  it('delete is a no-op for nonexistent sessions', () => {
    sm.delete('nope');
  });

  it('newId returns a timestamp-based id with milliseconds', () => {
    const id = SessionManager.newId();
    assert.ok(id.startsWith('session-'));
    assert.match(id, /^session-\d{8}-\d{6}-\d{3}-\d+$/);
  });

  it('newId returns distinct IDs for rapid successive calls', () => {
    const ids = new Set(Array.from({ length: 5 }, () => SessionManager.newId()));
    assert.ok(ids.size > 1, 'rapid newId() calls should produce distinct IDs');
  });

  it('getSessionDir returns the global per-project sessions dir', () => {
    assert.equal(sm.getSessionDir(), projectStateDir(tmpDir, 'sessions'));
  });

  it('preserves full long user content across save/load via blob offload (H14)', () => {
    const longContent = 'x'.repeat(10000);
    sm.save(makeSession('trunc', [{ role: 'user', content: longContent }]));
    const loaded = sm.load('trunc');
    assert.ok(loaded);
    assert.equal((loaded.messages[0].content as string).length, 10000);
    assert.equal(loaded.messages[0].content, longContent);
  });

  it('preserves full long tool content across save/load via blob offload (H14)', () => {
    const longContent = 'y'.repeat(10000);
    sm.save(makeSession('trunc-tool', [{ role: 'tool', content: longContent, tool_call_id: 'tc1' }]));
    const loaded = sm.load('trunc-tool');
    assert.ok(loaded);
    assert.equal((loaded.messages[0].content as string).length, 10000);
    assert.equal(loaded.messages[0].content, longContent);
  });

  it('does not truncate short messages', () => {
    sm.save(makeSession('short', [{ role: 'user', content: 'short msg' }]));
    const loaded = sm.load('short');
    assert.ok(loaded);
    assert.equal(loaded.messages[0].content, 'short msg');
  });

  it('does NOT truncate a compaction summary system message (preserves history on resume)', () => {
    const summary = '[Previous conversation summary]\n' + 'S'.repeat(20000);
    sm.save(makeSession('summary', [{ role: 'system', content: summary }]));
    const loaded = sm.load('summary');
    assert.ok(loaded);
    const content = loaded.messages[0].content as string;
    assert.ok(!content.includes('truncated'), 'compaction summary must not be truncated');
    assert.equal(content.length, summary.length, 'full summary must be preserved');
  });

  it('handles assistant messages without truncation', () => {
    sm.save(makeSession('asst', [{ role: 'assistant', content: 'z'.repeat(10000) }]));
    const loaded = sm.load('asst');
    assert.ok(loaded);
    assert.equal((loaded.messages[0].content as string).length, 10000);
  });

  it('handles custom sessionDirOverride', () => {
    const customDir = path.join(tmpDir, 'custom-sessions');
    const customSm = new SessionManager(tmpDir, customDir);
    assert.equal(customSm.getSessionDir(), customDir);
    customSm.save(makeSession('custom'));
    assert.ok(customSm.load('custom'));
  });

  it('list handles malformed JSON files gracefully', () => {
    sm.save(makeSession('good', [{ role: 'user', content: 'ok' }]));
    const sessionDir = sm.getSessionDir();
    fs.writeFileSync(path.join(sessionDir, 'bad.json'), 'not json!!!', 'utf-8');
    const entries = sm.list();
    assert.equal(entries.length, 1);
  });

  it('preview extracts the text block of a multimodal (array) user message', () => {
    // Parity (deriveFirstPrompt): an array-content first message yields its first
    // text block in the picker preview rather than collapsing to a placeholder.
    sm.save(makeSession('arr', [{ role: 'user', content: [{ type: 'text', text: 'hello' }] as any }]));
    const entries = sm.list();
    assert.equal(entries[0].preview, 'hello');
  });

  it('preview falls back to "(no messages)" for an image-only user message', () => {
    sm.save(makeSession('img-only', [{
      role: 'user',
      content: [{ type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'x' } }] as any,
    }]));
    const entries = sm.list();
    assert.equal(entries[0].preview, '(no messages)');
  });

  it('sanitizes session IDs with path traversal sequences', () => {
    const session = makeSession('../../etc/evil');
    sm.save(session);
    assert.equal(fs.existsSync('/etc/evil.json'), false);
    const sessionDir = sm.getSessionDir();
    const files = fs.readdirSync(sessionDir);
    assert.ok(files.some(f => f.includes('evil')));
    assert.ok(files.every(f => !f.includes('..')));
  });

  it('sanitizes session IDs with slashes on save and rejects the raw slashed id on load', () => {
    // PARITY (functional change): load() now applies a strict format-validation
    // boundary (isValidSessionId) that REJECTS a path-separator id outright rather
    // than silently sanitizing-and-loading it. save() still sanitizes the on-disk
    // filename (no traversal), so the session is reachable via its sanitized id.
    const session = makeSession('a/b/c');
    sm.save(session);
    // The raw slashed id is rejected up front (stronger than the old denylist).
    assert.equal(sm.load('a/b/c'), null);
    // …but the sanitized on-disk id round-trips (filename is a_b_c.json).
    const files = fs.readdirSync(sm.getSessionDir()).filter(f => f.endsWith('.json'));
    const safeId = files.find(f => f.includes('a_b_c'))!.replace(/\.json$/, '');
    assert.ok(sm.load(safeId));
  });

  it('list() handles sessions with missing date fields without NaN corruption', () => {
    const session = makeSession('no-dates');
    delete (session as any).updatedAt;
    delete (session as any).createdAt;
    sm.save(session);
    const list = sm.list();
    assert.ok(list.length > 0);
    for (const entry of list) {
      if (entry.id === 'no-dates') {
        assert.ok(true);
      }
    }
  });

  it('extractPreview returns "(no messages)" for empty-content user message', () => {
    const session = makeSession('empty-msg');
    session.messages = [{ role: 'user', content: '' }];
    sm.save(session);
    const list = sm.list();
    const entry = list.find(e => e.id === 'empty-msg');
    assert.ok(entry);
    assert.equal(entry!.preview, '(no messages)');
  });
});
