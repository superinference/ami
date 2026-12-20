import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { SESSION_LOCK_FILE, LOCK_FALLBACK_STALE_MS, acquireSessionLock, parseSessionIdentifier, deriveFirstPrompt } from '../src/session';
import type { Message } from '../src/types';

function tmpDir(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'sess-u021-sweep-'));
  after(() => fs.rmSync(d, { recursive: true, force: true }));
  return d;
}

function writeLock(dir: string, payload: unknown): void {
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, SESSION_LOCK_FILE), JSON.stringify(payload));
}

// ---------------------------------------------------------------------------
// U021 — cleanupStaleLocks: bulk stale/legacy lock sweep across session dirs
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// U021 — parseSessionIdentifier: .jsonl path / id / url classifier
// ---------------------------------------------------------------------------
describe('parseSessionIdentifier', () => {
  it('classifies a .jsonl transcript path (case-insensitive)', () => {
    assert.deepEqual(parseSessionIdentifier('/home/u/.ami/s.jsonl'), {
      kind: 'jsonl',
      path: '/home/u/.ami/s.jsonl',
    });
    assert.deepEqual(parseSessionIdentifier('C:\\runs\\S.JSONL'), {
      kind: 'jsonl',
      path: 'C:\\runs\\S.JSONL',
    });
  });

  it('classifies a bare managed session id', () => {
    assert.deepEqual(parseSessionIdentifier('session-20260101-000000-000-0'), {
      kind: 'id',
      id: 'session-20260101-000000-000-0',
    });
  });

  it('classifies an http/https URL', () => {
    const r = parseSessionIdentifier('https://example.com/sessions/abc');
    assert.deepEqual(r, { kind: 'url', url: 'https://example.com/sessions/abc' });
  });

  it('rejects a non-http(s) transport-smuggling scheme', () => {
    assert.equal(parseSessionIdentifier('ext::sh -c "touch /tmp/pwned"'), null);
    assert.equal(parseSessionIdentifier('file:///etc/passwd'), null);
  });

  it('trims surrounding whitespace before classifying', () => {
    assert.deepEqual(parseSessionIdentifier('   session-abc   '), { kind: 'id', id: 'session-abc' });
    assert.deepEqual(parseSessionIdentifier('  /x/y.jsonl '), { kind: 'jsonl', path: '/x/y.jsonl' });
  });

  it('returns null for empty, whitespace, and non-string input', () => {
    assert.equal(parseSessionIdentifier(''), null);
    assert.equal(parseSessionIdentifier('   '), null);
    assert.equal(parseSessionIdentifier(undefined as unknown as string), null);
    assert.equal(parseSessionIdentifier(42 as unknown as string), null);
  });

  it('.jsonl wins over id/url even when it would otherwise parse as a URL', () => {
    // A value ending in .jsonl is always the jsonl branch (Windows-path safety).
    const r = parseSessionIdentifier('https://x/a.jsonl');
    assert.equal(r?.kind, 'jsonl');
  });
});

// ---------------------------------------------------------------------------
// U021 — deriveFirstPrompt: single-line title derivation from first user message
// ---------------------------------------------------------------------------
describe('deriveFirstPrompt', () => {
  const user = (content: unknown): Message => ({ role: 'user', content } as unknown as Message);

  it('collapses multi-line/whitespace into a single line and caps at 100 chars', () => {
    const long = 'fix the\n\n   bug   in\tthe parser';
    assert.equal(deriveFirstPrompt([user(long)]), 'fix the bug in the parser');
    const huge = 'x'.repeat(250);
    assert.equal(deriveFirstPrompt([user(huge)]).length, 100);
  });

  it('extracts the first text block of a multimodal array message', () => {
    const msg = user([{ type: 'text', text: 'describe this  image' }, { type: 'image', source: {} }]);
    assert.equal(deriveFirstPrompt([msg]), 'describe this image');
  });

  it('skips sidechain messages and non-user roles', () => {
    const side = { role: 'user', content: 'subagent turn', isSidechain: true } as unknown as Message;
    const asst = { role: 'assistant', content: 'hi' } as unknown as Message;
    assert.equal(deriveFirstPrompt([side, asst, user('real prompt')]), 'real prompt');
  });

  it('falls back to "Branched conversation" when there is no usable first prompt', () => {
    assert.equal(deriveFirstPrompt([]), 'Branched conversation');
    assert.equal(deriveFirstPrompt([user('   ')]), 'Branched conversation');
    assert.equal(deriveFirstPrompt([user([{ type: 'image', source: {} }])]), 'Branched conversation');
  });
});
