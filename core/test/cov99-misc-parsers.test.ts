import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { satisfies, isAmiVersionCompatible, isSkillSourceAllowed, compareSemver } from '../src/skill-catalog';
import {
  isAbortError, sanitizeMessageHTML, extractNestedErrorMessage, normalizeErrorMessage, parsePromptTooLongTokenCounts,
  getPromptTooLongTokenGap, parseMaxTokensContextOverflow,
} from '../src/error-classifier-classified-error';
import { parseChannelUserConfig } from '../src/plugins-plugin-capabilities';
import { searchSessions, searchSessionsRanked, searchTranscript } from '../src/session-search';
import { projectStateDir } from '../src/reference-journal';

describe('version ranges', () => {
  it('evaluates each comparator and fails closed on junk', () => {
    assert.equal(satisfies('2.0.1', '>2.0.0'), true);
    assert.equal(satisfies('2.0.0', '>2.0.0'), false);
    assert.equal(satisfies('2', '2.x'), true);
    assert.equal(satisfies('1.0.0', '>=1.0.0 *'), true);
    assert.equal(satisfies('1.0.0', '>='), false);
    assert.equal(satisfies('1.0.0', '||'), true);
    assert.equal(satisfies(5 as never, '1'), false);
    assert.equal(satisfies('x.y', '1'), false);
  });

  it('treats a bare version as a floor and anything else as a range', () => {
    assert.equal(isAmiVersionCompatible('v1.2', '1.3.0'), true);
    assert.equal(isAmiVersionCompatible('1.2.3.4', '1.2.3'), true);
  });

  // Reproducer: a `v`-prefixed floor parsed its major segment as 0, so any running
  // version satisfied a skill that required a newer one.
  it('enforces a floor written with a v prefix', () => {
    assert.equal(isAmiVersionCompatible('v3.0.0', '1.9.9'), false);
    assert.equal(isAmiVersionCompatible('V2', '1.0.0'), false);
    assert.equal(isAmiVersionCompatible('v3.0.0', '3.0.0'), true);
    assert.equal(compareSemver('v1.2.0', '1.2.0'), 0);
  });
});

describe('skill source policy', () => {
  it('ignores blank patterns and blocks hostless URLs under a policy', () => {
    assert.equal(isSkillSourceAllowed('https://a.test/x', { deny: ['  '] }), true);
    assert.equal(isSkillSourceAllowed('file:///x', { deny: ['a.test'] }), false);
    assert.equal(isSkillSourceAllowed('nonsense', { allow: ['a.test'] }), false);
  });
});

describe('error text', () => {
  it('recognises aborts from every shape they arrive in', () => {
    assert.equal(isAbortError(new DOMException('stop', 'AbortError')), true);
    const legacy = new DOMException('stop');
    Object.defineProperty(legacy, 'code', { value: DOMException.ABORT_ERR });
    Object.defineProperty(legacy, 'name', { value: 'Other' });
    assert.equal(isAbortError(legacy), true);
    assert.equal(isAbortError({ message: 'request was cancelled' }), true);
    assert.equal(isAbortError({ message: 'ECONNABORTED' }), false);
    assert.equal(isAbortError({}), false);
  });

  it('digs messages out of nested envelopes and strips HTML', () => {
    assert.equal(sanitizeMessageHTML(undefined as never), '');
    assert.equal(sanitizeMessageHTML('<html></html>'), '');
    assert.equal(extractNestedErrorMessage('x'), null);
    assert.equal(extractNestedErrorMessage({ error: { error: { message: '<html></html>' }, message: '<html></html>' } }), null);
    const wrapped = Object.assign(new Error(''), { error: { error: { message: 'deep text' } } });
    assert.equal(normalizeErrorMessage(wrapped), 'deep text');
    assert.match(normalizeErrorMessage({ status: 503 }), /503/);
    assert.equal(normalizeErrorMessage({ message: 'plain' }), 'plain');
    assert.equal(normalizeErrorMessage(null), '');
    assert.equal(normalizeErrorMessage(42), '42');
  });

  it('parses token counts only from well-formed overflow messages', () => {
    assert.deepEqual(parsePromptTooLongTokenCounts(1 as never), { actualTokens: undefined, limitTokens: undefined });
    assert.equal(getPromptTooLongTokenGap('prompt is too long: 10 tokens > 20 maximum'), undefined);
    assert.equal(getPromptTooLongTokenGap('prompt is too long: 25 tokens > 20 maximum'), 5);
    assert.equal(parseMaxTokensContextOverflow(1 as never), null);
    assert.equal(parseMaxTokensContextOverflow('input length and `max_tokens` exceed context limit: lots'), null);
  });
});

describe('channel option schema', () => {
  it('keeps well-formed options with every optional field and drops the rest', () => {
    const full = { type: 'string', title: 't', description: 'd', required: true, multiple: false, sensitive: true, min: 1, max: 2, default: 'x' };
    assert.deepEqual(parseChannelUserConfig({ a: full }), { a: full });
    assert.equal(parseChannelUserConfig({ a: 'no', b: { type: 3 }, c: { type: 'nope', title: 't', description: 'd' }, d: { type: 'string', title: 1, description: 'd' }, e: { type: 'string', title: 't' } }), undefined);
    const bare = { type: 'string', title: 't', description: 'd' };
    assert.deepEqual(parseChannelUserConfig({ a: { ...bare, required: 'y', multiple: 'n', min: '1', max: '2', default: { no: 1 } } }), { a: bare });
  });
});

describe('session search fallbacks', () => {
  let cwd = '';
  let saved: string | undefined;
  beforeEach(() => {
    cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-search-br-'));
    saved = process.env.SUPERINFERENCE_DATA_DIR;
    process.env.SUPERINFERENCE_DATA_DIR = path.join(cwd, 'data');
  });
  afterEach(() => {
    if (saved === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = saved;
    fs.rmSync(cwd, { recursive: true, force: true });
  });

  const writeSession = (name: string, body: unknown) => {
    const dir = projectStateDir(cwd, 'sessions');
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, name), JSON.stringify(body));
  };

  it('labels role-less messages and ranks a phrase hit above scattered terms', () => {
    const hits = searchTranscript([{ content: 'alpha beta together' }, { role: 'user', content: 'beta then alpha' }] as never, 'alpha beta');
    assert.equal(hits[0].role, 'unknown');
    assert.ok(hits[0].score > hits[1].score);
  });

  it('widens the candidate pool from recent sessions that lack ids, messages or small size', async () => {
    writeSession('noid.json', { aiTitle: 'untitled work' });
    writeSession('huge.json', { id: 'huge', blob: 'x'.repeat(30 * 1024 * 1024) });
    const traces: unknown[] = [];
    const pool: string[] = [];
    await searchSessionsRanked(cwd, 'zzzz-no-match', {
      limit: 5, recentFill: true, trace: (t) => traces.push(t),
      rankFn: (async (_q: string, c: Array<{ sessionId: string }>) => { pool.push(...c.map((x) => x.sessionId)); return c; }) as never,
    });
    assert.deepEqual(pool, ['noid']);
    assert.equal(traces.length, 1);
  });

  it('stops collecting fuzzy text once the scan budget is full', () => {
    writeSession('long.json', { id: 'long', messages: Array.from({ length: 40 }, () => ({ role: 'user', content: 'y'.repeat(20_000) })) });
    assert.deepEqual(searchSessions(cwd, 'qqqq'), []);
  });
});
