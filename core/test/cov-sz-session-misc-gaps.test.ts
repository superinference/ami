import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { loadMessagesFromTranscriptPath, readTranscriptForLoad } from '../src/session-transcript-load';
import { toListEntryAgent } from '../src/session-session-list-entry';
import { matchWorktreeForProjectDir, defaultWriteHousekeepingMarker } from '../src/session-build-conversation-chain';
import { projectSlug, MAX_SLUG_LENGTH } from '../src/reference-journal';
import { SessionMemoryExtractor } from '../src/session-memory';
import { computeFlattenedMessageText } from '../src/session-search-ranked-search-options';
import { searchTranscript } from '../src/session-search';
import { estimateBlockTokens } from '../src/token-estimator';
import { Skillbook } from '../src/skillbook';
import type { ProviderConfig, StreamChunk } from '../src/types';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-sess-'));
after(() => {
  try { fs.chmodSync(path.join(root, 'locked.jsonl'), 0o600); } catch { /* skipped as root */ }
  fs.rmSync(root, { recursive: true, force: true });
});

describe('transcript load edges', () => {
  it('an unopenable transcript loads as empty', { skip: (process.platform === 'win32' && 'Windows ignores file permissions') || (process.getuid?.() === 0) }, () => {
    const p = path.join(root, 'locked.jsonl');
    fs.writeFileSync(p, '{"role":"user","content":"hi"}\n');
    fs.chmodSync(p, 0o000);
    assert.deepEqual(loadMessagesFromTranscriptPath(p), []);
  });

  it('stops reading when the file is shorter than the size it was stat-ed at', () => {
    const p = path.join(root, 'shrunk.jsonl');
    fs.writeFileSync(p, '{"role":"user","content":"a"}\n{"role":"user","content":"b"}');
    const real = fs.statSync(p).size;
    const out = readTranscriptForLoad(p, { fileSize: real + 50, chunkSize: 8 });
    assert.equal(out.lines.length, 2);
  });
});

describe('toListEntryAgent', () => {
  it('keeps an agent carrying only a color or only a setting', () => {
    assert.deepEqual(toListEntryAgent({ color: 'red' } as never), { name: undefined, color: 'red', setting: undefined });
    assert.deepEqual(toListEntryAgent({ setting: 's' } as never), { name: undefined, color: undefined, setting: 's' });
    assert.equal(toListEntryAgent({} as never), undefined);
  });
});

describe('matchWorktreeForProjectDir', () => {
  const longCwd = '/w/' + 'deep-directory-name/'.repeat(20) + 'repo';
  it('matches a truncated slug by its hash suffix only', () => {
    const slug = projectSlug(longCwd);
    assert.ok(slug.length >= MAX_SLUG_LENGTH);
    assert.equal(matchWorktreeForProjectDir(`${slug}-abc123`, [longCwd]), longCwd);
    assert.equal(matchWorktreeForProjectDir(`${slug}x`, [longCwd]), null);
  });
  it('compares case-insensitively on win32 only', () => {
    const cwd = '/W/Repo';
    const slug = projectSlug(cwd);
    assert.equal(matchWorktreeForProjectDir(slug.toUpperCase(), [cwd], 'win32'), cwd);
    assert.equal(matchWorktreeForProjectDir(slug.toLowerCase() === slug ? slug.toUpperCase() : slug.toLowerCase(), [cwd], 'linux'), null);
  });
});

describe('defaultWriteHousekeepingMarker', () => {
  it('swallows a write whose parent is a regular file', () => {
    const file = path.join(root, 'marker-parent');
    fs.writeFileSync(file, 'x');
    assert.doesNotThrow(() => defaultWriteHousekeepingMarker(path.join(file, 'm'), 1));
  });
});

describe('SessionMemoryExtractor wait guards', () => {
  const provider = { model: 'test', apiKey: 'x', baseUrl: 'http://localhost' } as ProviderConfig;
  it('does not wait on a stale extraction', async () => {
    const ex = new SessionMemoryExtractor(provider, undefined, { extractionStaleThresholdMs: 10, extractionWaitTimeoutMs: 1000 });
    let t = 0;
    ex._now = () => new Date(t);
    ex.markExtractionStarted();
    t = 100;
    let slept = 0;
    ex._sleep = async () => { slept++; };
    await ex.waitForSessionMemoryExtraction();
    assert.equal(slept, 0);
  });
  it('gives up after the wait budget using the real sleep', async () => {
    const ex = new SessionMemoryExtractor(provider, undefined, { extractionStaleThresholdMs: 1_000_000, extractionWaitTimeoutMs: 5 });
    ex._waitPollMs = 2;
    ex.markExtractionStarted();
    await ex.waitForSessionMemoryExtraction();
    assert.equal(ex.isExtractionInProgress(), true);
  });
  it('an error chunk without a message still ends extraction with no facts', async () => {
    const ex = new SessionMemoryExtractor(provider);
    ex._configDir = fs.mkdtempSync(path.join(root, 'cfg-'));
    ex._streamFn = (async function* () { yield { type: 'error' } as unknown as StreamChunk; }) as unknown as SessionMemoryExtractor['_streamFn'];
    assert.deepEqual(await ex.extractFacts([{ toolName: 'bash', output: 'x', isError: false }], []), []);
  });
});

describe('search text helpers', () => {
  it('ignores non-object tool calls', () => {
    assert.equal(computeFlattenedMessageText({ content: 'c', tool_calls: [null, 'x', { function: { name: 'grep' } }] }).includes('grep'), true);
  });
  it('a subsequence-only hit on a role-less message reports role unknown', () => {
    const hits = searchTranscript([{ content: 'hello world' }], 'hlowrd');
    assert.equal(hits.length, 1);
    assert.equal(hits[0]!.role, 'unknown');
  });
});

describe('estimateBlockTokens', () => {
  it('falls back to the flat image estimate without dimensions and tolerates a nameless tool_use', () => {
    assert.equal(estimateBlockTokens({ type: 'image' }), estimateBlockTokens({ type: 'image', source: 'url' }));
    assert.ok(estimateBlockTokens({ type: 'tool_use', name: 5, input: { a: 1 } }) > 0);
  });
});

describe('Skillbook search tie-break', () => {
  it('orders equal matches with equal helpfulness by score', () => {
    const dir = fs.mkdtempSync(path.join(root, 'sb-'));
    const book = new Skillbook(dir);
    const a = book.apply({ type: 'ADD', entry: { section: 'context', issue: 'build one', insight: 'x', keywords: ['k'] } } as never)!;
    const b = book.apply({ type: 'ADD', entry: { section: 'context', issue: 'build two', insight: 'y', keywords: ['k'] } } as never)!;
    book.apply({ type: 'TAG', id: a.id, feedback: 'slightly_helpful' } as never);
    book.apply({ type: 'TAG', id: b.id, feedback: 'essential' } as never);
    assert.deepEqual(book.search('build').map((e) => e.id), [b.id, a.id]);
  });
});
