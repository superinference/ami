import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { resolveCriticModelLock } from '../src/superinference/types';
import { extractJsonStringField, runAuxQuery } from '../src/title-generator-run-aux-query';
import { linkChildAbortToParent } from '../src/tools/task-link-child-abort-to-parent';
import { ruleIdToLabel, parseFileMode } from '../src/tools/tool-utils-parse-file-mode';
import { unescapeXml } from '../src/xml-escape';
import { findUnsafePatternReason } from '../src/safe-regex';
import { factSimilarity } from '../src/session-memory-session-memory-config';
import { writeResumePointer } from '../src/session-safe-append-transcript';
import { isPreapprovedHost } from '../src/tools/web-preapproved';
import { markTeammateIdle } from '../src/tools/task';
import { restoreTeam, resetTeam } from '../src/tools/team';
import { resetAllMailboxes, peekMailbox, TEAM_LEAD_NAME } from '../src/tools/send-message';
import type { ProviderConfig, ToolContext } from '../src/types';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-small-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));

describe('resolveCriticModelLock', () => {
  it('an unlocked user tier with no model anywhere inherits the main-loop model', () => {
    assert.equal(resolveCriticModelLock({ canUserConfigureCriticModel: true }, undefined), '');
  });
});

describe('extractJsonStringField — truncated replies', () => {
  it('skips a field name not followed by a colon, even at the end of the text', () => {
    assert.equal(extractJsonStringField('{"title"', ['title']), undefined);
    assert.equal(extractJsonStringField('{"title" "x", "name"  :  "ok', ['title', 'name']), 'ok');
  });
  it('turns \\n/\\t/\\r escapes into spaces and keeps other escaped chars', () => {
    assert.equal(extractJsonStringField('{"title": "a\\nb\\qc', ['title']), 'a bqc');
  });
});

describe('runAuxQuery — abort and non-Error throws', () => {
  const provider = {} as ProviderConfig;
  it('an external abort mid-stream is classified as aborted', async () => {
    const ac = new AbortController();
    const stream = async function* (_p: unknown, _m: unknown, _t: unknown, signal: AbortSignal) {
      ac.abort();
      if (signal.aborted) throw 'stopped';
      yield { type: 'done' };
    };
    const out = await runAuxQuery(provider, [], stream as never, ac.signal);
    assert.deepEqual(out.failure, { reason: 'aborted', error: 'stopped' });
  });
});

describe('linkChildAbortToParent', () => {
  it('returns a callable no-op unlink when the parent is already aborted', () => {
    const parent = new AbortController();
    parent.abort('gone');
    const child = new AbortController();
    const unlink = linkChildAbortToParent(parent.signal, child);
    assert.equal(child.signal.reason, 'gone');
    assert.doesNotThrow(unlink);
  });
});

describe('small pure helpers', () => {
  it('ruleIdToLabel keeps an empty segment empty', () => {
    assert.equal(ruleIdToLabel('a--b'), 'A  B');
  });
  it('parseFileMode accepts the full 4-digit range', () => {
    assert.equal(parseFileMode('7777'), 0o7777);
    assert.equal(parseFileMode('0o644'), 0o644);
    assert.equal(parseFileMode('17777'), undefined);
  });
  it('unescapeXml decodes every named entity', () => {
    assert.equal(unescapeXml('&amp;&lt;&gt;&quot;&apos;&nbsp;'), '&<>"\'&nbsp;');
  });
  it('a variable inner group makes its enclosing quantified group unsafe', () => {
    assert.match(findUnsafePatternReason('((a+)b)+') ?? '', /repeats a group/);
    assert.equal(findUnsafePatternReason('((a+)b)c'), null);
  });
  it('factSimilarity of disjoint non-empty facts is 0', () => {
    assert.equal(factSimilarity('alpha', 'beta'), 0);
    assert.equal(factSimilarity('', ''), 1);
  });
  it('path-scoped preapproved entries still match on segment boundaries', () => {
    assert.equal(isPreapprovedHost('github.com', '/anthropics/x'), true);
    assert.equal(isPreapprovedHost('github.com', '/anthropics-evil/x'), false);
  });
});

describe('writeResumePointer', () => {
  it('swallows a write failure when the session dir path is a file', () => {
    const file = path.join(root, 'not-a-dir');
    fs.writeFileSync(file, 'x');
    assert.doesNotThrow(() => writeResumePointer(path.join(file, 'sub'), { sessionId: 'abc-123' }));
  });
});

describe('markTeammateIdle — hook rejection', () => {
  after(() => { resetTeam(); resetAllMailboxes(); });
  it('a rejecting TeammateIdle hook never breaks teardown', async () => {
    const teamDir = path.join(root, 'teams', 't');
    fs.mkdirSync(teamDir, { recursive: true });
    restoreTeam({ name: 't', leadAgentId: 'l', members: [{ name: 'dev', agentId: 'agent-dev', joinedAt: new Date().toISOString() }], createdAt: new Date().toISOString() } as never, teamDir);
    let calls = 0;
    const ctx = { cwd: root, abortSignal: new AbortController().signal, _hookManager: { executeTeammateIdle: async () => { calls++; throw new Error('hook down'); } } } as unknown as ToolContext;
    markTeammateIdle(ctx, 'agent-dev', 'failed');
    await new Promise((r) => setImmediate(r));
    assert.equal(calls, 1);
    assert.equal(JSON.parse(peekMailbox(TEAM_LEAD_NAME).at(-1)!.content).type, 'teammate_terminated');
  });
});
