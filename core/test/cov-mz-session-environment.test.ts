import { describe, it, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  hookEnvFragmentPath, sortHookEnvFiles, errText, clearCwdEnvFiles, invalidateSessionEnvCache,
  getSessionEnvironmentScript, describeSessionEnvironment, sessionEnvDirPath, _sessionEnvHooks,
} from '../src/session-environment';
import { formatWorkflowProgress, parseWorkflowProgress } from '../src/workflow-progress';

function home(): NodeJS.ProcessEnv {
  return { HOME: fs.mkdtempSync(path.join(os.tmpdir(), 'sess-env-')) };
}

beforeEach(() => invalidateSessionEnvCache());

describe('session-environment edges', () => {
  it('hookEnvFragmentPath accepts env events and rejects others / bad indexes', () => {
    const env = home();
    const p = hookEnvFragmentPath('s1', 'SessionStart', 2, env);
    assert.equal(p, path.join(sessionEnvDirPath('s1', env), 'sessionstart-hook-2.sh'));
    assert.equal(hookEnvFragmentPath('s1', 'preToolUse', 0, env), null);
    assert.equal(hookEnvFragmentPath('s1', 'setup', -1, env), null);
    assert.equal(hookEnvFragmentPath('s1', 'setup', 1.5, env), null);
  });

  it('sortHookEnvFiles handles unmatched names on either side', () => {
    assert.ok(sortHookEnvFiles('setup-hook-1.sh', 'junk') < 0);
    assert.ok(sortHookEnvFiles('junk', 'setup-hook-1.sh') > 0);
    assert.equal(sortHookEnvFiles('junk', 'other'), 0);
    assert.ok(sortHookEnvFiles('setup-hook-2.sh', 'setup-hook-10.sh') < 0);
  });

  it('errText stringifies non-Errors', () => {
    assert.equal(errText(new Error('m')), 'm');
    assert.equal(errText(42), '42');
  });

  it('clearCwdEnvFiles logs (does not throw) a non-ENOENT failure', async () => {
    const env = home();
    const dir = sessionEnvDirPath('s2', env);
    fs.mkdirSync(path.dirname(dir), { recursive: true });
    fs.writeFileSync(dir, 'not a dir');
    await assert.doesNotReject(clearCwdEnvFiles('s2', env));
  });

  it('script assembly tolerates unreadable fragments and a non-directory env dir', { skip: process.platform === 'win32' && 'needs session env files and /proc' }, async () => {
    const env = home();
    const dir = sessionEnvDirPath('s3', env);
    fs.mkdirSync(path.join(dir, 'setup-hook-0.sh'), { recursive: true }); // EISDIR on read
    fs.writeFileSync(path.join(dir, 'sessionstart-hook-1.sh'), 'export A=1\n');
    assert.equal(await getSessionEnvironmentScript('s3', env), 'export A=1');

    invalidateSessionEnvCache();
    const env2 = home();
    const dir2 = sessionEnvDirPath('s4', env2);
    fs.mkdirSync(path.dirname(dir2), { recursive: true });
    fs.writeFileSync(dir2, 'file');
    assert.equal(await getSessionEnvironmentScript('s4', env2), null);
  });

  it('describeSessionEnvironment reports policy', () => {
    const env = { ...home(), CLAUDE_ENV_FILE: ' /x ' };
    const d = describeSessionEnvironment(env);
    assert.equal(d.envFileConfigured, 'CLAUDE_ENV_FILE');
    assert.deepEqual(d.hookEvents, ['setup', 'sessionstart', 'cwdchanged', 'filechanged']);
    assert.equal(d.supported, _sessionEnvHooks.platform !== 'win32');
    assert.equal(describeSessionEnvironment(home()).envFileConfigured, null);
    const saved = _sessionEnvHooks.platform;
    _sessionEnvHooks.platform = 'win32';
    try { assert.equal(describeSessionEnvironment(home()).supported, false); } finally { _sessionEnvHooks.platform = saved; }
  });
});

describe('workflow-progress', () => {
  it('formats and parses round-trip', () => {
    assert.equal(formatWorkflowProgress({ phase: 'Analyze', done: 1, total: 4 }), 'Analyze · 1/4 agents');
    assert.equal(formatWorkflowProgress({ done: 0, total: 2 }), '0/2 agents');
    assert.deepEqual(parseWorkflowProgress('Analyze · 1/4 agents'), { phase: 'Analyze', done: 1, total: 4 });
    assert.deepEqual(parseWorkflowProgress('3/5 agents'), { done: 3, total: 5 });
    assert.equal(parseWorkflowProgress(undefined), null);
    assert.equal(parseWorkflowProgress('running'), null);
  });
});

import {
  unescapeJsonString, extractJsonStringField, contentToTexts, collectMeaningfulPrompts, COMPACTION_SUMMARY_PREFIX,
} from '../src/session-unescape-json-string';
import type { Message } from '../src/types';

describe('session-unescape-json-string edges', () => {
  it('decodes \\r \\b \\f and unknown escapes', () => {
    assert.equal(unescapeJsonString('a\\rb\\bc\\fd\\qe'), 'a\rb\bc\fdqe');
  });
  it('skips a key occurrence used as a value', () => {
    assert.equal(extractJsonStringField('{"x":"title" , "title" : "T"}', 'title'), 'T');
  });
  it('blob ref without preview yields nothing', () => {
    assert.deepEqual(contentToTexts({ __siSessionBlob: 'h', preview: '', length: 1 }), []);
    assert.deepEqual(contentToTexts({ __siSessionBlob: 'h', preview: 'p', length: 1 }), ['p']);
  });
  it('collectMeaningfulPrompts skips meta, empty, summaries and keeps the first command', () => {
    const msgs = [
      { role: 'user', content: 'meta', isMeta: true },
      { role: 'user', content: '<system-reminder>x</system-reminder>' },
      { role: 'user', content: `${COMPACTION_SUMMARY_PREFIX} old` },
      { role: 'user', content: '<command-name>/one</command-name>' },
      { role: 'user', content: '<command-name>/two</command-name>' },
      { role: 'user', content: 'real prompt' },
    ] as unknown as Message[];
    const r = collectMeaningfulPrompts(msgs);
    assert.equal(r.commandFallback, '/one');
    assert.deepEqual(r.prompts, ['real prompt']);
  });
});

import {
  applyFileContribution, getProcessCommand, readLockPayload, readSessionFence, SESSION_LOCK_FILE,
} from '../src/session-session-diff-tracker';
import { parseCompactBoundaryLine, isAttributionSnapshotLine } from '../src/session-session';

describe('session diff tracker + session line parsers', () => {
  it('applyFileContribution accumulates positive contributions only', () => {
    const t: Record<string, { contentHash: string; agentContribution: number; mtime: number }> = {};
    applyFileContribution(t, 'a', 'x', 5, 1);
    applyFileContribution(t, 'a', 'y', -3, 2);
    assert.equal(t.a.agentContribution, 5);
    assert.equal(t.a.mtime, 2);
  });
  it('getProcessCommand returns null for a pid that does not exist', { skip: process.platform === 'win32' && 'needs session env files and /proc' }, () => {
    assert.equal(getProcessCommand(2 ** 22 + 12345), null);
    assert.equal(getProcessCommand(1), null);
    assert.ok((getProcessCommand(process.pid) ?? '').length > 0);
  });
  it('readLockPayload defaults optional fields', () => {
    const d = fs.mkdtempSync(path.join(os.tmpdir(), 'lock-'));
    const p = path.join(d, SESSION_LOCK_FILE);
    fs.writeFileSync(p, JSON.stringify({ pid: 5, startedAt: 'x', execPath: 7 }));
    const r = readLockPayload(p);
    assert.equal(r?.startedAt, 0);
    assert.equal(r?.execPath, '');
    assert.equal(readSessionFence(d), null);
    fs.writeFileSync(p, JSON.stringify({ pid: 5, runtimeFence: 4 }));
    assert.equal(readSessionFence(d), 4);
    const saved = process.env.AMI_DISABLE_SESSION_LOCK;
    process.env.AMI_DISABLE_SESSION_LOCK = '1';
    try { assert.equal(readSessionFence(d), null); } finally {
      if (saved === undefined) delete process.env.AMI_DISABLE_SESSION_LOCK; else process.env.AMI_DISABLE_SESSION_LOCK = saved;
    }
  });
  it('line parsers reject malformed JSON and non-objects', () => {
    assert.equal(parseCompactBoundaryLine('{bad'), null);
    assert.equal(parseCompactBoundaryLine('[1]'), null);
    assert.equal(isAttributionSnapshotLine('{"type":"attribution-snapshot"'), false);
  });
});

import { matchSnippet, flattenContent } from '../src/session-search-match-snippet';

describe('session-search-match-snippet edges', () => {
  it('matchSnippet falls back to the earliest term when the phrase is absent', () => {
    const text = 'a'.repeat(500) + 'beta' + 'b'.repeat(100) + 'alpha' + 'c'.repeat(500);
    const s = matchSnippet(text, ['alpha', 'beta'], 'alpha beta', 50);
    assert.ok(s.includes('beta'));
    assert.ok(s.startsWith('…') && s.endsWith('…'));
    const tail = matchSnippet('x'.repeat(100) + 'zed', ['zed'], '', 20);
    assert.ok(tail.startsWith('…') && tail.length <= 20 && tail.includes('ze'));
  });
  it('flattenContent handles string blocks, thinking and nested content', () => {
    const out = flattenContent(['plain', null, 7, { thinking: 'thought' }, { type: 'x', content: [{ text: 'nested' }] }]);
    assert.equal(out, 'plain thought nested');
  });
});
