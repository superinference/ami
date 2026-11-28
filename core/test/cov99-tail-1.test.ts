import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { TimingAggregate } from '../src/profiler-compute-statistics';
import { formatResetTime, computeEarlyWarning } from '../src/rate-limit-parser';
import { toListEntryAgent, getSessionDisplayTitle } from '../src/session-session-list-entry';
import { diffOps, createUnifiedPatch } from '../src/cost-tracker-create-unified-patch';
import { getMediaSizeErrorMessage, getPdfPasswordProtectedErrorMessage } from '../src/error-classifier-safety-classifier-failure';
import { readTeamFile, parseDeclaredMembers, parseTeamAllowedPaths } from '../src/tools/team-read-team-file';
import { extractTodosFromTranscript } from '../src/tools/todo-write';
import { classifyBashAccess, describeToolActivity } from '../src/tools/tool-activity-class';
import { isArchivePathSafe, extractZip } from '../src/archive-safety';
import { globalRegex, lineIndexOfOffset } from '../src/code-security-patterns-security-pattern';

describe('empty statistics', () => {
  it('reports zeros before any sample', () => {
    const stats = new TimingAggregate(4, () => 0).statistics();
    assert.deepEqual([stats.count, stats.avgMs, stats.minMs, stats.maxMs, stats.stddevMs], [0, 0, 0, 0, 0]);
  });
});

describe('rate limit presentation', () => {
  it('omits minutes on the hour', () => {
    const onTheHour = new Date();
    onTheHour.setHours(onTheHour.getHours() + 2, 0, 0, 0);
    assert.doesNotMatch(formatResetTime(onTheHour.getTime() / 1000)!, /:\d\d/);
  });

  it('names an unconfigured window by its claim', () => {
    const warning = computeEarlyWarning([{ claimAbbrev: 'zz', surpassedThreshold: 0.9, utilization: 0.95, resetsAt: 1 } as never], []);
    assert.equal(warning?.rateLimitType, 'zz');
  });
});

describe('session labels', () => {
  it('drop an empty agent identity and fall back to nothing without an id', () => {
    assert.equal(toListEntryAgent({}), undefined);
    assert.deepEqual(toListEntryAgent({ color: 'red' } as never), { name: undefined, color: 'red', setting: undefined });
    assert.equal(getSessionDisplayTitle({}), '');
    assert.equal(getSessionDisplayTitle({ id: '123456789' }), '12345678');
  });
});

describe('patch creation', () => {
  it('falls back to a coarse diff for huge differing blocks', () => {
    const a = Array.from({ length: 3000 }, (_, i) => `a${i}`);
    const b = Array.from({ length: 3000 }, (_, i) => `b${i}`);
    const ops = diffOps(a, b);
    assert.equal(ops.filter((o) => o.t === '-').length, 3000);
    assert.equal(ops.filter((o) => o.t === '+').length, 3000);
  });

  it('trims trailing context after the final change', () => {
    const lines = Array.from({ length: 20 }, (_, i) => `l${i}`);
    const patch = JSON.stringify(createUnifiedPatch('f', lines.join('\n'), ['changed', ...lines.slice(1)].join('\n')));
    assert.ok(patch.includes('changed'));
    assert.ok(!patch.includes('l19'));
  });
});

describe('media error guidance', () => {
  it('ignores non-text and picks the password wording', () => {
    assert.equal(getMediaSizeErrorMessage(undefined as never), undefined);
    assert.notEqual(getPdfPasswordProtectedErrorMessage(true), getPdfPasswordProtectedErrorMessage());
  });
});

describe('team declarations', () => {
  it('skip entries that carry no usable name or path', () => {
    assert.deepEqual(parseDeclaredMembers([5, null, { name: 3 }, '', 'scout']).members.map((m) => m.name), ['scout']);
    assert.match(parseTeamAllowedPaths([7]).error!, /non-empty path/);
    assert.deepEqual(parseTeamAllowedPaths([]), { paths: undefined });
  });

  it('tolerate junk members in a stored team file', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-teamfile-'));
    try {
      fs.writeFileSync(path.join(dir, 'team.json'), JSON.stringify({ name: 'a', leadAgentId: 'l', members: [null, 3, { name: 'x', agentId: 'y' }] }));
      assert.equal(readTeamFile(dir)?.name, 'a');
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
});

describe('transcript and activity helpers', () => {
  const call = (name: string, args: string) => ({ role: 'assistant', tool_calls: [{ function: { name, arguments: args } }] });

  it('skip unrelated tool calls when restoring todos', () => {
    const restored = extractTodosFromTranscript([call('todo_write', JSON.stringify({ todos: [] })), call('bash', '{}'), null] as never);
    assert.deepEqual(restored, []);
  });

  it('ignore blank command segments and describe calls without input', () => {
    assert.equal(typeof classifyBashAccess('ls /tmp/ ; ; cat x'), 'object');
    for (const tool of ['file_write', 'bash', 'grep']) assert.doesNotThrow(() => describeToolActivity(tool, undefined));
  });
});

describe('archive and pattern guards', () => {
  it('rejects empty paths and empty archives', () => {
    assert.equal(isArchivePathSafe(''), false);
    assert.equal(isArchivePathSafe('a/b'), true);
    assert.throws(() => extractZip(new Uint8Array(0)), /malformed/);
  });

  it('adds the global flag only when missing', () => {
    const global = /x/g;
    assert.equal(globalRegex(global), global);
    assert.equal(globalRegex(/x/i).flags, 'gi');
    assert.equal(lineIndexOfOffset('a\nb', 99), 1);
  });
});
