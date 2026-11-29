import { describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { RateLimitTracker } from '../src/rate-limiter';
import { isHomeDirectory, resourceTier } from '../src/safe-mode';
import { classifyDockerError, mentionsPathOutsideProject } from '../src/tools/docker-sandbox-docker-sandbox-config';
import { annotateStderrWithSandboxFailures, detectWorktreeMainRepoPath } from '../src/tools/docker-sandbox';
import { suggestPathCorrection, suggestPathUnderCwd } from '../src/tools/path-suggest';
import { isPathSafe, stripTrailingSep, abbreviateHome } from '../src/utils/path';
import { normalizeMcpServerEntry, detectWindowsNpxWrapperWarning } from '../src/mcp/manager-resolve-mcp-server-headers';
import { stableStringifyForHash } from '../src/mcp/manager-find-mcp-config-scopes';
import { redactTokenBody, retryWithBackoff } from '../src/mcp/oauth-auth-server-metadata';
import { getProcessCommand, readLockPayload, readSessionFence } from '../src/session-session-diff-tracker';
import { classifyRepoRemote, readRefFrom } from '../src/utils/git-normalize-git-remote-url';
import { findExact, findBlockAnchor } from '../src/tools/fuzzy-match-desanitizations';
import { taskOutputTool } from '../src/tools/task-output';
import { notebookEditTool } from '../src/tools/notebook-edit';

const withTemp = async (fn: (dir: string) => unknown) => {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-tail3-')));
  try { await fn(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
};

describe('rate limit headers', () => {
  it('bounds malformed and already-expired reset windows', () => {
    const tracker = new RateLimitTracker() as unknown as {
      parseDuration(v: string): number;
      burnRateWarns(b: unknown, w: number, u: number): boolean;
    };
    assert.equal(tracker.parseDuration('soon'), 60_000);
    assert.equal(tracker.parseDuration('9'.repeat(400)), 60_000);
    assert.equal(tracker.parseDuration('2'), 2000);
    assert.equal(tracker.burnRateWarns({ resetAt: Date.now() - 1 }, 1000, 1), false);
  });
});

describe('trust and sandbox classification', () => {
  it('recognises only the home directory itself', () => {
    assert.equal(isHomeDirectory(''), false);
    assert.equal(isHomeDirectory(os.homedir()), true);
    assert.equal(isHomeDirectory(undefined as never), false);
    assert.equal(resourceTier('unlisted' as never), 'allowed');
  });

  it('classifies errors with no message and stderr with no paths', () => {
    assert.equal(classifyDockerError(null), 'daemon-unreachable');
    assert.equal(classifyDockerError('spawn ENOENT'), 'cli-missing');
    assert.equal(mentionsPathOutsideProject('nothing here', '/p'), false);
  });

  it('explains a blocked network without naming an unknown host', () => {
    const note = annotateStderrWithSandboxFailures('tool sync', 'getaddrinfo EAI_AGAIN', { allowNetwork: false, projectDir: '/p' });
    assert.doesNotMatch(note, /host "/);
    assert.equal(annotateStderrWithSandboxFailures('x', '', { allowNetwork: false, projectDir: '/p' }), '');
    assert.equal(detectWorktreeMainRepoPath(''), null);
  });
});

describe('path helpers', () => {
  it('resolves relative inputs against the workspace', async () => {
    await withTemp((dir) => {
      fs.writeFileSync(path.join(dir, 'readme.md'), '');
      assert.equal(suggestPathCorrection('readme.md', dir).kind, 'none');
      assert.equal(suggestPathUnderCwd('/definitely/missing/x', '/also/missing'), undefined);
      assert.equal(suggestPathUnderCwd('/etc/hosts', dir), undefined);
    });
  });

  it('keeps roots intact and abbreviates a root home', () => {
    assert.equal(stripTrailingSep('/'), '/');
    assert.equal(stripTrailingSep('/a/'), '/a');
    assert.equal(abbreviateHome('/a/b', '/'), '~/a/b');
    assert.equal(isPathSafe('x', '/work'), true);
    assert.equal(isPathSafe('/etc/passwd', '/work'), false);
  });
});

describe('MCP helpers', () => {
  it('leave non-object entries and configless commands alone', () => {
    assert.equal(normalizeMcpServerEntry('x'), 'x');
    assert.equal(detectWindowsNpxWrapperWarning({ url: 'http://x' } as never, 'win32'), null);
    assert.equal(detectWindowsNpxWrapperWarning({} as never, 'win32'), null);
    assert.equal(stableStringifyForHash(undefined), 'null');
    assert.equal(redactTokenBody(undefined), '');
  });

  it('backs off with its own timer when none is injected', async () => {
    let calls = 0;
    const keepAlive = setInterval(() => {}, 1000);
    try {
      assert.equal(await retryWithBackoff(async () => { if (++calls === 1) throw Object.assign(new Error('reset'), { code: 'ECONNRESET' }); return calls; }, { baseMs: 1, shouldRetry: () => true } as never), 2);
    } finally { clearInterval(keepAlive); }
  });
});

describe('lock and ref files', () => {
  it('never inspects system pids and defaults a missing start time', async () => {
    assert.equal(getProcessCommand(1), null);
    await withTemp((dir) => {
      const lock = path.join(dir, '.session.lock');
      fs.writeFileSync(lock, '{"pid":5}');
      assert.equal(readLockPayload(lock)?.startedAt, 0);
      assert.equal(readSessionFence(path.join(dir, 'none')), null);
    });
  });

  it('stops symbolic-ref cycles and skips malformed packed entries', async () => {
    await withTemp((dir) => {
      fs.writeFileSync(path.join(dir, 'LOOP'), 'ref: LOOP');
      assert.equal(readRefFrom(dir, 'LOOP', 0), null);
      fs.writeFileSync(path.join(dir, 'packed-refs'), `# header\nnospace\n${'a'.repeat(40)} refs/heads/x\n`);
      assert.equal(readRefFrom(dir, 'refs/heads/x', 0), 'a'.repeat(40));
      assert.equal(classifyRepoRemote(dir, []), 'none');
    });
  });
});

describe('block matching', () => {
  it('rejects empty patterns and mismatched end anchors', () => {
    assert.deepEqual(findExact('abc', ''), []);
    assert.deepEqual(findBlockAnchor('a\nb\nc\n', 'a\nx\nz\n'), []);
    assert.equal(findBlockAnchor('a\nb\nc', 'a\nq\nc').length, 1);
  });
});

describe('background output notices', () => {
  it('always has an activity phrase for notebook edits', () => {
    assert.equal(notebookEditTool.getActivityDescription!({}), 'Editing notebook');
  });
});
