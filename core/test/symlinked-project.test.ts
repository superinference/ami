/** A project reached through a symlink (macOS `/tmp`, `/var`) is still the project. */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { resolveFilePath } from '../src/tools/tool-utils-resolve-file-path';
import { listDirTool } from '../src/tools/list-dir';
import { exitWorktreeTool } from '../src/tools/exit-worktree';
import { setWorktreeSession, getCurrentWorktreeSession } from '../src/worktree-manager';
import { SessionManager } from '../src/session';
import { searchSessions } from '../src/session-search';
import type { ToolContext } from '../src/types';

let base: string;
let real: string;
let link: string;
const ctx = (cwd: string) => ({ cwd, filesRead: new Set<string>() }) as unknown as ToolContext;

before(() => {
  base = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-link-')));
  real = path.join(base, 'real');
  link = path.join(base, 'link');
  fs.mkdirSync(path.join(real, 'sub'), { recursive: true });
  fs.writeFileSync(path.join(real, 'sub', 'a.txt'), 'a');
  fs.writeFileSync(path.join(base, 'outside.txt'), 'x');
  fs.symlinkSync(real, link, 'dir');
});
after(() => fs.rmSync(base, { recursive: true, force: true }));

describe('a project opened through a symlink', { skip: process.platform === 'win32' }, () => {
  it('reads and creates its own files', () => {
    assert.equal(resolveFilePath('sub/a.txt', link).error, undefined);
    assert.equal(resolveFilePath('sub/new.txt', link).error, undefined);
    assert.equal(resolveFilePath('sub/a.txt', real, [link]).error, undefined);
  });

  it('still refuses a link that leaves it', () => {
    fs.symlinkSync(path.join(base, 'outside.txt'), path.join(real, 'out'));
    assert.match(resolveFilePath('out', link).error!.output, /outside the workspace via symlink/);
    fs.symlinkSync(base, path.join(real, 'up'), 'dir');
    assert.match(resolveFilePath('up/new.txt', link).error!.output, /outside the workspace via symlink/);
  });

  it('lists its own folders', async () => {
    const result = await listDirTool.execute!({ path: 'sub' }, ctx(link));
    assert.ok(!result.isError, result.output);
    assert.match(result.output, /a\.txt/);
  });

  it('lets the session that owns a worktree leave it', async () => {
    const wt = path.join(link, '.ami', 'worktrees', 'w1');
    fs.mkdirSync(wt, { recursive: true });
    execFileSync('git', ['init', '-q'], { cwd: wt });
    setWorktreeSession({ originalCwd: link, worktreePath: wt, worktreeName: 'w1', worktreeBranch: 'b', createdAt: new Date().toISOString() });
    const result = await exitWorktreeTool.execute!({ action: 'keep' }, ctx(wt));
    assert.match(result.output, /Worktree kept/);
    assert.equal(getCurrentWorktreeSession(), null);
  });
});

describe('searching saved sessions', () => {
  it('finds them from a subfolder of the repository they were saved in', () => {
    const repo = path.join(base, 'repo');
    fs.mkdirSync(path.join(repo, 'deep'), { recursive: true });
    execFileSync('git', ['init', '-q'], { cwd: repo });
    const now = Date.now();
    new SessionManager(repo).save({ id: 'zeta-session', tag: 'zeta-tag', messages: [{ role: 'user', content: 'zeta body' }], model: 'zeta-1', createdAt: now, updatedAt: now } as never);
    assert.ok(searchSessions(path.join(repo, 'deep'), 'zeta-tag').some((r) => r.sessionId === 'zeta-session'));
  });
});
