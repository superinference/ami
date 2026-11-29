/** enter/exit worktree flows in a throwaway repository created for each test. */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { enterWorktreeTool, _enterWorktreeHooks } from '../src/tools/enter-worktree';
import { exitWorktreeTool } from '../src/tools/exit-worktree';
import { setWorktreeSession } from '../src/worktree-manager';

let root = '';
let repo = '';
let saved: Record<string, string | undefined> = {};
const git = (cwd: string, ...args: string[]) => execFileSync('git', args, { cwd, encoding: 'utf-8' }).trim();

beforeEach(() => {
  root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-exitwt-')));
  saved = Object.fromEntries(['HOME', 'SUPERINFERENCE_DATA_DIR', 'GIT_AUTHOR_NAME', 'GIT_AUTHOR_EMAIL', 'GIT_COMMITTER_NAME', 'GIT_COMMITTER_EMAIL'].map((k) => [k, process.env[k]]));
  Object.assign(process.env, {
    HOME: path.join(root, 'home'), SUPERINFERENCE_DATA_DIR: path.join(root, 'data'),
    GIT_AUTHOR_NAME: 't', GIT_AUTHOR_EMAIL: 't@example.test', GIT_COMMITTER_NAME: 't', GIT_COMMITTER_EMAIL: 't@example.test',
  });
  repo = path.join(root, 'repo');
  fs.mkdirSync(repo);
  git(repo, 'init', '-q', '-b', 'main');
  fs.writeFileSync(path.join(repo, '.gitignore'), '.ami/\n');
  git(repo, 'add', '.');
  git(repo, 'commit', '-q', '-m', 'base');
  setWorktreeSession(null);
});
afterEach(() => {
  mock.restoreAll();
  setWorktreeSession(null);
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(root, { recursive: true, force: true });
});

const context = (cwd: string, extra: Record<string, unknown> = {}) => ({ cwd, abortSignal: new AbortController().signal, ...extra }) as never;

async function enter(name: string) {
  const ctx = context(repo);
  const result = await enterWorktreeTool.execute({ name }, ctx);
  assert.notEqual(result.isError, true, result.output);
  return (result.metadata as { worktreePath: string }).worktreePath;
}

describe('merging a worktree back', () => {
  it('reports merged commits and discarded files', async () => {
    const tree = await enter('merge-me');
    fs.writeFileSync(path.join(tree, 'committed'), 'c');
    git(tree, 'add', 'committed');
    git(tree, 'commit', '-q', '-m', 'work');
    fs.writeFileSync(path.join(tree, 'scratch'), 's');
    const result = await exitWorktreeTool.execute({ action: 'merge', discard_changes: true }, context(tree));
    assert.match(result.output, /merged into main.*1 commit merged.*discarded 1 uncommitted file/is, result.output);
  });

  it('omits both counts when there was nothing to carry or lose', async () => {
    const tree = await enter('empty');
    const result = await exitWorktreeTool.execute({ action: 'merge' }, context(tree));
    assert.doesNotMatch(result.output, /commits? merged|discarded/);
  });

  it('has no branch label for a detached worktree left in place', async () => {
    const tree = await enter('detached');
    git(tree, 'checkout', '-q', '--detach');
    setWorktreeSession(null);
    const result = await exitWorktreeTool.execute({ action: 'keep' }, context(tree));
    assert.match(result.output, /^Worktree kept: your work is saved at /);
    assert.doesNotMatch(result.output, /\(branch /);
    assert.ok(fs.existsSync(tree));
  });

  it('removes a worktree that has no tracked session', async () => {
    const tree = await enter('orphan');
    setWorktreeSession(null);
    const result = await exitWorktreeTool.execute({ action: 'remove', discard_changes: true }, context(tree));
    assert.match(result.output, /nothing to remove\. No filesystem changes made/);
    assert.ok(fs.existsSync(tree), 'an untracked worktree is never deleted');
  });
});

describe('re-entering and listing', () => {
  it('lists registered worktrees, with and without branches, for a wrong path', async () => {
    const tree = await enter('listed');
    git(tree, 'checkout', '-q', '--detach');
    setWorktreeSession(null);
    const stray = path.join(root, 'stray');
    fs.mkdirSync(stray);
    const result = await enterWorktreeTool.execute({ path: stray }, context(repo));
    assert.match(result.output, /not a registered worktree[\s\S]*Available worktrees:/, result.output);
  });

  it('passes symlink warnings on when creating and when resuming', async () => {
    mock.method(_enterWorktreeHooks, 'symlinkLargeDirs', () => ['could not link vendor']);
    await enter('warned');
    setWorktreeSession(null);
    const again = await enterWorktreeTool.execute({ name: 'warned' }, context(repo, { _hookManager: { getSummary: () => ({}) } }));
    assert.match(again.output, /Warning: could not link vendor/, again.output);
  });
});
