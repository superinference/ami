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

describe('exit-worktree guard rails', () => {
  it('refuses to merge when the main checkout moved off the original branch', async () => {
    const tree = await enter('moved-main');
    fs.writeFileSync(path.join(tree, 'w'), 'w');
    git(tree, 'add', 'w'); git(tree, 'commit', '-q', '-m', 'work');
    git(repo, 'checkout', '-q', '-b', 'elsewhere');
    const result = await exitWorktreeTool.execute({ action: 'merge' }, context(tree));
    assert.equal(result.isError, true);
    assert.match(result.output, /cannot merge .* "elsewhere", not the original branch/s);
  });

  it('refuses to merge into a main checkout with uncommitted changes', async () => {
    const tree = await enter('dirty-main');
    fs.writeFileSync(path.join(tree, 'w'), 'w');
    git(tree, 'add', 'w'); git(tree, 'commit', '-q', '-m', 'work');
    fs.writeFileSync(path.join(repo, '.gitignore'), '.ami/\nextra\n');
    const result = await exitWorktreeTool.execute({ action: 'merge' }, context(tree));
    assert.equal(result.isError, true);
    assert.match(result.output, /has uncommitted changes/);
  });

  it('aborts a conflicting merge and keeps the worktree', async () => {
    const tree = await enter('conflict');
    fs.writeFileSync(path.join(tree, 'README'), 'from worktree\n');
    git(tree, 'add', 'README'); git(tree, 'commit', '-q', '-m', 'wt');
    fs.writeFileSync(path.join(repo, 'README'), 'from main\n');
    git(repo, 'add', 'README'); git(repo, 'commit', '-q', '-m', 'main');
    const result = await exitWorktreeTool.execute({ action: 'merge' }, context(tree));
    assert.equal(result.isError, true);
    assert.match(result.output, /merge of .* failed \(likely a conflict\) and was aborted/);
    assert.ok(fs.existsSync(tree), 'the worktree is preserved');
    assert.equal(git(repo, 'status', '--porcelain'), '');
  });

  it('refuses to stash when unpushed commits would be left behind', async () => {
    const tree = await enter('unpushed');
    fs.writeFileSync(path.join(tree, 'w'), 'w');
    git(tree, 'add', 'w'); git(tree, 'commit', '-q', '-m', 'work');
    fs.writeFileSync(path.join(tree, 'dirty'), 'd');
    const result = await exitWorktreeTool.execute({ action: 'stash' }, context(tree));
    assert.equal(result.isError, true);
    assert.match(result.output, /unpushed commit/);
  });
});
