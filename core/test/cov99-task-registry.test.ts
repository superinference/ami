import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { resetAgentRegistry, persistAgentRegistry, rehydrateAgentRegistry, getAgentByName, uniqueAgentName, readWorktreeBranch } from '../src/tools/task';
import { projectStateDir } from '../src/reference-journal';

let root = '';
let saved: string | undefined;
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-task-reg-'));
  saved = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
  resetAgentRegistry();
});
afterEach(() => {
  resetAgentRegistry();
  if (saved === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = saved;
  fs.rmSync(root, { recursive: true, force: true });
});

const registryFile = () => {
  persistAgentRegistry(root);
  const dir = projectStateDir(root);
  return path.join(dir, fs.readdirSync(dir).find((f) => /agent/i.test(f))!);
};

describe('persisted agent registry', () => {
  it('rehydrates partial and unreadable files without failing', () => {
    const file = registryFile();
    for (const content of ['{}', 'not json', '{"names":{"scout":"task-1"}}']) {
      fs.writeFileSync(file, content);
      assert.doesNotThrow(() => rehydrateAgentRegistry(root));
    }
    assert.equal(getAgentByName('scout'), 'task-1');
    fs.writeFileSync(file, '{"names":{"scout":"task-2"}}');
    rehydrateAgentRegistry(root);
    assert.equal(getAgentByName('scout'), 'task-1', 'an in-memory entry wins over the file');
  });

  it('ignores a state directory that cannot be written', () => {
    fs.writeFileSync(path.join(root, 'data'), 'not a directory');
    assert.doesNotThrow(() => persistAgentRegistry(root));
  });

  it('numbers past live holders of a name', () => {
    const file = registryFile();
    fs.writeFileSync(file, JSON.stringify({ names: { w: 'a', 'w-2': 'b' } }));
    rehydrateAgentRegistry(root);
    assert.equal(uniqueAgentName('w', () => false), 'w-3');
    assert.equal(uniqueAgentName('w', (id) => id === 'b'), 'w-2');
  });
});

describe('worktree branch lookup', () => {
  it('has no branch on a detached head', async () => {
    const repo = path.join(root, 'repo');
    const git = (...args: string[]) => execFileSync('git', args, { cwd: repo, stdio: 'ignore', env: { ...process.env, HOME: root, GIT_CONFIG_NOSYSTEM: '1' } });
    fs.mkdirSync(repo);
    git('init', '-q', '-b', 'main');
    git('-c', 'user.email=t@example.test', '-c', 'user.name=t', 'commit', '-q', '--allow-empty', '-m', 'c');
    assert.equal(await readWorktreeBranch(repo), 'main');
    git('checkout', '-q', '--detach');
    assert.equal(await readWorktreeBranch(repo), undefined);
    assert.equal(await readWorktreeBranch(path.join(root, 'missing')), undefined);
  });
});
