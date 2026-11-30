/**
 * The real tmux hooks against a stand-in `tmux` on PATH, so the same paths run
 * whether or not the machine has tmux installed. No real tmux is ever started.
 */
import { describe, it, after, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { tmuxSocketHooks } from '../src/utils/tmux-socket';
import { SHELL_DEBUG_ENV } from '../src/utils/shell-debug-env';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'tmux-hooks-'));
const savedPath = process.env.PATH;
const savedDebug = process.env[SHELL_DEBUG_ENV];
after(() => fs.rmSync(root, { recursive: true, force: true }));
afterEach(() => {
  process.env.PATH = savedPath;
  if (savedDebug === undefined) delete process.env[SHELL_DEBUG_ENV];
  else process.env[SHELL_DEBUG_ENV] = savedDebug;
  mock.restoreAll();
});

/** Point PATH at a directory holding a fake tmux with the given exit status (or none). */
function usePath(status: number | undefined): string {
  const dir = fs.mkdtempSync(path.join(root, 'bin-'));
  const log = path.join(dir, 'args.log');
  if (status !== undefined) {
    fs.writeFileSync(path.join(dir, 'tmux'), `#!/bin/sh\necho "$@" >> '${log}'\nexit ${status}\n`, { mode: 0o755 });
  }
  process.env.PATH = dir;
  return log;
}

describe('tmux hooks', { skip: process.platform === 'win32' }, () => {
  it('reports tmux as available only when it exists and answers', () => {
    usePath(undefined);
    assert.equal(tmuxSocketHooks.probeTmuxAvailable(), false);
    usePath(1);
    assert.equal(tmuxSocketHooks.probeTmuxAvailable(), false);
    const log = usePath(0);
    assert.equal(tmuxSocketHooks.probeTmuxAvailable(), true);
    assert.equal(fs.readFileSync(log, 'utf8'), '-V\n');
  });

  it('kills only the named server and swallows an unusable socket path', () => {
    const log = usePath(0);
    tmuxSocketHooks.killAmiTmuxServerSync('/nowhere/private.sock');
    assert.equal(fs.readFileSync(log, 'utf8'), '-S /nowhere/private.sock kill-server\n');
    assert.doesNotThrow(() => tmuxSocketHooks.killAmiTmuxServerSync('bad\0path'));
    assert.equal(fs.readFileSync(log, 'utf8'), '-S /nowhere/private.sock kill-server\n');
  });

  it('falls back to uid 0 where the platform has none', () => {
    const getuid = process.getuid;
    try {
      process.getuid = () => 4242;
      assert.equal(tmuxSocketHooks.getuid(), 4242);
      process.getuid = undefined;
      assert.equal(tmuxSocketHooks.getuid(), 0);
    } finally {
      process.getuid = getuid;
    }
  });

  it('writes diagnostics only when shell debugging is on', () => {
    const lines: string[] = [];
    mock.method(process.stderr, 'write', ((chunk: unknown) => { lines.push(String(chunk)); return true; }) as never);
    delete process.env[SHELL_DEBUG_ENV];
    tmuxSocketHooks.onDebug('quiet');
    process.env[SHELL_DEBUG_ENV] = '1';
    tmuxSocketHooks.onDebug('loud');
    mock.restoreAll();
    assert.deepEqual(lines.filter((l) => l.startsWith('[tmux-socket]')), ['[tmux-socket] loud\n']);
  });
});
