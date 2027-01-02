import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ProcessManager, spawnHooks, osHooks } from '../src/process-manager';
import { getCachedGitBashPath } from '../src/utils/shell';

const real = { spawn: spawnHooks.spawn, ...osHooks };

afterEach(() => {
  spawnHooks.spawn = real.spawn;
  osHooks.platform = real.platform;
  osHooks.gitBash = real.gitBash;
});

const GIT_BASH = 'C:\\Program Files\\Git\\bin\\bash.exe';

/** What a background command is started with on `platform`, and the task it made. */
function started(platform: NodeJS.Platform, command: string, gitBash: string | null = GIT_BASH) {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-cmdline-'));
  let seen: { shell: string; args: string[] } | undefined;
  osHooks.platform = () => platform;
  osHooks.gitBash = () => gitBash;
  spawnHooks.spawn = (shell, args) => {
    seen = { shell, args };
    return Object.assign(new EventEmitter(), { pid: 4242, stdout: new EventEmitter(), stderr: new EventEmitter(), unref() {}, kill: () => true }) as never;
  };
  const pm = new ProcessManager(cwd);
  const id = pm.spawn(command, { cwd });
  return { seen, task: pm.get(id)!, output: () => pm.getOutput(id)!.output };
}

const QUOTED = 'node -e "console.log(\'a b\')"';

describe('the Windows shell seam', () => {
  it('is the discovered Git Bash unless a test replaces it', () => {
    assert.equal(real.gitBash(), getCachedGitBashPath());
  });
});

describe('ProcessManager: the command line of a background command', () => {
  it('runs through Git Bash on Windows, like a foreground command, never cmd', () => {
    assert.deepEqual(started('win32', QUOTED).seen, { shell: GIT_BASH, args: ['-c', QUOTED] });
  });

  it('repairs a Windows null redirect, which bash would write to a file', () => {
    assert.deepEqual(started('win32', 'x 2>nul').seen?.args, ['-c', 'x 2>/dev/null']);
  });

  it('fails with what to install when Windows has no Git Bash', () => {
    const { seen, task, output } = started('win32', QUOTED, null);
    assert.equal(seen, undefined, 'nothing is started');
    assert.equal(task.status, 'failed');
    assert.match(output(), /git/i);
  });

  it('is one argument to bash elsewhere', () => {
    assert.deepEqual(started('linux', QUOTED).seen, { shell: 'bash', args: ['-c', QUOTED] });
  });
});
