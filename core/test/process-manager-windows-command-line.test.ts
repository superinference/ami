import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ProcessManager, spawnHooks, osHooks } from '../src/process-manager';

const realSpawn = spawnHooks.spawn;
const realPlatform = osHooks.platform;

afterEach(() => {
  spawnHooks.spawn = realSpawn;
  osHooks.platform = realPlatform;
});

/** What a background command is started with on `platform`. */
function startedWith(platform: NodeJS.Platform, command: string) {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-cmdline-'));
  let seen: { shell: string; args: string[]; verbatim: unknown } | undefined;
  osHooks.platform = () => platform;
  spawnHooks.spawn = (shell, args, options) => {
    seen = { shell, args, verbatim: options.windowsVerbatimArguments };
    const proc = Object.assign(new EventEmitter(), { pid: 4242, stdout: new EventEmitter(), stderr: new EventEmitter(), unref() {}, kill: () => true });
    return proc as never;
  };
  new ProcessManager(cwd).spawn(command, { cwd });
  return seen!;
}

const QUOTED = 'node -e "console.log(\'a b\')"';

describe('ProcessManager: the command line of a background command', () => {
  it('reaches cmd.exe as typed, so its double quotes survive', () => {
    assert.deepEqual(startedWith('win32', QUOTED), { shell: 'cmd', args: ['/d', '/s', '/c', `"${QUOTED}"`], verbatim: true });
  });

  it('is one argument to bash elsewhere', () => {
    assert.deepEqual(startedWith('linux', QUOTED), { shell: 'bash', args: ['-c', QUOTED], verbatim: undefined });
  });
});
