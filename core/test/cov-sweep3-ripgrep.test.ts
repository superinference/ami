/**
 * ripgrep edges: a managed path that already exists (but is not a usable file)
 * is not re-downloaded and announced as installed, and the status report never
 * claims a cached probe result.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { prepareRipgrep, resetRipgrepInstallState, ripgrepInstallHooks, setRipgrepAutoInstall } from '../src/tools/ripgrep-install';
import { getRipgrepStatus, managedRipgrepPath, resetRipgrepStatus } from '../src/tools/ripgrep-config';

const realHooks = { ...ripgrepInstallHooks };
const tmps: string[] = [];
afterEach(() => {
  Object.assign(ripgrepInstallHooks, realHooks);
  resetRipgrepInstallState();
  resetRipgrepStatus();
  for (const d of tmps.splice(0)) fs.rmSync(d, { recursive: true, force: true });
});

describe('ripgrep sweep3', () => {
  it('reports an existing managed path as present without downloading or a note', async () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'sweep3-rg-home-'));
    const emptyPath = fs.mkdtempSync(path.join(os.tmpdir(), 'sweep3-rg-path-'));
    tmps.push(home, emptyPath);
    fs.mkdirSync(managedRipgrepPath(home, 'linux'), { recursive: true }); // a directory, not a binary
    let fetches = 0;
    Object.assign(ripgrepInstallHooks, {
      platform: () => 'linux' as NodeJS.Platform,
      arch: () => 'x64',
      homedir: () => home,
      fetch: async () => { fetches++; throw new Error('no network in tests'); },
    });
    setRipgrepAutoInstall(true);
    const env = { HOME: home, PATH: emptyPath };
    const prepared = await prepareRipgrep(env);
    assert.deepEqual(prepared, { config: { mode: 'system', command: 'rg' } });
    assert.equal(fetches, 0);
  });

  it('reports an unknown working flag', () => {
    assert.deepEqual(getRipgrepStatus({ PATH: '', HOME: '/nonexistent-sweep3' }), { mode: 'system', path: 'rg', working: null });
  });
});
