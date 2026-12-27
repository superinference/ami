// Managed ripgrep install failure reasons: a non-Error rejection from the
// download and a home whose bin dir cannot be created (marker write fails too).
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ensureManagedRipgrep, resetRipgrepInstallState, ripgrepInstallHooks } from '../src/tools/ripgrep-install';

describe('ensureManagedRipgrep failure reasons', () => {
  const saved = { ...ripgrepInstallHooks };
  let dir: string;
  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-rg-'));
    resetRipgrepInstallState();
    Object.assign(ripgrepInstallHooks, {
      platform: () => 'linux',
      arch: () => 'x64',
      assets: () => ({ 'linux-x64': { file: 'rg.tar.gz', sha256: '0'.repeat(64) } }),
      releaseUrl: (f: string) => `http://127.0.0.1:9/${f}`,
    });
  });
  afterEach(() => {
    Object.assign(ripgrepInstallHooks, saved);
    resetRipgrepInstallState();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it('reports a string rejection from the download as the reason', async () => {
    Object.assign(ripgrepInstallHooks, {
      homedir: () => dir,
      fetch: async () => { throw 'network down'; },
    });
    const r = await ensureManagedRipgrep();
    assert.deepEqual(r, { ok: false, reason: 'network down' });
  });

  it('fails cleanly when the bin dir cannot be created', async () => {
    const homeFile = path.join(dir, 'home-is-a-file');
    fs.writeFileSync(homeFile, '');
    let fetched = 0;
    Object.assign(ripgrepInstallHooks, {
      homedir: () => homeFile,
      fetch: async () => { fetched++; throw new Error('unreachable'); },
    });
    const r = await ensureManagedRipgrep();
    assert.equal(r.ok, false);
    assert.equal(fetched, 0);
    assert.match((r as { reason: string }).reason, /ENOTDIR|EEXIST/);
  });
});
