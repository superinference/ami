// Managed ripgrep install when its best-effort cleanup fails: a stale failure
// marker that cannot be removed, a work dir that cannot be deleted, and a bin
// dir where no work dir can be created.
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import * as zlib from 'zlib';
import { ensureManagedRipgrep, resetRipgrepInstallState, ripgrepInstallHooks } from '../src/tools/ripgrep-install';
import { managedBinDir } from '../src/tools/ripgrep-config';

const realHooks = { ...ripgrepInstallHooks };
const archive = zlib.gzipSync(Buffer.from('fake-archive-bytes'));
const locked: string[] = [];

describe('ripgrep install cleanup failures', () => {
  let home: string;
  beforeEach(() => {
    home = fs.mkdtempSync(path.join(os.tmpdir(), 'mz3-rg-'));
    resetRipgrepInstallState();
    Object.assign(ripgrepInstallHooks, {
      platform: () => 'linux' as NodeJS.Platform,
      arch: () => 'x64',
      homedir: () => home,
      assets: () => ({ 'linux-x64': { file: 'rg-fake.tar.gz', sha256: crypto.createHash('sha256').update(archive).digest('hex') } }),
      releaseUrl: (f: string) => `https://example.invalid/${f}`,
      fetch: async () => ({ ok: true, status: 200, arrayBuffer: async () => archive.buffer.slice(archive.byteOffset, archive.byteOffset + archive.byteLength) as ArrayBuffer }),
      execFileSync: ((cmd: string, args: string[]) => {
        if (cmd === 'tar') {
          const out = args[args.indexOf('-C') + 1]!;
          fs.writeFileSync(path.join(out, 'rg'), '#!/bin/sh\n');
          // A read-only subdir with a file in it: the recursive cleanup cannot delete it.
          const ro = path.join(out, 'ro');
          fs.mkdirSync(ro);
          fs.writeFileSync(path.join(ro, 'f'), 'x');
          fs.chmodSync(ro, 0o500);
          locked.push(ro);
          return '';
        }
        return 'ripgrep 14.1.1 (rev test)\n';
      }) as typeof ripgrepInstallHooks.execFileSync,
    });
  });
  afterEach(() => {
    Object.assign(ripgrepInstallHooks, realHooks);
    resetRipgrepInstallState();
    for (const d of locked.splice(0)) { try { fs.chmodSync(d, 0o700); } catch { /* gone */ } }
    try { fs.chmodSync(managedBinDir(home), 0o700); } catch { /* absent */ }
    fs.rmSync(home, { recursive: true, force: true });
  });

  it('still installs when the marker and the work dir cannot be removed', { skip: (process.platform === 'win32' && 'the fake rg is a POSIX script') || (process.getuid?.() === 0) }, async () => {
    const marker = path.join(managedBinDir(home), '.rg-install-failed');
    fs.mkdirSync(marker, { recursive: true });
    fs.writeFileSync(path.join(marker, 'keep'), 'x');
    const r = await ensureManagedRipgrep();
    assert.equal(r.ok, true);
    assert.equal((r as { installed: boolean }).installed, true);
    assert.ok(fs.existsSync((r as { path: string }).path));
    assert.ok(fs.existsSync(marker));
  });

  it('fails cleanly when no work dir can be created in the bin dir', { skip: (process.platform === 'win32' && 'Windows ignores folder permissions') || (process.getuid?.() === 0) }, async () => {
    fs.mkdirSync(managedBinDir(home), { recursive: true });
    fs.chmodSync(managedBinDir(home), 0o500);
    const r = await ensureManagedRipgrep();
    assert.equal(r.ok, false);
    assert.match((r as { reason: string }).reason, /EACCES/);
  });
});
