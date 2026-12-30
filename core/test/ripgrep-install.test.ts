import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import * as zlib from 'zlib';
import {
  DEFAULT_RIPGREP_AUTO_INSTALL,
  RIPGREP_ASSETS,
  RIPGREP_INSTALL_RETRY_MS,
  ensureManagedRipgrep,
  prepareRipgrep,
  resetRipgrepInstallState,
  resolveRipgrepAutoInstall,
  ripgrepAssetFor,
  ripgrepInstallHooks,
  setRipgrepAutoInstall,
} from '../src/tools/ripgrep-install';
import {
  isOnPath,
  managedRipgrepPath,
  resetRipgrepStatus,
  resolveRipgrepConfig,
} from '../src/tools/ripgrep-config';

const realHooks = { ...ripgrepInstallHooks };

function sha(bytes: Buffer): string {
  return crypto.createHash('sha256').update(bytes).digest('hex');
}

// Named in full on Windows (the system's tar.exe).
const isTar = (cmd: string): boolean => /(^|[\\/])tar(\.exe)?$/i.test(cmd);

describe('ripgrep auto-install', () => {
  let home: string;
  let emptyPathDir: string;
  let env: NodeJS.ProcessEnv;
  let fetched: string[];
  const archive = zlib.gzipSync(Buffer.from('fake-archive-bytes'));

  beforeEach(() => {
    home = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-home-'));
    emptyPathDir = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-path-'));
    env = { HOME: home, PATH: emptyPathDir };
    fetched = [];
    resetRipgrepInstallState();
    resetRipgrepStatus();
    setRipgrepAutoInstall(DEFAULT_RIPGREP_AUTO_INSTALL); // what the engine factory does
    Object.assign(ripgrepInstallHooks, {
      platform: () => 'linux' as NodeJS.Platform,
      arch: () => 'x64',
      homedir: () => home,
      assets: () => ({ 'linux-x64': { file: 'rg-fake.tar.gz', sha256: sha(archive) } }),
      releaseUrl: (file: string) => `https://example.invalid/${file}`,
      fetch: async (url: string) => {
        fetched.push(url);
        return { ok: true, status: 200, arrayBuffer: async () => archive.buffer.slice(archive.byteOffset, archive.byteOffset + archive.byteLength) as ArrayBuffer };
      },
      // The fake "tar" drops an `rg` into the extraction directory; `--version` answers as ripgrep.
      execFileSync: ((cmd: string, args: string[]) => {
        if (isTar(cmd)) {
          const out = args[args.indexOf('-C') + 1];
          fs.mkdirSync(path.join(out, 'pkg'), { recursive: true });
          fs.writeFileSync(path.join(out, 'pkg', 'rg'), '#!/bin/sh\necho ripgrep 14.1.1\n');
          return '';
        }
        return 'ripgrep 14.1.1 (rev test)\n';
      }) as typeof ripgrepInstallHooks.execFileSync,
    });
  });

  afterEach(() => {
    Object.assign(ripgrepInstallHooks, realHooks);
    setRipgrepAutoInstall(undefined);
    resetRipgrepInstallState();
    resetRipgrepStatus();
    fs.rmSync(home, { recursive: true, force: true });
    fs.rmSync(emptyPathDir, { recursive: true, force: true });
  });

  it('installs nothing until a host decides; the product default is on; config and env override', () => {
    setRipgrepAutoInstall(undefined);
    assert.equal(resolveRipgrepAutoInstall({}), false, 'no host decision → offline');
    assert.equal(DEFAULT_RIPGREP_AUTO_INSTALL, true);
    assert.equal(resolveRipgrepAutoInstall({}, DEFAULT_RIPGREP_AUTO_INSTALL), true);
    assert.equal(resolveRipgrepAutoInstall({}, false), false);
    assert.equal(resolveRipgrepAutoInstall({ AMI_RIPGREP_AUTO_INSTALL: '0' }, true), false);
    assert.equal(resolveRipgrepAutoInstall({ AMI_RIPGREP_AUTO_INSTALL: 'off' }), false);
    assert.equal(resolveRipgrepAutoInstall({ AMI_RIPGREP_AUTO_INSTALL: '1' }, false), true);
    setRipgrepAutoInstall(false);
    assert.equal(resolveRipgrepAutoInstall({}), false);
    setRipgrepAutoInstall('nonsense');
    assert.equal(resolveRipgrepAutoInstall({}), false, 'a non-boolean is no decision');
  });

  it('pins an asset with a 64-hex checksum for every supported platform', () => {
    for (const key of ['linux-x64', 'linux-arm64', 'darwin-x64', 'darwin-arm64', 'win32-x64']) {
      assert.match(RIPGREP_ASSETS[key]!.sha256, /^[0-9a-f]{64}$/, key);
    }
    assert.equal(ripgrepAssetFor('freebsd', 'x64', RIPGREP_ASSETS), undefined);
    assert.ok(ripgrepAssetFor('win32', 'x64', RIPGREP_ASSETS)!.file.endsWith('.zip'));
    assert.equal(ripgrepAssetFor('linux', 'x64')?.file, 'rg-fake.tar.gz', 'defaults to the installer\'s own asset table (the hook)');
  });

  it('does not treat a shell function named rg as an installed ripgrep', { skip: process.platform === 'win32' && 'needs a POSIX shell and mode bits' }, () => {
    // `type rg` shows a function on the developer machine; no executable exists on PATH.
    assert.equal(isOnPath('rg', env), false);
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-bin-'));
    try {
      const exe = path.join(dir, 'rg');
      fs.writeFileSync(exe, '#!/bin/sh\n', { mode: 0o755 });
      assert.equal(isOnPath('rg', { PATH: dir }), true);
      fs.chmodSync(exe, 0o644);
      resetRipgrepStatus();
      assert.equal(isOnPath('rg', { PATH: dir }), false, 'a non-executable file is not ripgrep');
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('installs into ~/.ami/bin when there is no rg, then search resolves it', { skip: process.platform === 'win32' && 'needs a POSIX shell and mode bits' }, async () => {
    assert.deepEqual(resolveRipgrepConfig(env), { mode: 'system', command: 'rg' });
    const prepared = await prepareRipgrep(env);
    const target = managedRipgrepPath(home, 'linux');
    assert.equal(prepared.config.command, target);
    assert.equal(prepared.config.mode, 'builtin');
    assert.ok(fs.existsSync(target));
    assert.ok((fs.statSync(target).mode & 0o111) !== 0, 'the binary is executable');
    assert.match(prepared.note ?? '', /installed ripgrep/);
    assert.equal(fetched.length, 1);
    // Nothing is left behind next to it, and PATH is untouched.
    assert.deepEqual(fs.readdirSync(path.dirname(target)).sort(), ['rg']);
    assert.equal(env.PATH, emptyPathDir);
    // The note is announced once; a later search resolves the same binary silently.
    const again = await prepareRipgrep(env);
    assert.equal(again.config.command, target);
    assert.equal(again.note, undefined);
    assert.equal(fetched.length, 1, 'installed once per process');
  });

  it('never downloads when the policy is off, or when rg is already on PATH', async () => {
    setRipgrepAutoInstall(false);
    const off = await prepareRipgrep(env);
    assert.equal(off.config.command, 'rg');
    assert.equal(fetched.length, 0);

    setRipgrepAutoInstall(true);
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-bin-'));
    try {
      fs.writeFileSync(path.join(dir, 'rg'), '#!/bin/sh\n', { mode: 0o755 });
      const on = await prepareRipgrep({ HOME: home, PATH: dir });
      assert.equal(on.config.command, 'rg');
      assert.equal(fetched.length, 0);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('a configured override or AMI_RIPGREP_PATH wins and nothing is downloaded', async () => {
    const viaOverride = await prepareRipgrep(env, { command: '/opt/rg' });
    assert.equal(viaOverride.config.command, '/opt/rg');
    const viaEnv = await prepareRipgrep({ ...env, AMI_RIPGREP_PATH: '/usr/local/bin/rg' });
    assert.equal(viaEnv.config.command, '/usr/local/bin/rg');
    assert.equal(fetched.length, 0);
  });

  it('rejects an archive whose checksum differs and installs nothing', async () => {
    ripgrepInstallHooks.fetch = async () => ({ ok: true, status: 200, arrayBuffer: async () => Buffer.from('tampered').buffer as ArrayBuffer });
    const result = await ensureManagedRipgrep();
    assert.equal(result.ok, false);
    assert.match(result.ok ? '' : result.reason, /checksum mismatch/);
    assert.equal(fs.existsSync(managedRipgrepPath(home, 'linux')), false);
    const prepared = await prepareRipgrep(env);
    assert.equal(prepared.config.command, 'rg', 'falls back to the system name; search keeps working');
  });

  it('rejects a binary that does not identify as ripgrep', { skip: process.platform === 'win32' && 'the fake rg is a POSIX script' }, async () => {
    ripgrepInstallHooks.execFileSync = ((cmd: string, args: string[]) => {
      if (isTar(cmd)) {
        const out = args[args.indexOf('-C') + 1];
        fs.writeFileSync(path.join(out, 'rg'), 'x');
        return '';
      }
      return 'something else 1.0\n';
    }) as typeof ripgrepInstallHooks.execFileSync;
    const result = await ensureManagedRipgrep();
    assert.equal(result.ok, false);
    assert.match(result.ok ? '' : result.reason, /not ripgrep/);
    assert.equal(fs.existsSync(managedRipgrepPath(home, 'linux')), false);
  });

  it('survives being offline: fails soft, then does not retry until the window passes', async () => {
    let calls = 0;
    ripgrepInstallHooks.fetch = async () => { calls++; throw new Error('getaddrinfo ENOTFOUND'); };
    let now = 1_000_000;
    ripgrepInstallHooks.now = () => now;
    const first = await ensureManagedRipgrep();
    assert.equal(first.ok, false);
    assert.equal(calls, 1);

    resetRipgrepInstallState(); // a fresh process, same machine
    const second = await ensureManagedRipgrep();
    assert.equal(second.ok, false);
    assert.match(second.ok ? '' : second.reason, /earlier install attempt failed/);
    assert.equal(calls, 1, 'no new download inside the retry window');

    resetRipgrepInstallState();
    now += RIPGREP_INSTALL_RETRY_MS + 1;
    await ensureManagedRipgrep();
    assert.equal(calls, 2, 'tries again once the window has passed');
  });

  it('shares one download between concurrent searches', async () => {
    const [a, b, c] = await Promise.all([ensureManagedRipgrep(), ensureManagedRipgrep(), ensureManagedRipgrep()]);
    assert.ok(a.ok && b.ok && c.ok);
    assert.equal(fetched.length, 1);
  });

  it('installs rg.exe from a .zip on Windows without gunzipping it', async () => {
    const zip = Buffer.from('PK-not-gzip');
    ripgrepInstallHooks.platform = () => 'win32' as NodeJS.Platform;
    ripgrepInstallHooks.assets = () => ({ 'win32-x64': { file: 'rg.zip', sha256: sha(zip) } });
    ripgrepInstallHooks.fetch = async () => ({ ok: true, status: 200, arrayBuffer: async () => zip.buffer.slice(zip.byteOffset, zip.byteOffset + zip.byteLength) as ArrayBuffer });
    let extracted = '';
    ripgrepInstallHooks.execFileSync = ((cmd: string, args: string[]) => {
      if (isTar(cmd)) {
        extracted = fs.readFileSync(args[args.indexOf('-xf') + 1]!, 'utf-8');
        const out = args[args.indexOf('-C') + 1]!;
        fs.mkdirSync(path.join(out, 'ripgrep'), { recursive: true });
        fs.writeFileSync(path.join(out, 'ripgrep', 'rg.exe'), 'x');
        return '';
      }
      return 'ripgrep 14.1.1\n';
    }) as typeof ripgrepInstallHooks.execFileSync;
    const result = await ensureManagedRipgrep();
    assert.ok(result.ok, result.ok ? '' : result.reason);
    assert.equal(extracted, 'PK-not-gzip', 'the zip was handed to tar untouched');
    assert.equal(result.ok && result.path, managedRipgrepPath(home, 'win32'));
    assert.ok(fs.existsSync(path.join(home, '.ami', 'bin', 'rg.exe')));
  });

  it('has no pinned build for an unknown platform and reports it without throwing', async () => {
    ripgrepInstallHooks.platform = () => 'freebsd' as NodeJS.Platform;
    ripgrepInstallHooks.assets = () => RIPGREP_ASSETS;
    const result = await ensureManagedRipgrep();
    assert.equal(result.ok, false);
    assert.match(result.ok ? '' : result.reason, /no ripgrep build pinned for freebsd-x64/);
    assert.equal(fetched.length, 0);
  });
});
