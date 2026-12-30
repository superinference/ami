import { systemTar } from '../src/utils/system-tar';
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as crypto from 'node:crypto';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import {
  FFMPEG_ASSETS, FFMPEG_INSTALL_RETRY_MS, ffmpegAssetUrl, ffmpegInstallHooks, managedFfmpegPath, prepareFfmpeg,
  resetFfmpegInstallState, resolveFfmpegAutoInstall, bestEffort, setFfmpegAutoInstall, ensureManagedFfmpeg, type FfmpegAsset,
} from '../src/tools/ffmpeg-install';
import { fileReadTool } from '../src/tools/file-read';

const saved = { ...ffmpegInstallHooks };
let dir: string;
let home: string;

/** A package tarball holding `package/<name>`, a script that answers -version with `banner`. */
function tarball(name: string, banner = 'ffmpeg version 9.9-test'): Buffer {
  const src = fs.mkdtempSync(path.join(dir, 'pkg-'));
  fs.mkdirSync(path.join(src, 'package'));
  fs.writeFileSync(path.join(src, 'package', name), `#!/bin/sh\necho "${banner}"\n`, { mode: 0o755 });
  const out = path.join(dir, `${path.basename(src)}.tgz`);
  execFileSync(systemTar(), ['-czf', out, '-C', src, 'package']);
  return fs.readFileSync(out);
}
const sha = (b: Buffer) => crypto.createHash('sha256').update(b).digest('hex');
const noPath = { PATH: '' } as NodeJS.ProcessEnv;

function serve(bytes: Buffer, asset: Partial<FfmpegAsset> = {}, status = 200) {
  const urls: string[] = [];
  ffmpegInstallHooks.assets = () => ({ 'linux-x64': { pkg: 'linux-x64', version: '1.0.0', sha256: sha(bytes), ...asset } });
  ffmpegInstallHooks.fetch = async (url) => {
    urls.push(url);
    return { ok: status === 200, status, arrayBuffer: async () => bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.length) as ArrayBuffer };
  };
  return urls;
}

beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-ffmpeg-'));
  home = path.join(dir, 'home');
  fs.mkdirSync(home);
  resetFfmpegInstallState();
  setFfmpegAutoInstall(true);
  ffmpegInstallHooks.homedir = () => home;
  ffmpegInstallHooks.platform = () => 'linux';
  ffmpegInstallHooks.arch = () => 'x64';
});
afterEach(() => {
  Object.assign(ffmpegInstallHooks, saved);
  setFfmpegAutoInstall(undefined);
  resetFfmpegInstallState();
  fs.rmSync(dir, { recursive: true, force: true });
});

describe('managed ffmpeg', () => {
  it('pins a build for Linux, macOS and Windows on x64 and arm64 (Windows x64)', () => {
    for (const k of ['linux-x64', 'linux-arm64', 'darwin-x64', 'darwin-arm64', 'win32-x64']) {
      assert.match(FFMPEG_ASSETS[k]!.sha256, /^[0-9a-f]{64}$/, k);
      assert.equal(FFMPEG_ASSETS[k]!.pkg, k);
    }
    assert.equal(ffmpegAssetUrl(FFMPEG_ASSETS['win32-x64']!), 'https://registry.npmjs.org/@ffmpeg-installer/win32-x64/-/win32-x64-4.1.0.tgz');
    assert.equal(path.basename(managedFfmpegPath(home, 'win32')), 'ffmpeg.exe');
    assert.equal(path.basename(managedFfmpegPath(home, 'darwin')), 'ffmpeg');
  });

  it('installs ffmpeg when the machine has none, then tells the agent to use it', { skip: process.platform === 'win32' && 'the fake binary is a POSIX script; the real download runs in media-platform-smoke' }, async () => {
    const urls = serve(tarball('ffmpeg'));
    const r = await prepareFfmpeg(noPath);
    assert.equal(r.tool.path, managedFfmpegPath(home, 'linux'));
    assert.equal(r.tool.command, r.tool.path);
    assert.match(r.note!, /AMI installed it to/);
    assert.equal(urls.length, 1);
    assert.match(String(execFileSync(r.tool.path!, ['-version'])), /^ffmpeg version/);
    // Once installed it is reused, and nothing more is announced or downloaded.
    resetFfmpegInstallState();
    const again = await prepareFfmpeg(noPath);
    assert.equal(again.tool.path, r.tool.path);
    assert.equal(again.note, undefined);
    assert.equal(urls.length, 1);
  });

  it('extracts ffmpeg.exe on Windows', { skip: process.platform === 'win32' && 'the fake binary is a POSIX script; the real download runs in media-platform-smoke' }, async () => {
    ffmpegInstallHooks.platform = () => 'win32';
    const bytes = tarball('ffmpeg.exe');
    ffmpegInstallHooks.assets = () => ({ 'win32-x64': { pkg: 'win32-x64', version: '1', sha256: sha(bytes) } });
    ffmpegInstallHooks.fetch = async () => ({ ok: true, status: 200, arrayBuffer: async () => new Uint8Array(bytes).buffer });
    const r = await ensureManagedFfmpeg();
    assert.deepEqual(r, { ok: true, path: managedFfmpegPath(home, 'win32'), installed: true });
  });

  it('uses the ffmpeg on PATH without downloading', async () => {
    const bin = path.join(dir, 'bin');
    fs.mkdirSync(bin);
    fs.writeFileSync(path.join(bin, 'ffmpeg'), '#!/bin/sh\n', { mode: 0o755 });
    const urls = serve(tarball('ffmpeg'));
    const r = await prepareFfmpeg({ PATH: bin });
    assert.equal(r.tool.path, path.join(bin, 'ffmpeg'));
    assert.equal(urls.length, 0);
  });

  it('refuses a download whose checksum does not match, and waits before retrying', async () => {
    const urls = serve(tarball('ffmpeg'), { sha256: '0'.repeat(64) });
    const r = await prepareFfmpeg(noPath);
    assert.equal(r.tool.path, null);
    assert.match(r.note!, /could not install ffmpeg \(checksum mismatch/);
    assert.ok(!fs.existsSync(managedFfmpegPath(home, 'linux')));
    resetFfmpegInstallState();
    assert.deepEqual(await ensureManagedFfmpeg(), { ok: false, reason: 'an earlier install attempt failed; retrying later' });
    assert.equal(urls.length, 1);
    // After the wait it tries again.
    resetFfmpegInstallState();
    const t0 = Date.now();
    ffmpegInstallHooks.now = () => t0 + FFMPEG_INSTALL_RETRY_MS + 1;
    await ensureManagedFfmpeg();
    assert.equal(urls.length, 2);
  });

  it('reports an HTTP failure, an empty download, a missing binary and a binary that is not ffmpeg', { skip: process.platform === 'win32' && 'the fake binary is a POSIX script; the real download runs in media-platform-smoke' }, async () => {
    const cases: Array<[() => void, RegExp]> = [
      [() => serve(tarball('ffmpeg'), {}, 503), /HTTP 503/],
      [() => serve(Buffer.alloc(0)), /unexpected archive size 0/],
      [() => serve(tarball('other')), /tar/],
      [() => serve(tarball('ffmpeg', 'something else')), /not ffmpeg/],
    ];
    for (const [setup, re] of cases) {
      resetFfmpegInstallState();
      fs.rmSync(path.join(home, '.ami'), { recursive: true, force: true });
      setup();
      const r = await ensureManagedFfmpeg();
      assert.equal(r.ok, false);
      assert.match((r as { reason: string }).reason, re);
    }
  });

  it('has nothing to install on a platform with no pinned build', async () => {
    ffmpegInstallHooks.arch = () => 'riscv64';
    const r = await prepareFfmpeg(noPath);
    assert.match(r.note!, /no ffmpeg build pinned for linux-riscv64/);
  });

  it('shares one attempt between concurrent callers and turns a thrown fetch into a result', async () => {
    let calls = 0;
    ffmpegInstallHooks.fetch = async () => { calls++; throw new Error('offline'); };
    const [a, b] = await Promise.all([ensureManagedFfmpeg(), ensureManagedFfmpeg()]);
    assert.deepEqual(a, { ok: false, reason: 'offline' });
    assert.equal(a, b);
    assert.equal(calls, 1);
  });

  it('installs nothing when the policy is off, and says how to install it by hand', async () => {
    const urls = serve(tarball('ffmpeg'));
    for (const env of [{ PATH: '', AMI_FFMPEG_AUTO_INSTALL: '0' }, { PATH: '' }]) {
      if (!('AMI_FFMPEG_AUTO_INSTALL' in env)) setFfmpegAutoInstall(undefined);
      const r = await prepareFfmpeg(env);
      assert.equal(r.tool.path, null);
      assert.equal(r.note, undefined);
    }
    assert.equal(urls.length, 0);
  });

  it('reads the policy from the env first, then the host', () => {
    assert.equal(resolveFfmpegAutoInstall({ AMI_FFMPEG_AUTO_INSTALL: 'off' }, true), false);
    assert.equal(resolveFfmpegAutoInstall({ AMI_FFMPEG_AUTO_INSTALL: 'yes' }, false), true);
    assert.equal(resolveFfmpegAutoInstall({}, true), true);
    setFfmpegAutoInstall(undefined);
    assert.equal(resolveFfmpegAutoInstall({}), false);
    setFfmpegAutoInstall('yes');
    assert.equal(resolveFfmpegAutoInstall({}), false, 'only a boolean is a decision');
  });
});

describe('file_read on a video installs ffmpeg first', () => {
  it('points the agent at the ffmpeg AMI installed', { skip: process.platform === 'win32' && 'the fake binary is a POSIX script; the real download runs in media-platform-smoke' }, async () => {
    serve(tarball('ffmpeg'));
    const clip = path.join(dir, 'clip.mp4');
    fs.writeFileSync(clip, Buffer.from([0, 0, 0, 0x18, 0x66, 0x74, 0x79, 0x70]));
    // A PATH with tar (the installer needs it) but no ffmpeg.
    const tarOnly = path.join(dir, 'taronly');
    fs.mkdirSync(tarOnly);
    fs.symlinkSync(String(execFileSync('sh', ['-c', 'command -v tar'])).trim(), path.join(tarOnly, 'tar'));
    const prev = process.env.PATH;
    process.env.PATH = tarOnly;
    try {
      const res = await fileReadTool.execute({ file_path: clip }, { cwd: dir, filesRead: new Set<string>() } as never);
      const ff = managedFfmpegPath(home, 'linux');
      assert.ok(res.output.includes(`\`${ff} -i '${clip}' -vf fps=1`), res.output);
      assert.match(res.output, /AMI installed it to/);
      assert.doesNotMatch(res.output, /not installed/);
    } finally {
      process.env.PATH = prev;
    }
  });
});

describe('managed ffmpeg: the host seams and odd states', () => {
  it('the default seams talk to the real host', async () => {
    assert.equal(saved.platform(), process.platform);
    assert.equal(saved.arch(), process.arch);
    assert.equal(typeof saved.homedir(), 'string');
    assert.ok(Math.abs(saved.now() - Date.now()) < 5000);
    assert.equal(saved.assets(), FFMPEG_ASSETS);
    const res = await saved.fetch('data:application/octet-stream;base64,AQID');
    assert.deepEqual([...new Uint8Array(await res.arrayBuffer())], [1, 2, 3]);
  });

  it('a failure marker that is not a time does not block the install', { skip: process.platform === 'win32' && 'the fake binary is a POSIX script; the real download runs in media-platform-smoke' }, async () => {
    const urls = serve(tarball('ffmpeg'));
    fs.mkdirSync(path.join(home, '.ami', 'bin'), { recursive: true });
    fs.writeFileSync(path.join(home, '.ami', 'bin', '.ffmpeg-install-failed'), 'garbage');
    assert.equal((await ensureManagedFfmpeg()).ok, true);
    assert.equal(urls.length, 1);
    assert.ok(!fs.existsSync(path.join(home, '.ami', 'bin', '.ffmpeg-install-failed')), 'a success clears the marker');
  });

  it('a host that throws is a failed result, never an exception', async () => {
    ffmpegInstallHooks.homedir = () => { throw new Error('no home'); };
    assert.deepEqual(await ensureManagedFfmpeg(), { ok: false, reason: 'no home' });
    resetFfmpegInstallState();
    ffmpegInstallHooks.homedir = () => { throw 'plain'; };
    assert.deepEqual(await ensureManagedFfmpeg(), { ok: false, reason: 'plain' });
  });

  it('a thrown non-Error during the download is kept as its text', async () => {
    ffmpegInstallHooks.assets = () => ({ 'linux-x64': { pkg: 'linux-x64', version: '1', sha256: '0'.repeat(64) } });
    ffmpegInstallHooks.fetch = async () => { throw 'reset'; };
    assert.deepEqual(await ensureManagedFfmpeg(), { ok: false, reason: 'reset' });
  });

  it('a cleanup step that fails does not change the outcome', () => {
    assert.equal(bestEffort(() => {}), true);
    assert.equal(bestEffort(() => { throw new Error('EBUSY'); }), false);
  });

  it('a home that cannot hold ~/.ami/bin fails cleanly, without leaving a marker', async () => {
    const fileHome = path.join(dir, 'not-a-dir');
    fs.writeFileSync(fileHome, '');
    ffmpegInstallHooks.homedir = () => fileHome;
    serve(tarball('ffmpeg'));
    const r = await ensureManagedFfmpeg();
    assert.equal(r.ok, false);
    assert.match((r as { reason: string }).reason, /ENOTDIR|EEXIST/);
  });
});
