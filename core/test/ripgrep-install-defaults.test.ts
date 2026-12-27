import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as http from 'http';
import * as os from 'os';
import * as path from 'path';
import * as zlib from 'zlib';
import {
  MANAGED_RIPGREP_VERSION,
  RIPGREP_ASSETS,
  ensureManagedRipgrep,
  resetRipgrepInstallState,
  ripgrepAssetFor,
  ripgrepInstallHooks,
} from '../src/tools/ripgrep-install';
import { managedRipgrepPath } from '../src/tools/ripgrep-config';

const real = { ...ripgrepInstallHooks };
const sha = (b: Buffer): string => crypto.createHash('sha256').update(b).digest('hex');

describe('ripgrep installer: the real defaults behind the test seams', () => {
  it('reports the host it runs on and the pinned release it downloads from', () => {
    assert.equal(real.platform(), process.platform);
    assert.equal(real.arch(), process.arch);
    assert.equal(real.homedir(), os.homedir());
    assert.ok(Math.abs(real.now() - Date.now()) < 5000);
    assert.equal(real.assets(), RIPGREP_ASSETS);
    const url = real.releaseUrl('ripgrep-x.tar.gz');
    assert.match(url, /^https:\/\/github\.com\/BurntSushi\/ripgrep\/releases\/download\//);
    assert.ok(url.includes(MANAGED_RIPGREP_VERSION) && url.endsWith('/ripgrep-x.tar.gz'));
    assert.equal(ripgrepAssetFor('linux', 'x64')?.file, RIPGREP_ASSETS['linux-x64']!.file, 'defaults to the pinned table');
  });

  it('the default fetch really downloads (against a local server)', async () => {
    const server = http.createServer((_q, s) => { s.writeHead(200); s.end('hello'); });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    try {
      const { port } = server.address() as { port: number };
      const res = await real.fetch(`http://127.0.0.1:${port}/x`, { signal: AbortSignal.timeout(5000) });
      assert.equal(res.ok, true);
      assert.equal(Buffer.from(await res.arrayBuffer()).toString(), 'hello');
    } finally { server.close(); }
  });

  it('the default extractor runs a real process', () => {
    const out = String(real.execFileSync(process.execPath, ['-e', 'process.stdout.write("ok")'], { encoding: 'utf8' }));
    assert.equal(out, 'ok');
  });
});

describe('ripgrep installer: failure paths', () => {
  let home: string;
  beforeEach(() => {
    home = fs.mkdtempSync(path.join(os.tmpdir(), 'rg-edge-'));
    resetRipgrepInstallState();
    Object.assign(ripgrepInstallHooks, {
      platform: () => 'linux' as NodeJS.Platform,
      arch: () => 'x64',
      homedir: () => home,
      releaseUrl: (f: string) => `https://example.invalid/${f}`,
    });
  });
  afterEach(() => {
    Object.assign(ripgrepInstallHooks, real);
    resetRipgrepInstallState();
    fs.rmSync(home, { recursive: true, force: true });
  });

  const withArchive = (bytes: Buffer, over: Partial<typeof ripgrepInstallHooks> = {}): void => {
    Object.assign(ripgrepInstallHooks, {
      assets: () => ({ 'linux-x64': { file: 'rg.tar.gz', sha256: sha(bytes) } }),
      fetch: async () => ({ ok: true, status: 200, arrayBuffer: async () => bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer }),
      execFileSync: (() => '') as unknown as typeof ripgrepInstallHooks.execFileSync,
      ...over,
    });
  };

  it('is a no-op when a managed ripgrep is already installed', async () => {
    const target = managedRipgrepPath(home, 'linux');
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.writeFileSync(target, '');
    let fetched = false;
    withArchive(Buffer.from('x'), { fetch: async () => { fetched = true; throw new Error('no'); } });
    assert.deepEqual(await ensureManagedRipgrep(), { ok: true, path: target, installed: false });
    assert.equal(fetched, false);
  });

  it('reports an HTTP error', async () => {
    withArchive(Buffer.from('x'), { fetch: async () => ({ ok: false, status: 503, arrayBuffer: async () => new ArrayBuffer(0) }) });
    const r = await ensureManagedRipgrep();
    assert.deepEqual(r, { ok: false, reason: 'download failed: HTTP 503' });
  });

  it('rejects an empty download before hashing it', async () => {
    withArchive(Buffer.alloc(0));
    const r = await ensureManagedRipgrep();
    assert.equal(r.ok, false);
    assert.match(r.ok ? '' : r.reason, /unexpected archive size 0/);
  });

  it('rejects an archive that has no ripgrep binary in it', async () => {
    withArchive(zlib.gzipSync(Buffer.from('x')), { execFileSync: (() => '') as unknown as typeof ripgrepInstallHooks.execFileSync });
    const r = await ensureManagedRipgrep();
    assert.equal(r.ok, false);
    assert.match(r.ok ? '' : r.reason, /did not contain the ripgrep binary/);
  });

  it('ignores an unreadable failure marker and tries again', async () => {
    const bin = path.dirname(managedRipgrepPath(home, 'linux'));
    fs.mkdirSync(bin, { recursive: true });
    fs.writeFileSync(path.join(bin, '.rg-install-failed'), 'not a number');
    withArchive(Buffer.alloc(0));
    const r = await ensureManagedRipgrep();
    assert.match(r.ok ? '' : r.reason, /unexpected archive size/, 'it attempted the download rather than waiting');
  });

  it('turns an unexpected throw into a failed result instead of rejecting', async () => {
    Object.assign(ripgrepInstallHooks, { homedir: () => { throw new Error('no home'); } });
    const r = await ensureManagedRipgrep();
    assert.deepEqual(r, { ok: false, reason: 'no home' });
    resetRipgrepInstallState();
    Object.assign(ripgrepInstallHooks, { homedir: () => { throw 'plain string'; } });
    assert.deepEqual(await ensureManagedRipgrep(), { ok: false, reason: 'plain string' });
  });
});
