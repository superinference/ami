import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as crypto from 'node:crypto';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as zlib from 'node:zlib';
import { spawnSync } from 'node:child_process';
import { DEFAULT_LSP_SERVERS } from '../src/lsp/config';
import { LSP_INSTALL_HINTS } from '../src/lsp/install-hints';

import {
  MANAGED_LSP_CATALOG,
  findManagedSpec,
  installManagedLsp,
  managedInstallDir,
  managedLaunch,
  managedPlatformKey,
  detectMusl,
  fetchPinned,
  isSafeDepPath,
  type ManagedLspSpec,
  type ManagedNpmSpec,
  type ManagedBinarySpec,
  type ManagedPlatformKey,
} from '../src/lsp/managed-install';

/** Build one ustar entry (header + padded data). */
function tarEntry(name: string, data: Buffer | string, type = '0', linkname = ''): Buffer {
  const body = Buffer.isBuffer(data) ? data : Buffer.from(data);
  const h = Buffer.alloc(512);
  h.write(name, 0, 'utf8');
  h.write('0000644\0', 100);
  h.write('0000000\0', 108);
  h.write('0000000\0', 116);
  h.write(body.length.toString(8).padStart(11, '0') + '\0', 124);
  h.write('00000000000\0', 136);
  h.write('        ', 148); // checksum placeholder (8 spaces)
  h.write(type, 156);
  h.write(linkname, 157, 'utf8');
  h.write('ustar\0', 257);
  h.write('00', 263);
  let sum = 0;
  for (const b of h) sum += b;
  h.write(sum.toString(8).padStart(6, '0') + '\0 ', 148);
  const pad = (512 - (body.length % 512)) % 512;
  return Buffer.concat([h, body, Buffer.alloc(pad)]);
}
function tgz(entries: Buffer[]): Buffer {
  return zlib.gzipSync(Buffer.concat([...entries, Buffer.alloc(1024)]));
}
function sri(buf: Buffer): string {
  return 'sha512-' + crypto.createHash('sha512').update(buf).digest('base64');
}
function specFor(buf: Buffer, over: Partial<ManagedNpmSpec> = {}): ManagedNpmSpec {
  return {
    id: 'fakels', language: 'fake', displayName: 'FakeLS', version: '1.0.0',
    url: 'https://registry.npmjs.org/fakels/-/fakels-1.0.0.tgz',
    integrity: sri(buf), entry: 'server.js', args: ['--stdio'], ...over,
  };
}

let root: string;
beforeEach(() => { root = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-managed-')); });
afterEach(() => { fs.rmSync(root, { recursive: true, force: true }); });

describe('managed LSP catalog', () => {
  it('pins Pyright for python with an https registry URL and an sha512 integrity', () => {
    const py = findManagedSpec('python');
    assert.ok(py, 'python has a managed server');
    assert.equal(py!.id, 'pyright');
    assert.ok(py!.kind !== 'binary', 'pyright installs from npm');
    assert.match(py!.url, /^https:\/\/registry\.npmjs\.org\//);
    assert.match(py!.integrity, /^sha512-[A-Za-z0-9+/]+=*$/);
    assert.match(py!.version, /^\d+\.\d+\.\d+$/);
    assert.equal(findManagedSpec('cobol'), undefined);
    assert.ok(MANAGED_LSP_CATALOG.length >= 1);
  });
});

describe('installManagedLsp', () => {
  const good = tgz([tarEntry('package/server.js', 'console.log(1)'), tarEntry('package/lib/x.js', 'x')]);

  it('verifies integrity, extracts under the managed dir, and makes it launchable', async () => {
    const spec = specFor(good);
    assert.equal(managedLaunch(spec, root), undefined, 'not launchable before install');
    const r = await installManagedLsp(spec, { root, fetchBytes: async () => good });
    assert.equal(r.ok, true);
    const dir = managedInstallDir(spec, root);
    assert.equal(fs.readFileSync(path.join(dir, 'server.js'), 'utf8'), 'console.log(1)');
    assert.equal(fs.readFileSync(path.join(dir, 'lib', 'x.js'), 'utf8'), 'x');
    const launch = managedLaunch(spec, root, '/usr/bin/node');
    assert.deepEqual(launch, { command: '/usr/bin/node', args: [path.join(dir, 'server.js'), '--stdio'] });
  });

  it('refuses a tarball whose hash does not match and leaves nothing on disk', async () => {
    const spec = specFor(good, { integrity: sri(Buffer.from('something else')) });
    const r = await installManagedLsp(spec, { root, fetchBytes: async () => good });
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /integrity/i);
    assert.equal(fs.existsSync(managedInstallDir(spec, root)), false);
    assert.deepEqual(fs.readdirSync(root).filter((n) => n.startsWith('.staging')), [], 'no staging leftovers');
  });

  it('rejects path traversal entries', async () => {
    const evil = tgz([tarEntry('package/../../evil.js', 'pwn')]);
    const r = await installManagedLsp(specFor(evil), { root, fetchBytes: async () => evil });
    assert.equal(r.ok, false);
    assert.equal(fs.existsSync(path.join(root, '..', 'evil.js')), false);
    assert.equal(fs.existsSync(path.join(root, 'evil.js')), false);
  });

  it('rejects symlink and hardlink entries', async () => {
    const link = tgz([tarEntry('package/server.js', 'x'), tarEntry('package/ln', '', '2', '/etc/passwd')]);
    const r = await installManagedLsp(specFor(link), { root, fetchBytes: async () => link });
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /link/i);
  });

  it('refuses a non-https or non-allowlisted download URL before fetching', async () => {
    let fetched = 0;
    const fetchBytes = async () => { fetched++; return good; };
    for (const url of ['http://registry.npmjs.org/a.tgz', 'https://evil.example.com/a.tgz', 'file:///etc/passwd']) {
      const r = await installManagedLsp(specFor(good, { url }), { root, fetchBytes });
      assert.equal(r.ok, false, url);
    }
    assert.equal(fetched, 0, 'nothing is downloaded from a disallowed URL');
  });

  it('fails when the declared entry file is missing from the tarball', async () => {
    const noEntry = tgz([tarEntry('package/other.js', 'x')]);
    const r = await installManagedLsp(specFor(noEntry), { root, fetchBytes: async () => noEntry });
    assert.equal(r.ok, false);
    assert.equal(fs.existsSync(managedInstallDir(specFor(noEntry), root)), false);
  });

  it('is idempotent: an installed version is not downloaded again', async () => {
    const spec = specFor(good);
    let fetched = 0;
    const fetchBytes = async () => { fetched++; return good; };
    await installManagedLsp(spec, { root, fetchBytes });
    const r = await installManagedLsp(spec, { root, fetchBytes });
    assert.equal(r.ok, true);
    assert.equal((r as { alreadyInstalled?: boolean }).alreadyInstalled, true);
    assert.equal(fetched, 1);
  });

  it('reports a download failure without leaving a partial install', async () => {
    const spec = specFor(good);
    const r = await installManagedLsp(spec, { root, fetchBytes: async () => { throw new Error('network down'); } });
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /network down/);
    assert.equal(fs.existsSync(managedInstallDir(spec, root)), false);
  });
});


const sha256 = (buf: Buffer): string => 'sha256-' + crypto.createHash('sha256').update(buf).digest('base64');
const linuxX64 = { platform: 'linux' as NodeJS.Platform, key: 'linux-x64' as ManagedPlatformKey };

function binarySpec(exe: Buffer, over: Partial<ManagedBinarySpec> = {}, wire: Buffer = exe): ManagedBinarySpec {
  return {
    kind: 'binary', id: 'fakebin', language: 'fakebin', displayName: 'FakeBin', version: '2026-01-01',
    format: 'raw', args: ['server'],
    assets: {
      'linux-x64': { url: 'https://github.com/o/fakebin/releases/download/2026-01-01/fakebin-linux', integrity: sha256(wire) },
      'win32-x64': { url: 'https://github.com/o/fakebin/releases/download/2026-01-01/fakebin.exe', integrity: sha256(wire) },
    },
    ...over,
  };
}

describe('managed binary servers: catalog', () => {
  const binaries = MANAGED_LSP_CATALOG.filter((s): s is ManagedBinarySpec => s.kind === 'binary');

  it('offers Markdown and TOML without a package manager, where they had no unattended install', () => {
    assert.deepEqual(binaries.map((s) => s.language).sort(), ['markdown', 'toml']);
    assert.equal(findManagedSpec('markdown', MANAGED_LSP_CATALOG, 'linux-x64')?.id, 'marksman');
    assert.equal(findManagedSpec('toml', MANAGED_LSP_CATALOG, 'darwin-arm64')?.id, 'taplo');
  });

  it('pins every build to its release tag on github.com with a sha256 of the right length', () => {
    for (const spec of binaries) {
      assert.ok(Object.keys(spec.assets).length >= 4, `${spec.id} covers the main platforms`);
      for (const [key, asset] of Object.entries(spec.assets)) {
        const u = new URL(asset!.url);
        assert.equal(u.protocol, 'https:', `${spec.id} ${key}`);
        assert.equal(u.hostname, 'github.com', `${spec.id} ${key}`);
        assert.ok(u.pathname.includes(`/download/${spec.version}/`), `${spec.id} ${key} is pinned to ${spec.version}`);
        const m = /^sha256-([A-Za-z0-9+/]+={0,2})$/.exec(asset!.integrity);
        assert.ok(m, `${spec.id} ${key} has a sha256 integrity`);
        assert.equal(Buffer.from(m![1]!, 'base64').length, 32, `${spec.id} ${key} digest is 32 bytes`);
      }
    }
  });

  it('is not offered on a machine it has no build for, so the per-OS install hint is used instead', () => {
    assert.equal(findManagedSpec('markdown', MANAGED_LSP_CATALOG, 'win32-arm64'), undefined);
    assert.equal(findManagedSpec('toml', MANAGED_LSP_CATALOG, 'linux-musl-x64'), undefined);
    const unpublished = 'freebsd-x64' as ManagedPlatformKey;
    assert.equal(findManagedSpec('markdown', MANAGED_LSP_CATALOG, unpublished), undefined);
    assert.ok(findManagedSpec('python', MANAGED_LSP_CATALOG, unpublished), 'an npm server does not depend on the machine');
  });
});

describe('managedPlatformKey', () => {
  it('names the build for each supported machine', () => {
    assert.equal(managedPlatformKey('linux', 'x64', () => false), 'linux-x64');
    assert.equal(managedPlatformKey('linux', 'arm64', () => false), 'linux-arm64');
    assert.equal(managedPlatformKey('linux', 'x64', () => true), 'linux-musl-x64');
    assert.equal(managedPlatformKey('linux', 'arm64', () => true), 'linux-musl-arm64');
    assert.equal(managedPlatformKey('darwin', 'arm64'), 'darwin-arm64');
    assert.equal(managedPlatformKey('darwin', 'x64'), 'darwin-x64');
    assert.equal(managedPlatformKey('win32', 'x64'), 'win32-x64');
  });
  it('has none for a machine nothing is published for', () => {
    assert.equal(managedPlatformKey('freebsd', 'x64'), undefined);
    assert.equal(managedPlatformKey('linux', 'ia32'), undefined);
    assert.equal(managedPlatformKey('linux', 'riscv64'), undefined);
  });
  it('detects this machine without throwing', () => {
    const key = managedPlatformKey();
    assert.ok(key === undefined || /^(linux|linux-musl|darwin|win32)-(x64|arm64)$/.test(key), String(key));
  });
});

describe('detectMusl', () => {
  const dirs = (map: Record<string, string[]>) => (d: string): string[] => {
    if (!(d in map)) throw new Error('ENOENT');
    return map[d]!;
  };
  it('is musl on a system with only the musl loader (Alpine)', () => {
    assert.equal(detectMusl(dirs({ '/lib': ['ld-musl-x86_64.so.1', 'libc.musl-x86_64.so.1'] })), true);
  });
  it('is glibc when the glibc loader is there, in lib or lib64', () => {
    assert.equal(detectMusl(dirs({ '/lib64': ['ld-linux-x86-64.so.2'] })), false);
    assert.equal(detectMusl(dirs({ '/lib': ['ld-linux-aarch64.so.1'] })), false);
  });
  it('stays glibc when musl is installed next to glibc (a toolchain), and when nothing can be read', () => {
    assert.equal(detectMusl(dirs({ '/lib': ['ld-musl-x86_64.so.1'], '/lib64': ['ld-linux-x86-64.so.2'] })), false);
    assert.equal(detectMusl(dirs({})), false);
  });
  it('reads this machine without throwing', () => {
    assert.equal(typeof detectMusl(), 'boolean');
  });
  it('never builds the process report, which freezes a busy terminal for seconds', () => {
    const report = process.report;
    const original = report.getReport;
    let called = false;
    report.getReport = (() => { called = true; return original.call(report); }) as typeof original;
    try {
      detectMusl();
      managedPlatformKey('linux', 'x64');
      assert.equal(called, false);
    } finally { report.getReport = original; }
  });
});

describe('installManagedLsp: binary servers', () => {
  const exe = Buffer.from('\x7fELF fake executable bytes');

  it('installs the verified download as an executable the client can launch', async () => {
    const spec = binarySpec(exe);
    assert.equal(managedLaunch(spec, root, undefined, 'linux'), undefined, 'not launchable before install');
    const r = await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => exe });
    assert.equal(r.ok, true);
    const file = path.join(managedInstallDir(spec, root), 'fakebin');
    assert.deepEqual(fs.readFileSync(file), exe);
    if (process.platform !== 'win32') assert.ok(fs.statSync(file).mode & 0o100, 'owner can execute it');
    assert.deepEqual(managedLaunch(spec, root, undefined, 'linux'), { command: file, args: ['server'] });
  });

  it('runs the binary itself, not on Node', async () => {
    const spec = binarySpec(exe);
    await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => exe });
    const launch = managedLaunch(spec, root, '/usr/bin/node', 'linux')!;
    assert.notEqual(launch.command, '/usr/bin/node');
  });

  it('unpacks a gzip download into the executable', async () => {
    const wire = zlib.gzipSync(exe);
    const spec = binarySpec(exe, { format: 'gzip' }, wire);
    const r = await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => wire });
    assert.equal(r.ok, true);
    assert.deepEqual(fs.readFileSync(path.join(managedInstallDir(spec, root), 'fakebin')), exe);
  });

  it('names the file with .exe on Windows and installs that machine\'s build', async () => {
    const spec = binarySpec(exe);
    const urls: string[] = [];
    const r = await installManagedLsp(spec, {
      root, platform: { platform: 'win32', key: 'win32-x64' }, fetchBytes: async (u) => { urls.push(u); return exe; },
    });
    assert.equal(r.ok, true);
    assert.deepEqual(urls, ['https://github.com/o/fakebin/releases/download/2026-01-01/fakebin.exe']);
    assert.ok(fs.existsSync(path.join(managedInstallDir(spec, root), 'fakebin.exe')));
    assert.equal(managedLaunch(spec, root, undefined, 'win32')?.command, path.join(managedInstallDir(spec, root), 'fakebin.exe'));
  });

  it('refuses a download whose hash does not match and leaves nothing on disk', async () => {
    const spec = binarySpec(exe);
    const r = await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => Buffer.from('tampered') });
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /integrity/i);
    assert.equal(fs.existsSync(managedInstallDir(spec, root)), false);
    assert.deepEqual(fs.readdirSync(root).filter((n) => n.startsWith('.staging')), []);
  });

  it('says so when there is no build for this machine, without downloading', async () => {
    let fetched = false;
    const r = await installManagedLsp(binarySpec(exe), {
      root, platform: { platform: 'linux', key: 'linux-arm64' }, fetchBytes: async () => { fetched = true; return exe; },
    });
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /no managed build for this machine/);
    assert.equal(fetched, false);
    const none = await installManagedLsp(binarySpec(exe), { root, platform: { platform: 'linux', key: undefined } });
    assert.equal(none.ok, false);
  });

  it('refuses a URL that is not https on github.com before fetching', async () => {
    for (const url of ['http://github.com/o/r/releases/download/x/y', 'https://evil.example/y', 'not a url']) {
      let fetched = false;
      const spec = binarySpec(exe, { assets: { 'linux-x64': { url, integrity: sha256(exe) } } });
      const r = await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => { fetched = true; return exe; } });
      assert.equal(r.ok, false, url);
      assert.equal(fetched, false, url);
    }
  });

  it('is idempotent: an installed version is not downloaded again', async () => {
    const spec = binarySpec(exe);
    await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => exe });
    let again = false;
    const r = await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => { again = true; return exe; } });
    assert.deepEqual(r, { ok: true, dir: managedInstallDir(spec, root), alreadyInstalled: true });
    assert.equal(again, false);
  });

  it('reports a corrupt gzip and leaves no partial install', async () => {
    const wire = Buffer.from('not gzip at all');
    const spec = binarySpec(exe, { format: 'gzip' }, wire);
    const r = await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => wire });
    assert.equal(r.ok, false);
    assert.equal(fs.existsSync(managedInstallDir(spec, root)), false);
    assert.deepEqual(fs.readdirSync(root).filter((n) => n.startsWith('.staging')), []);
  });

  it('is not launchable when the executable is missing from an install', async () => {
    const spec = binarySpec(exe);
    await installManagedLsp(spec, { root, platform: linuxX64, fetchBytes: async () => exe });
    fs.rmSync(path.join(managedInstallDir(spec, root), 'fakebin'));
    assert.equal(managedLaunch(spec, root, undefined, 'linux'), undefined);
  });
});

describe('fetchPinned', () => {
  const hosts = ['github.com', 'objects.githubusercontent.com'];
  const reply = (status: number, body = '', headers: Record<string, string> = {}): Response =>
    new Response(status === 204 ? null : body, { status, headers });

  it('follows a redirect to an allowed host and returns the bytes', async () => {
    const seen: string[] = [];
    const doFetch = (async (u: string) => {
      seen.push(u);
      return u.startsWith('https://github.com/') ? reply(302, '', { location: 'https://objects.githubusercontent.com/blob/1' }) : reply(200, 'payload');
    }) as unknown as typeof fetch;
    const buf = await fetchPinned('https://github.com/o/r/releases/download/t/f', hosts, doFetch);
    assert.equal(buf.toString(), 'payload');
    assert.deepEqual(seen, ['https://github.com/o/r/releases/download/t/f', 'https://objects.githubusercontent.com/blob/1']);
  });

  it('refuses a redirect to a host that is not allowed, to plain http, or with no location', async () => {
    for (const location of ['https://evil.example/x', 'http://github.com/x', undefined]) {
      const doFetch = (async () => reply(302, '', location ? { location } : {})) as unknown as typeof fetch;
      await assert.rejects(fetchPinned('https://github.com/a', hosts, doFetch), /not allowed/, String(location));
    }
  });

  it('stops after too many redirects', async () => {
    const doFetch = (async () => reply(302, '', { location: 'https://github.com/loop' })) as unknown as typeof fetch;
    await assert.rejects(fetchPinned('https://github.com/a', hosts, doFetch), /too many times/);
  });

  it('reports an HTTP error and enforces the size cap', async () => {
    await assert.rejects(fetchPinned('https://github.com/a', hosts, (async () => reply(404)) as unknown as typeof fetch), /HTTP 404/);
    const huge = (async () => reply(200, 'x', { 'content-length': String(1024 * 1024 * 1024) })) as unknown as typeof fetch;
    await assert.rejects(fetchPinned('https://github.com/a', hosts, huge), /size cap/);
  });
});


describe('installManagedLsp: npm servers with dependencies', () => {
  const sriOf = (b: Buffer): string => sri(b);
  // A server that needs two packages to run: one plain, one scoped and one nested inside it.
  const depA = tgz([tarEntry('package/index.js', "module.exports = 'A:' + require('@scope/b') + ':' + require('inner')")]);
  const depB = tgz([tarEntry('package/index.js', "module.exports = 'B'")]);
  const depInner = tgz([tarEntry('package/index.js', "module.exports = 'inner'")]);
  const server = tgz([tarEntry('package/server.js', "console.log(require('dep-a'))")]);
  const bytesByUrl: Record<string, Buffer> = {
    'https://registry.npmjs.org/dep-a/-/dep-a-1.0.0.tgz': depA,
    'https://registry.npmjs.org/b/-/b-1.0.0.tgz': depB,
    'https://registry.npmjs.org/inner/-/inner-1.0.0.tgz': depInner,
  };
  const deps = [
    { path: 'node_modules/dep-a', url: 'https://registry.npmjs.org/dep-a/-/dep-a-1.0.0.tgz', integrity: sriOf(depA) },
    { path: 'node_modules/@scope/b', url: 'https://registry.npmjs.org/b/-/b-1.0.0.tgz', integrity: sriOf(depB) },
    { path: 'node_modules/dep-a/node_modules/inner', url: 'https://registry.npmjs.org/inner/-/inner-1.0.0.tgz', integrity: sriOf(depInner) },
  ];
  const fetchAll = async (url: string): Promise<Buffer> => (url.endsWith('fakels-1.0.0.tgz') ? server : bytesByUrl[url]!);

  it('lays each dependency out as node_modules, so the server runs with them', async () => {
    const spec = specFor(server, { deps });
    const r = await installManagedLsp(spec, { root, fetchBytes: fetchAll });
    assert.equal(r.ok, true, JSON.stringify(r));
    const dir = managedInstallDir(spec, root);
    assert.equal(fs.readFileSync(path.join(dir, 'node_modules/@scope/b/index.js'), 'utf8'), "module.exports = 'B'");
    assert.equal(fs.readFileSync(path.join(dir, 'node_modules/dep-a/node_modules/inner/index.js'), 'utf8'), "module.exports = 'inner'");
    const launch = managedLaunch(spec, root)!;
    const run = spawnSync(launch.command, launch.args.filter((a) => a !== '--stdio'), { encoding: 'utf8' });
    assert.equal(run.stdout.trim(), 'A:B:inner', run.stderr);
  });

  it('refuses the whole install when one dependency fails its integrity check, leaving nothing behind', async () => {
    const tampered = deps.map((d, i) => (i === 1 ? { ...d, integrity: sriOf(Buffer.from('other')) } : d));
    const spec = specFor(server, { deps: tampered });
    const r = await installManagedLsp(spec, { root, fetchBytes: fetchAll });
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /integrity check failed for node_modules\/@scope\/b/);
    assert.equal(fs.existsSync(managedInstallDir(spec, root)), false);
    assert.deepEqual(fs.readdirSync(root).filter((n) => n.startsWith('.staging')), []);
  });

  it('refuses a dependency path that could write outside the install, before downloading anything', async () => {
    for (const bad of ['node_modules/../../evil', '../evil', '/etc/evil', 'node_modules', 'node_modules/a/../b', 'node_modules/@scope', 'lib/node_modules/x']) {
      let fetched = 0;
      const spec = specFor(server, { deps: [{ ...deps[0]!, path: bad }] });
      const r = await installManagedLsp(spec, { root, fetchBytes: async (u) => { fetched++; return fetchAll(u); } });
      assert.equal(r.ok, false, bad);
      assert.match((r as { error: string }).error, /unsafe dependency path/, bad);
      assert.equal(fetched, 1, `${bad}: only the server tarball was fetched`);
    }
  });

  it('refuses a dependency URL that is not https on the registry', async () => {
    for (const url of ['https://evil.example/x.tgz', 'http://registry.npmjs.org/x.tgz']) {
      const spec = specFor(server, { deps: [{ ...deps[0]!, url }] });
      const r = await installManagedLsp(spec, { root, fetchBytes: fetchAll });
      assert.equal(r.ok, false, url);
    }
  });

  it('downloads at most four at a time, and every one', async () => {
    const many = Array.from({ length: 11 }, (_, i) => ({
      path: `node_modules/d${i}`, url: `https://registry.npmjs.org/d${i}/-/d${i}-1.0.0.tgz`, integrity: sriOf(depB),
    }));
    let active = 0; let peak = 0; let total = 0;
    const spec = specFor(server, { deps: many });
    const r = await installManagedLsp(spec, {
      root,
      fetchBytes: async (u) => {
        if (u.endsWith('fakels-1.0.0.tgz')) return server;
        active++; total++; peak = Math.max(peak, active);
        await new Promise((res) => setTimeout(res, 5));
        active--;
        return depB;
      },
    });
    assert.equal(r.ok, true);
    assert.equal(total, 11);
    assert.ok(peak > 1 && peak <= 4, `peak ${peak}`);
  });

  it('shares one install between servers of the same package, so the second needs no download', async () => {
    const both = tgz([tarEntry('package/a.js', 'a'), tarEntry('package/b.js', 'b')]);
    const a = specFor(both, { id: 'pkg', language: 'la', entry: 'a.js' });
    const b = specFor(both, { id: 'pkg', language: 'lb', entry: 'b.js' });
    assert.equal((await installManagedLsp(a, { root, fetchBytes: async () => both })).ok, true);
    assert.equal(managedLaunch(b, root)?.args[0], path.join(managedInstallDir(b, root), 'b.js'));
    let fetched = false;
    const r = await installManagedLsp(b, { root, fetchBytes: async () => { fetched = true; return both; } });
    assert.deepEqual(r, { ok: true, dir: managedInstallDir(b, root), alreadyInstalled: true });
    assert.equal(fetched, false);
  });
});

describe('isSafeDepPath', () => {
  it('accepts what npm lays out and nothing that can climb out', () => {
    for (const ok of ['node_modules/a', 'node_modules/@scope/a', 'node_modules/a/node_modules/b', 'node_modules/@s/a/node_modules/@t/b', 'node_modules/a.b-c_d~e']) {
      assert.equal(isSafeDepPath(ok), true, ok);
    }
    for (const bad of ['', 'node_modules', 'a', 'node_modules/..', 'node_modules/.', 'node_modules/...', 'node_modules/a/..', 'node_modules//a', 'node_modules/@/a', 'node_modules/@scope', 'node_modules/a b', 'node_modules/a/b']) {
      assert.equal(isSafeDepPath(bad), false, JSON.stringify(bad));
    }
  });
});

describe('managed catalog: every entry is pinned and can start', () => {
  it('pins every npm tarball, and every dependency, to the registry with a sha512 and its own version in the URL', () => {
    const npm = MANAGED_LSP_CATALOG.filter((s): s is ManagedNpmSpec => s.kind !== 'binary');
    assert.ok(npm.length >= 6, 'python, yaml, json, html, css, bash, dockerfile');
    for (const spec of npm) {
      for (const pin of [{ path: spec.id, url: spec.url, integrity: spec.integrity }, ...(spec.deps ?? [])]) {
        const u = new URL(pin.url);
        assert.equal(u.protocol, 'https:', pin.path);
        assert.equal(u.hostname, 'registry.npmjs.org', pin.path);
        assert.match(pin.integrity, /^sha512-[A-Za-z0-9+/]{86}==$/, pin.path);
        assert.match(u.pathname, /\/-\/[^/]+-\d+\.\d+\.\d+[^/]*\.tgz$/, pin.path);
      }
      assert.ok(spec.url.endsWith(`-${spec.version}.tgz`), `${spec.id} URL is the pinned ${spec.version}`);
      for (const dep of spec.deps ?? []) assert.equal(isSafeDepPath(dep.path), true, dep.path);
      const paths = (spec.deps ?? []).map((d) => d.path);
      assert.equal(new Set(paths).size, paths.length, `${spec.id} has no duplicate dependency`);
    }
  });

  it('serves only languages AMI has a server definition and an install hint for, once each per machine', () => {
    const seen = new Set<string>();
    for (const spec of MANAGED_LSP_CATALOG) {
      assert.ok(DEFAULT_LSP_SERVERS[spec.language], `${spec.language} is a built-in language`);
      assert.ok(LSP_INSTALL_HINTS[spec.language], `${spec.language} keeps a manual install hint as the fallback`);
      assert.equal(seen.has(spec.language), false, `${spec.language} is listed once`);
      seen.add(spec.language);
    }
  });

  it('shares one version per install directory, so a shared package never installs two versions', () => {
    const versions = new Map<string, string>();
    for (const spec of MANAGED_LSP_CATALOG) {
      const key = spec.id;
      assert.equal(versions.get(key) ?? spec.version, spec.version, `${key} has one version`);
      versions.set(key, spec.version);
    }
  });
});
