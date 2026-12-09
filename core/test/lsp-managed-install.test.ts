import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as crypto from 'node:crypto';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as zlib from 'node:zlib';

import {
  MANAGED_LSP_CATALOG,
  findManagedSpec,
  installManagedLsp,
  managedInstallDir,
  managedLaunch,
  type ManagedLspSpec,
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
function specFor(buf: Buffer, over: Partial<ManagedLspSpec> = {}): ManagedLspSpec {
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
