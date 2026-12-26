/**
 * Managed LSP install edges not reached elsewhere: the archive entry cap, pax headers without a path record,
 * an oversize body with no declared length, relative redirects, and npm dependency failures.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as zlib from 'node:zlib';
import * as crypto from 'node:crypto';
import {
  extractTarball, fetchPinned, installManagedLsp, isSafeDepPath, MANAGED_LSP_MAX_DOWNLOAD_BYTES, type ManagedLspSpec,
} from '../src/lsp/managed-install';

function entry(name: string, data: Buffer | string, type = '0'): Buffer {
  const body = Buffer.isBuffer(data) ? data : Buffer.from(data);
  const h = Buffer.alloc(512);
  h.write(name, 0, 'utf8');
  h.write('0000644\0', 100);
  h.write(body.length.toString(8).padStart(11, '0') + '\0', 124);
  h.write(type, 156);
  return Buffer.concat([h, body, Buffer.alloc((512 - (body.length % 512)) % 512)]);
}
const gz = (entries: Buffer[]): Buffer => zlib.gzipSync(Buffer.concat([...entries, Buffer.alloc(1024)]));
const sri = (b: Buffer): string => 'sha512-' + crypto.createHash('sha512').update(b).digest('base64');

let dest: string;
beforeEach(() => { dest = fs.mkdtempSync(path.join(os.tmpdir(), 'al-lsp-')); });
afterEach(() => { fs.rmSync(dest, { recursive: true, force: true }); });

describe('extractTarball limits', () => {
  it('refuses an archive with more entries than the cap', () => {
    const g = entry('global', '', 'g');
    const many = Buffer.concat(Array.from({ length: 50_001 }, () => g));
    assert.throws(() => extractTarball(zlib.gzipSync(Buffer.concat([many, Buffer.alloc(1024)])), dest), /too many entries/);
  });

  it('a pax header with no path record leaves the next entry its own name', () => {
    const pax = entry('PaxHeader', '12 mtime=1\n', 'x');
    assert.equal(extractTarball(gz([pax, entry('package/own.js', 'o')]), dest), 1);
    assert.equal(fs.readFileSync(path.join(dest, 'own.js'), 'utf8'), 'o');
  });
});

describe('fetchPinned edges', () => {
  const hosts = ['github.com'];
  it('refuses an oversize body that declared no length', async () => {
    const doFetch = (async () => ({
      status: 200, ok: true, headers: new Headers(),
      arrayBuffer: async () => new ArrayBuffer(MANAGED_LSP_MAX_DOWNLOAD_BYTES + 1),
    })) as unknown as typeof fetch;
    await assert.rejects(fetchPinned('https://github.com/a', hosts, doFetch), /size cap/);
  });

  it('resolves a relative redirect against the current URL', async () => {
    const seen: string[] = [];
    const doFetch = (async (u: string) => {
      seen.push(u);
      return seen.length === 1
        ? new Response('', { status: 302, headers: { location: '/next' } })
        : new Response('ok', { status: 200 });
    }) as unknown as typeof fetch;
    assert.equal((await fetchPinned('https://github.com/a', hosts, doFetch)).toString(), 'ok');
    assert.deepEqual(seen, ['https://github.com/a', 'https://github.com/next']);
  });
});

describe('isSafeDepPath', () => {
  it('accepts nested and scoped paths and refuses anything that could climb out', () => {
    assert.equal(isSafeDepPath('node_modules/a'), true);
    assert.equal(isSafeDepPath('node_modules/@s/a/node_modules/b'), true);
    for (const bad of ['node_modules', 'node_modules/..', 'node_modules/@../a', 'node_modules/@s', 'lib/a', 'node_modules/a/b', '']) {
      assert.equal(isSafeDepPath(bad), false, bad);
    }
  });
});

describe('installManagedLsp npm dependencies', () => {
  const pkg = gz([entry('package/server.js', 'main')]);
  const dep = gz([entry('package/index.js', 'dep')]);
  const spec = (deps: unknown[]): ManagedLspSpec => ({
    id: 'fakels', language: 'fake', displayName: 'FakeLS', version: '1.0.0',
    url: 'https://registry.npmjs.org/fakels/-/fakels-1.0.0.tgz', integrity: sri(pkg),
    entry: 'server.js', args: [], deps,
  } as unknown as ManagedLspSpec);
  const depUrl = 'https://registry.npmjs.org/d/-/d-1.0.0.tgz';
  const fetchBytes = async (u: string): Promise<Buffer> => (u === depUrl ? dep : pkg);

  it('lays out a scoped dependency next to the package', async () => {
    const r = await installManagedLsp(spec([{ path: 'node_modules/@s/d', url: depUrl, integrity: sri(dep) }]), { root: dest, fetchBytes });
    assert.equal(r.ok, true);
    const dir = (r as { dir: string }).dir;
    assert.equal(fs.readFileSync(path.join(dir, 'node_modules', '@s', 'd', 'index.js'), 'utf8'), 'dep');
  });

  it('fails cleanly on an unsafe dependency path, a disallowed host or a tampered dependency', async () => {
    const cases: [object, RegExp][] = [
      [{ path: '../x', url: depUrl, integrity: sri(dep) }, /unsafe dependency path/],
      [{ path: 'node_modules/d', url: 'https://evil.example/d.tgz', integrity: sri(dep) }, /host not allowed/],
      [{ path: 'node_modules/d', url: depUrl, integrity: sri(Buffer.from('other')) }, /integrity check failed for node_modules\/d/],
    ];
    for (const [d, re] of cases) {
      const r = await installManagedLsp(spec([d]), { root: dest, fetchBytes });
      assert.equal(r.ok, false);
      assert.match((r as { error: string }).error, re);
      assert.deepEqual(fs.readdirSync(dest).filter((n) => n.startsWith('.staging-') || n === 'fakels'), []);
    }
  });
});
