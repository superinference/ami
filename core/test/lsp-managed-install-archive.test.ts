import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as zlib from 'node:zlib';
import * as crypto from 'node:crypto';
import { extractTarball, installManagedLsp, MANAGED_LSP_MAX_DOWNLOAD_BYTES, type ManagedLspSpec, type ManagedNpmSpec } from '../src/lsp/managed-install';

function entry(name: string, data: Buffer | string, type = '0', prefix = ''): Buffer {
  const body = Buffer.isBuffer(data) ? data : Buffer.from(data);
  const h = Buffer.alloc(512);
  h.write(name, 0, 'utf8');
  h.write('0000644\0', 100);
  h.write(body.length.toString(8).padStart(11, '0') + '\0', 124);
  h.write(type, 156);
  if (prefix) h.write(prefix, 345, 'utf8');
  return Buffer.concat([h, body, Buffer.alloc((512 - (body.length % 512)) % 512)]);
}
const END = Buffer.alloc(1024);
const gz = (entries: Buffer[]): Buffer => zlib.gzipSync(Buffer.concat([...entries, END]));

let dest: string;
beforeEach(() => { dest = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-archive-')); });
afterEach(() => { fs.rmSync(dest, { recursive: true, force: true }); mock.restoreAll(); });

describe('extractTarball', () => {
  it('extracts directories and files, honouring the ustar prefix field and stripping the top folder', () => {
    const n = extractTarball(gz([entry('package/', '', '5'), entry('file.js', 'x', '0', 'package/lib')]), dest);
    assert.equal(n, 1);
    assert.equal(fs.readFileSync(path.join(dest, 'lib', 'file.js'), 'utf8'), 'x');
  });

  it('uses a pax path header for the next entry', () => {
    const pax = entry('PaxHeader', `${'30 path=package/deep/long-name.js'.length + 1} path=package/deep/long-name.js\n`, 'x');
    extractTarball(gz([pax, entry('ignored', 'data')]), dest);
    assert.equal(fs.readFileSync(path.join(dest, 'deep', 'long-name.js'), 'utf8'), 'data');
  });

  it('uses a GNU long-name entry for the next entry and ignores global pax headers', () => {
    const long = entry('././@LongLink', 'package/gnu/long.js\0', 'L');
    extractTarball(gz([entry('global', 'k=v\n', 'g'), long, entry('short', 'g')]), dest);
    assert.equal(fs.readFileSync(path.join(dest, 'gnu', 'long.js'), 'utf8'), 'g');
  });

  it('refuses link entries', () => {
    assert.throws(() => extractTarball(gz([entry('package/l', '', '2')]), dest), /refusing link entry/);
    assert.throws(() => extractTarball(gz([entry('package/l', '', '1')]), dest), /refusing link entry/);
  });

  it('refuses unsupported entry types', () => {
    assert.throws(() => extractTarball(gz([entry('package/dev', '', '3')]), dest), /unsupported archive entry type "3"/);
  });

  it('refuses a truncated archive', () => {
    const h = entry('package/a.js', 'abc');
    const cut = h.subarray(0, 520); // header + a partial data block, no padding
    const bad = zlib.gzipSync(Buffer.concat([cut.subarray(0, 512), Buffer.alloc(0)]));
    // header claims 3 bytes but nothing follows
    assert.throws(() => extractTarball(bad, dest), /truncated archive/);
  });

  it('refuses paths that climb out, absolute paths and drive paths', () => {
    assert.throws(() => extractTarball(gz([entry('package/../evil.js', 'x')]), dest), /unsafe archive path/);
    assert.throws(() => extractTarball(gz([entry('/etc/evil.js', 'x')]), dest), /unsafe archive path/);
    assert.throws(() => extractTarball(gz([entry('C:/evil.js', 'x')]), dest), /unsafe archive path/);
  });

  it('refuses a file entry that resolves to the install root itself', () => {
    assert.throws(() => extractTarball(gz([entry('package', 'x')]), dest), /unsafe archive path/);
  });

  it('stops at the end-of-archive marker', () => {
    const n = extractTarball(gz([entry('package/a.js', '1')]), dest);
    assert.equal(n, 1);
  });
});

describe('installManagedLsp download guards', () => {
  const spec = (over: Partial<ManagedNpmSpec> = {}): ManagedNpmSpec => ({
    id: 'fakels', language: 'fake', displayName: 'FakeLS', version: '1.0.0',
    url: 'https://registry.npmjs.org/fakels/-/fakels-1.0.0.tgz',
    integrity: 'sha512-' + crypto.createHash('sha512').update('x').digest('base64'),
    entry: 'server.js', args: [], ...over,
  });

  it('rejects an unparsable url, a non-https url and a host outside the allowlist', async () => {
    assert.match((await installManagedLsp(spec({ url: 'not a url' }), { root: dest }) as { error: string }).error, /invalid download URL/);
    assert.match((await installManagedLsp(spec({ url: 'http://registry.npmjs.org/a.tgz' }), { root: dest }) as { error: string }).error, /non-https/);
    assert.match((await installManagedLsp(spec({ url: 'https://evil.example.com/a.tgz' }), { root: dest }) as { error: string }).error, /host not allowed/);
  });

  it('the default downloader reports HTTP failures and oversize bodies', async () => {
    mock.method(globalThis, 'fetch', async () => new Response('nope', { status: 404 }));
    assert.match((await installManagedLsp(spec(), { root: dest }) as { error: string }).error, /HTTP 404/);

    mock.restoreAll();
    mock.method(globalThis, 'fetch', async () => new Response('x', { status: 200, headers: { 'content-length': String(MANAGED_LSP_MAX_DOWNLOAD_BYTES + 1) } }));
    assert.match((await installManagedLsp(spec(), { root: dest }) as { error: string }).error, /size cap/);
  });

  it('the default downloader feeds bytes through the integrity check', async () => {
    mock.method(globalThis, 'fetch', async () => new Response('x', { status: 200 }));
    // integrity of the body matches, but the archive is not a tarball → install fails cleanly
    const res = await installManagedLsp(spec(), { root: dest });
    assert.equal(res.ok, false);
    assert.equal(fs.readdirSync(dest).filter((f) => f.startsWith('.staging-')).length, 0);
  });
});
