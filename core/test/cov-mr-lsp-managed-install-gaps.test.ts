/**
 * Managed LSP install edges: archive names with a NUL (via pax), a root-only
 * directory entry, a legacy NUL type flag and a blank size field, a malformed
 * integrity string, the default install root, and staging cleanup when the
 * package lacks its entry file.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as zlib from 'node:zlib';
import * as crypto from 'node:crypto';
import { extractTarball, installManagedLsp, managedLspRoot, verifyIntegrity, type ManagedLspSpec } from '../src/lsp/managed-install';

function entry(name: string, data: Buffer | string, type = '0', opts: { blankSize?: boolean } = {}): Buffer {
  const body = Buffer.isBuffer(data) ? data : Buffer.from(data);
  const h = Buffer.alloc(512);
  h.write(name, 0, 'utf8');
  h.write('0000644\0', 100);
  if (!opts.blankSize) h.write(body.length.toString(8).padStart(11, '0') + '\0', 124);
  if (type) h.write(type, 156);
  return Buffer.concat([h, body, Buffer.alloc((512 - (body.length % 512)) % 512)]);
}
const gz = (entries: Buffer[]): Buffer => zlib.gzipSync(Buffer.concat([...entries, Buffer.alloc(1024)]));

let dest: string;
beforeEach(() => { dest = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-lsp-')); });
afterEach(() => { fs.rmSync(dest, { recursive: true, force: true }); });

describe('extractTarball edges', () => {
  it('refuses a pax path carrying a NUL byte', () => {
    const p = 'path=package/a\0b';
    const pax = entry('PaxHeader', `${p.length + 4} ${p}\n`, 'x');
    assert.throws(() => extractTarball(gz([pax, entry('x', 'data')]), dest), /NUL/);
  });
  it('a top-folder-only directory entry maps to the destination', () => {
    assert.equal(extractTarball(gz([entry('package/', '', '5')]), dest), 0);
    assert.ok(fs.existsSync(dest));
  });
  it('treats a NUL type flag as a regular file and a blank size as empty', () => {
    assert.equal(extractTarball(gz([entry('package/a.txt', 'hi', '')]), dest), 1);
    assert.equal(fs.readFileSync(path.join(dest, 'a.txt'), 'utf8'), 'hi');
    assert.equal(extractTarball(gz([entry('package/empty.txt', '', '0', { blankSize: true })]), dest), 1);
    assert.equal(fs.readFileSync(path.join(dest, 'empty.txt'), 'utf8'), '');
  });
});

describe('managed install helpers', () => {
  it('a malformed integrity string never verifies', () => {
    assert.equal(verifyIntegrity(Buffer.from('x'), 'md5-abc'), false);
  });
  it('the install root lives under the config dir', () => {
    assert.equal(path.basename(managedLspRoot({})), 'lsp');
  });
  it('a binary spec without a build for this machine stops before touching the default root', async () => {
    const spec = { id: 'fakebin', language: 'fake', displayName: 'FakeBin', version: '1', kind: 'binary', assets: {}, args: [] } as unknown as ManagedLspSpec;
    const r = await installManagedLsp(spec);
    assert.equal(r.ok, false);
  });
  it('removes the staging folder when the package has no entry file', async () => {
    const tgz = gz([entry('package/other.js', 'x')]);
    const spec: ManagedLspSpec = {
      id: 'fakels', language: 'fake', displayName: 'FakeLS', version: '1.0.0',
      url: 'https://registry.npmjs.org/fakels/-/fakels-1.0.0.tgz',
      integrity: 'sha256-' + crypto.createHash('sha256').update(tgz).digest('base64'),
      entry: 'server.js', args: [],
    } as ManagedLspSpec;
    const r = await installManagedLsp(spec, { root: dest, fetchBytes: async () => tgz });
    assert.equal(r.ok, false);
    assert.match((r as { error: string }).error, /entry server\.js not found/);
    assert.deepEqual(fs.readdirSync(dest).filter((n) => n.startsWith('.staging-')), []);
  });
});
