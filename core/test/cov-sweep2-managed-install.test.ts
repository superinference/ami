import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as crypto from 'node:crypto';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as zlib from 'node:zlib';
import { installManagedLsp, extractTarball, type ManagedNpmSpec } from '../src/lsp/managed-install';

function tarEntry(name: string, data: string, type = '0'): Buffer {
  const body = Buffer.from(data);
  const h = Buffer.alloc(512);
  h.write(name, 0, 'utf8');
  h.write('0000755\0', 100); h.write('0000000\0', 108); h.write('0000000\0', 116);
  h.write(body.length.toString(8).padStart(11, '0') + '\0', 124);
  h.write('00000000000\0', 136); h.write('        ', 148); h.write(type, 156);
  h.write('ustar\0', 257); h.write('00', 263);
  let sum = 0; for (const b of h) sum += b;
  h.write(sum.toString(8).padStart(6, '0') + '\0 ', 148);
  return Buffer.concat([h, body, Buffer.alloc((512 - (body.length % 512)) % 512)]);
}
const tgz = (e: Buffer[]) => zlib.gzipSync(Buffer.concat([...e, Buffer.alloc(1024)]));
const sri = (b: Buffer) => 'sha512-' + crypto.createHash('sha512').update(b).digest('base64');

let root: string;
beforeEach(() => { root = fs.mkdtempSync(path.join(os.tmpdir(), 'sw2-lsp-')); });
afterEach(() => { fs.rmSync(root, { recursive: true, force: true }); });

describe('managed LSP install remaining arms', () => {
  it('a "./" directory entry maps to the install root itself', () => {
    const dest = path.join(root, 'out');
    fs.mkdirSync(dest);
    const n = extractTarball(tgz([tarEntry('./', '', '5'), tarEntry('package/a.js', 'a')]), dest);
    assert.ok(n >= 1);
    assert.equal(fs.readFileSync(path.join(dest, 'a.js'), 'utf-8'), 'a');
  });

  it('a download failure before staging reports the error and leaves no staging dir', async () => {
    const buf = tgz([tarEntry('package/server.js', 'x')]);
    const spec: ManagedNpmSpec = {
      id: 'zetals', language: 'zeta', displayName: 'ZetaLS', version: '1.0.0',
      url: 'https://registry.npmjs.org/zetals/-/zetals-1.0.0.tgz', integrity: sri(buf), entry: 'server.js', args: [],
    };
    const r = await installManagedLsp(spec, { root, fetchBytes: async () => { throw new Error('offline'); } });
    assert.deepEqual(r, { ok: false, error: 'offline' });
    assert.ok(!fs.existsSync(root) || !fs.readdirSync(root).some((f) => f.startsWith('.staging-')));
  });
});
