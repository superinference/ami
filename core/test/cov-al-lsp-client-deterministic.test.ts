/**
 * LSPClient arms that a real language server only reaches by timing: an error
 * response without a message, a custom server notification whose handler throws,
 * a throwing not-installed listener, and a shutdown whose stop fails (Error and
 * non-Error). A tiny stdio mock server (spawned with the current node binary)
 * answers deterministically, so the figures do not depend on a real server.
 */
import { describe, it, before, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { LSPClient } from '../src/lsp/client';
import { registerLspServers, resetLspServers } from '../src/lsp/config';

const SERVER = String.raw`
let buf = Buffer.alloc(0);
function send(m) { const b = JSON.stringify(m); process.stdout.write('Content-Length: ' + Buffer.byteLength(b) + '\r\n\r\n' + b); }
function handle(msg) {
  if (msg.method === 'initialize') { send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: {} } }); return; }
  if (msg.method === 'test/errNoMessage') { send({ jsonrpc: '2.0', id: msg.id, error: { code: -32000 } }); return; }
  if (msg.method === 'test/notify') { send({ jsonrpc: '2.0', method: 'custom/event', params: { n: 1 } }); send({ jsonrpc: '2.0', method: 'other/event', params: {} }); send({ jsonrpc: '2.0', id: msg.id, result: true }); return; }
  if (msg.method === 'shutdown') { send({ jsonrpc: '2.0', id: msg.id, result: null }); return; }
  if (msg.method === 'exit') { process.exit(0); }
}
process.stdin.on('data', (c) => {
  buf = Buffer.concat([buf, c]);
  for (;;) {
    const he = buf.indexOf('\r\n\r\n'); if (he === -1) return;
    const mm = /Content-Length:\s*(\d+)/i.exec(buf.subarray(0, he).toString());
    if (!mm) { buf = buf.subarray(he + 4); continue; }
    const len = Number(mm[1]); const bs = he + 4; if (buf.length < bs + len) return;
    const body = buf.subarray(bs, bs + len).toString(); buf = buf.subarray(bs + len);
    try { handle(JSON.parse(body)); } catch {}
  }
});
`;

let dir = '';
let client: LSPClient | null = null;
before(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-al-'));
  const script = path.join(dir, 'server.cjs');
  fs.writeFileSync(script, SERVER);
  fs.writeFileSync(path.join(dir, 'a.alx'), 'x\n');
  registerLspServers({
    allang: { command: process.execPath, args: [script], extensionToLanguage: { '.alx': 'allang' } },
    almissing: { command: 'ami-test-no-such-lsp-binary', args: [], extensionToLanguage: { '.alm': 'almissing' } },
  });
});
after(() => {
  resetLspServers();
  fs.rmSync(dir, { recursive: true, force: true });
});
afterEach(() => { client?.shutdown(); client = null; });

function makeClient(installed = true): LSPClient {
  const c = new LSPClient();
  c._isBinaryInstalled = () => installed;
  c._managedLaunch = () => undefined;
  c._sleep = async () => {};
  return c;
}
const tick = () => new Promise((r) => setImmediate(r));

describe('LSPClient deterministic arms', () => {
  it('an error response without a message rejects with the generic text', async () => {
    client = makeClient();
    const file = path.join(dir, 'a.alx');
    assert.equal(await client.ensureServer('allang', dir), true);
    await assert.rejects(client.request(file, dir, 'test/errNoMessage', {}), /LSP request failed/);
  });

  it('a throwing notification handler does not break dispatch of later handlers', async () => {
    client = makeClient();
    const file = path.join(dir, 'a.alx');
    const seen: unknown[] = [];
    client.onNotification('custom/event', () => { throw new Error('handler bug'); });
    client.onNotification('custom/event', (p) => { seen.push(p); });
    assert.equal(await client.request(file, dir, 'test/notify', {}), true);
    assert.deepEqual(seen, [{ n: 1 }]);
  });

  it('a throwing not-installed listener is isolated', async () => {
    client = makeClient(false);
    let calls = 0;
    client.onNotInstalled(() => { calls++; throw new Error('listener bug'); });
    assert.equal(await client.ensureServer('almissing', dir), false);
    assert.equal(calls, 1);
  });

  it('shutdown logs stop failures from Error and non-Error throws', async () => {
    client = makeClient();
    const servers = (client as unknown as { servers: Map<string, unknown> }).servers;
    const fakeConn = (kill: () => void) => ({
      proc: { pid: undefined, kill, removeAllListeners() {} },
      nextId: 0, pending: new Map(), capabilities: undefined, initialized: true,
    });
    servers.set('fake-a', fakeConn(() => { throw new Error('kill failed'); }));
    servers.set('fake-b', fakeConn(() => { throw 'kill refused'; }));
    client.shutdown();
    await tick(); await tick();
    assert.equal(servers.size, 0);
    client = null;
  });
});
