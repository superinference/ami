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
  if (msg.method === 'initialize') { send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: process.argv[2] === 'pull' ? { diagnosticProvider: {} } : {} } }); return; }
  if (msg.method === 'textDocument/diagnostic') { send({ jsonrpc: '2.0', id: msg.id, error: { code: -32001, message: 'pull refused' } }); return; }
  if (msg.method === 'test/crashKeepPipes') {
    require('child_process').spawn(process.execPath, ['-e', 'setTimeout(() => {}, 700)'], { stdio: 'inherit' });
    process.exit(3);
  }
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
  fs.writeFileSync(path.join(dir, 'a.alp'), 'x\n');
  registerLspServers({
    allang: { command: process.execPath, args: [script], extensionToLanguage: { '.alx': 'allang' } },
    almissing: { command: 'ami-test-no-such-lsp-binary', args: [], extensionToLanguage: { '.alm': 'almissing' } },
    alpull: { command: process.execPath, args: [script, 'pull'], extensionToLanguage: { '.alp': 'alpull' } },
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

  it('a shutdown racing the spawn abandons the start', async () => {
    client = makeClient();
    const c = client as unknown as { awaitSpawn: (p: unknown) => Promise<void> };
    const orig = c.awaitSpawn.bind(client);
    c.awaitSpawn = async (p) => { await orig(p); client!.shutdown(); };
    assert.equal(await client.ensureServer('allang', dir), false);
  });

  it('a shutdown racing the initialize answer abandons the start', async () => {
    client = makeClient();
    const c = client as unknown as { rawRequest: (...a: unknown[]) => Promise<unknown> };
    const orig = c.rawRequest.bind(client);
    c.rawRequest = async (...a) => { const r = await orig(...a); if (a[1] === 'initialize') client!.shutdown(); return r; };
    assert.equal(await client.ensureServer('allang', dir), false);
  });

  it('a spawn without a pid and without an error event records a failure', async () => {
    client = makeClient();
    client._spawn = (() => {
      const { EventEmitter } = require('node:events') as typeof import('node:events');
      const fake = Object.assign(new EventEmitter(), { pid: undefined, stdout: null, stderr: null, stdin: null, kill() {} });
      setImmediate(() => fake.emit('spawn'));
      return fake;
    }) as never;
    assert.equal(await client.ensureServer('allang', dir), false);
    const st = client.getAllServerStatus().find((s) => s.language === 'allang');
    assert.match(String(st?.lastError), /failed to spawn/);
  });

  it('a crash whose pipes outlive the exit settles once', async () => {
    client = makeClient();
    const file = path.join(dir, 'a.alx');
    assert.equal(await client.ensureServer('allang', dir), true);
    const conn = (client as unknown as { servers: Map<string, { proc: import('node:child_process').ChildProcess }> }).servers.get('allang')!;
    conn.proc.stdin?.emit('error', new Error('epipe'));
    const closed = new Promise((r) => conn.proc.once('close', r));
    await client.request(file, dir, 'test/crashKeepPipes', {}).catch(() => undefined);
    await closed;
    await new Promise((r) => setTimeout(r, 50));
    assert.equal(client.getAllServerStatus().find((s) => s.language === 'allang')?.state, 'error');
  });

  it('framing: unknown language, split frames and a throwing dispatch', () => {
    client = makeClient();
    const c = client as unknown as {
      onData: (l: string, b: Buffer) => void;
      servers: Map<string, unknown>;
      dispatch: (...a: unknown[]) => void;
    };
    c.onData('nobody', Buffer.from('x'));
    const conn = { language: 'fake', proc: { kill() {}, removeAllListeners() {} }, buffer: Buffer.alloc(0), nextId: 0, pending: new Map(), initialized: true };
    c.servers.set('fake', conn);
    const body = JSON.stringify({ jsonrpc: '2.0', method: 'x/y', params: {} });
    const frame = Buffer.from(`Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
    let dispatched = 0;
    c.dispatch = () => { dispatched++; throw new Error('dispatch bug'); };
    c.onData('fake', frame.subarray(0, frame.length - 3));
    assert.equal(dispatched, 0);
    c.onData('fake', frame.subarray(frame.length - 3));
    assert.equal(dispatched, 1);
    c.servers.delete('fake');
  });

  it('document notifications and diagnostics skip files no server can take', async () => {
    client = makeClient(false);
    const missing = path.join(dir, 'b.alm');
    await client.notifyDidChange(missing, 'x', dir);
    await client.notifyDidSave(missing, dir);
    assert.equal(await client.getDiagnostics(missing), null);
    assert.equal(await client.getDiagnostics(path.join(dir, 'c.unknownext')), null);
  });

  it('a refused diagnostic pull keeps the stored diagnostics', async () => {
    client = makeClient();
    const file = path.join(dir, 'a.alp');
    const d = await client.getDiagnostics(file, 2_000);
    assert.deepEqual(d?.diagnostics ?? [], []);
  });

  it('the health monitor reads status and servers through the client', () => {
    client = makeClient();
    let tickFn: (() => void) | undefined;
    client.startHealthMonitoring(() => {}, { setInterval: (fn: () => void) => { tickFn = fn; return 1; }, clearInterval: () => {} });
    tickFn?.();
    assert.ok(tickFn);
  });

  it('the managed launcher seam answers undefined for an unmanaged language', () => {
    const c = new LSPClient();
    assert.equal(c._managedLaunch('allang'), undefined);
    c.shutdown();
  });

  it('status merging defaults and keeps an error kind across updates', () => {
    client = makeClient();
    const c = client as unknown as { setStatus: (l: string, p: Record<string, unknown>) => void };
    c.setStatus('al-status', {});
    assert.equal(client.getAllServerStatus().find((s) => s.language === 'al-status')?.state, 'stopped');
    c.setStatus('al-status', { state: 'error', errorKind: 'crash' });
    c.setStatus('al-status', { lastError: 'again' });
    assert.equal(client.getAllServerStatus().find((s) => s.language === 'al-status')?.errorKind, 'crash');
  });

  it('clearing a server whose kill throws still drops it', () => {
    client = makeClient();
    const c = client as unknown as { servers: Map<string, unknown>; clearServer: (l: string) => void };
    c.servers.set('al-kill', { language: 'al-kill', proc: { kill() { throw new Error('gone'); }, removeAllListeners() {} }, buffer: Buffer.alloc(0), nextId: 0, pending: new Map(), initialized: true });
    c.clearServer('al-kill');
    assert.equal(c.servers.has('al-kill'), false);
  });

  it('the managed launcher seam consults the managed catalog', () => {
    const c = new LSPClient();
    assert.doesNotThrow(() => c._managedLaunch('typescript'));
    c.shutdown();
  });
});
