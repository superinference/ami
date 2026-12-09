import { describe, it, before, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

import { LSPClient } from '../src/lsp/client';
import { registerLspServers, resetLspServers } from '../src/lsp/config';

// A minimal Content-Length framed LSP server: answers initialize / shutdown, exits on exit.
const SERVER = String.raw`
let buf = Buffer.alloc(0);
function send(msg) { const b = JSON.stringify(msg); process.stdout.write('Content-Length: ' + Buffer.byteLength(b) + '\r\n\r\n' + b); }
process.stdin.on('data', (d) => {
  buf = Buffer.concat([buf, d]);
  for (;;) {
    const i = buf.indexOf('\r\n\r\n'); if (i < 0) return;
    const len = Number(/Content-Length: (\d+)/i.exec(buf.subarray(0, i).toString())[1]);
    if (buf.length < i + 4 + len) return;
    const msg = JSON.parse(buf.subarray(i + 4, i + 4 + len).toString()); buf = buf.subarray(i + 4 + len);
    if (msg.method === 'initialize') send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: {} } });
    else if (msg.method === 'shutdown') send({ jsonrpc: '2.0', id: msg.id, result: null });
    else if (msg.method === 'exit') process.exit(0);
  }
});
`;

let dir: string;
let script: string;
let client: LSPClient | undefined;

before(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-managed-launch-'));
  script = path.join(dir, 'server.cjs');
  fs.writeFileSync(script, SERVER);
  registerLspServers({
    mlang: { command: 'ml-server-not-on-path', extensionToLanguage: { '.ml': 'mlang' } },
  });
});
after(() => { resetLspServers(); fs.rmSync(dir, { recursive: true, force: true }); });
afterEach(() => client?.shutdown());

describe('LSP client launches an installed managed server when PATH has none', () => {
  it('spawns the managed launch, with no health error and no not-installed event', async () => {
    client = new LSPClient();
    client._isBinaryInstalled = (c) => c === process.execPath; // only the managed node "exists"
    client._managedLaunch = (language) => language === 'mlang' ? { command: process.execPath, args: [script] } : undefined;
    const health: unknown[] = [];
    const notInstalled: unknown[] = [];
    client.onHealthError((e) => health.push(e));
    client.onNotInstalled((e) => notInstalled.push(e));
    assert.equal(await client.ensureServer('mlang', dir), true);
    assert.deepEqual(health, []);
    assert.deepEqual(notInstalled, []);
    assert.equal(client.getServerStatus('mlang')?.state, 'running');
  });

  it('a PATH binary still wins over a managed one', async () => {
    client = new LSPClient();
    client._isBinaryInstalled = () => true;
    let managedAsked = 0;
    client._managedLaunch = () => { managedAsked++; return undefined; };
    registerLspServers({ plang: { command: process.execPath, args: [script], extensionToLanguage: { '.pl': 'plang' } } });
    assert.equal(await client.ensureServer('plang', dir), true);
    assert.equal(managedAsked, 0, 'managed lookup is only a fallback');
  });

  it('with neither a PATH binary nor a managed install it is not-installed', async () => {
    client = new LSPClient();
    client._isBinaryInstalled = () => false;
    client._managedLaunch = () => undefined;
    const seen: unknown[] = [];
    client.onNotInstalled((e) => seen.push(e));
    assert.equal(await client.ensureServer('mlang', dir), false);
    assert.equal(seen.length, 1);
  });
});
