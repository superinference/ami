// Diagnostics from a language server that answers `textDocument/diagnostic` (LSP 3.17 pull diagnostics) instead of
// pushing `textDocument/publishDiagnostics`. Found in a recorded demo: with TypeScript 7 installed, AMI launches its
// native server (`tsc --lsp --stdio`), which advertises `diagnosticProvider` and never pushes; hover and definition
// worked, but the diagnostics tool and the post-edit checks always reported a file with a TS2322 error as clean.
import { describe, it, before, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { LSPClient } from '../src/lsp/client';
import { registerLspServers, resetLspServers } from '../src/lsp/config';
import { resetLSPDiagnosticRegistry } from '../src/lsp/diagnostic-registry';

// Modelled on TypeScript 7's server: advertises diagnosticProvider, never pushes, reports from the latest text.
const PULL_SERVER = String.raw`
let buf = Buffer.alloc(0); const docs = new Map();
function send(msg) { const b = JSON.stringify(msg); process.stdout.write('Content-Length: ' + Buffer.byteLength(b) + '\r\n\r\n' + b); }
function handle(msg) {
  const m = msg.method;
  if (m === 'initialize') return send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: { textDocumentSync: 1, diagnosticProvider: { interFileDependencies: true, workspaceDiagnostics: false } } } });
  if (m === 'textDocument/didOpen') { docs.set(msg.params.textDocument.uri, msg.params.textDocument.text); return; }
  if (m === 'textDocument/didChange') { docs.set(msg.params.textDocument.uri, msg.params.contentChanges[0].text); return; }
  if (m === 'textDocument/diagnostic') {
    const text = docs.get(msg.params.textDocument.uri) || '';
    const items = text.includes('ERR') ? [{ message: "Type 'string' is not assignable to type 'number'.", severity: 1, source: 'ts', code: 2322, range: { start: { line: 0, character: 0 }, end: { line: 0, character: 3 } } }] : [];
    return send({ jsonrpc: '2.0', id: msg.id, result: { kind: 'full', items } });
  }
  if (msg.id !== undefined) send({ jsonrpc: '2.0', id: msg.id, result: null });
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

let dir: string;
let client: LSPClient | undefined;

function makeClient(): LSPClient {
  const c = new LSPClient();
  c._isBinaryInstalled = () => true;
  c._sleep = async () => {};
  return c;
}

describe('pull diagnostics', () => {
  before(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-pull-'));
    fs.writeFileSync(path.join(dir, 'pull-server.cjs'), PULL_SERVER);
    registerLspServers({ pulllang: { command: process.execPath, args: [path.join(dir, 'pull-server.cjs')], extensionToLanguage: { '.pull': 'pulllang' } } });
  });
  after(() => {
    resetLspServers();
    fs.rmSync(dir, { recursive: true, force: true });
  });
  afterEach(() => {
    client?.shutdown();
    resetLSPDiagnosticRegistry();
  });

  it('asks a pull-model server for a file’s diagnostics', async () => {
    client = makeClient();
    const f = path.join(dir, 'greet.pull');
    fs.writeFileSync(f, 'ERR const count: number = "three";\n');
    const got = await client.getDiagnostics(f, 3000);
    assert.equal(got?.diagnostics.length, 1);
    assert.match(String(got?.diagnostics[0]?.message), /not assignable/);
    assert.deepEqual(client.getAllDiagnostics().map(d => d.diagnostics.length), [1]);
  });

  it('reports the fixed file as clean after an edit', async () => {
    client = makeClient();
    const f = path.join(dir, 'fixed.pull');
    fs.writeFileSync(f, 'ERR\n');
    assert.equal((await client.getDiagnostics(f, 3000))?.diagnostics.length, 1);
    fs.writeFileSync(f, 'const count: number = 3;\n');
    await client.notifyDidChange(f, 'const count: number = 3;\n', dir);
    assert.equal((await client.getDiagnostics(f, 3000))?.diagnostics.length, 0);
    assert.deepEqual(client.getAllDiagnostics(), []);
  });
});
