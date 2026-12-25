import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

import { fileEditTool } from '../src/tools/file-edit';
import { getLSPClient, peekLSPClient } from '../src/lsp/client';
import { registerLspServers, resetLspServers } from '../src/lsp/config';

/**
 * Test-isolation gate: a non-detached file_edit starts a real language server
 * through the LSP client singleton. That child keeps the test process alive
 * until the client is stopped, so a file that edits without calling
 * `peekLSPClient()?.shutdown()` in `after()` never exits on its own.
 *
 * The fake server below answers `initialize`/`shutdown` but ignores both the
 * `exit` notification and stdin EOF, so only the client's kill stops it. The
 * gate asserts that `shutdown()` leaves no live server process behind.
 */

const FAKE_SERVER = `
const fs = require('fs');
fs.writeFileSync(process.argv[2], String(process.pid));
let buf = Buffer.alloc(0);
function send(msg) {
  const body = Buffer.from(JSON.stringify(msg));
  process.stdout.write('Content-Length: ' + body.length + '\\r\\n\\r\\n');
  process.stdout.write(body);
}
process.stdin.on('data', (chunk) => {
  buf = Buffer.concat([buf, chunk]);
  for (;;) {
    const sep = buf.indexOf('\\r\\n\\r\\n');
    if (sep < 0) return;
    const len = Number(/Content-Length: (\\d+)/i.exec(buf.slice(0, sep).toString())[1]);
    if (buf.length < sep + 4 + len) return;
    const msg = JSON.parse(buf.slice(sep + 4, sep + 4 + len).toString());
    buf = buf.slice(sep + 4 + len);
    if (msg.method === 'initialize') send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: {} } });
    else if (msg.method === 'shutdown') send({ jsonrpc: '2.0', id: msg.id, result: null });
  }
});
process.stdin.on('end', () => {});
setInterval(() => {}, 1000);
`;

let dir: string;
let pidFile: string;

function alive(pid: number): boolean {
  try { process.kill(pid, 0); return true; } catch { return false; }
}

async function waitFor(pred: () => boolean, ms = 10_000): Promise<boolean> {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (pred()) return true;
    await new Promise((r) => setTimeout(r, 20));
  }
  return pred();
}

before(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-edit-iso-'));
  pidFile = path.join(dir, 'server.pid');
  const script = path.join(dir, 'fake-server.cjs');
  fs.writeFileSync(script, FAKE_SERVER);
  registerLspServers({
    isolang: { command: process.execPath, args: [script, pidFile], extensionToLanguage: { '.iso': 'isolang' } },
  });
});

after(() => {
  peekLSPClient()?.shutdown();
  resetLspServers();
  fs.rmSync(dir, { recursive: true, force: true });
});

describe('LSP test isolation: file_edit-started servers stop on shutdown()', () => {
  it('a non-detached file_edit starts a server, and shutdown() kills it', async () => {
    const client = getLSPClient();
    client._isBinaryInstalled = () => true;
    const target = path.join(dir, 'a.iso');
    const res = await fileEditTool.execute(
      { file_path: target, content: 'hello\n' },
      { cwd: dir, abortSignal: new AbortController().signal, detachedMode: false },
    );
    assert.ok(!res.isError, res.output);

    assert.ok(await waitFor(() => fs.existsSync(pidFile) && client.isConnected()), 'file_edit must start the server');
    const pid = Number(fs.readFileSync(pidFile, 'utf8'));
    assert.ok(alive(pid));

    client.shutdown();
    assert.equal(client.isConnected(), false);
    assert.ok(await waitFor(() => !alive(pid)), `server ${pid} must be stopped by shutdown()`);
  });
});
