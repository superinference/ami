import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

import { LSPClient } from '../src/lsp/client';
import { DEFAULT_LSP_SERVERS, resolveLanguageForExtension } from '../src/lsp/config';
import { resolveNativeTypescriptLaunch } from '../src/lsp/native-typescript';

// Regression: in a TypeScript 7 workspace (no lib/tsserver.js) the built-in
// `typescript-language-server` exited during initialize ("provides no tsserver.js"),
// so LSP never worked out of the box. TS 7 serves LSP natively via `tsc --lsp --stdio`.

const tmps: string[] = [];
after(() => { for (const t of tmps) fs.rmSync(t, { recursive: true, force: true }); });

function workspace(opts: { tsserver: boolean; native: boolean }): string {
  const ws = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-ts7-'));
  tmps.push(ws);
  const ts = path.join(ws, 'node_modules', 'typescript');
  fs.mkdirSync(path.join(ts, 'lib'), { recursive: true });
  fs.writeFileSync(path.join(ts, 'package.json'), '{"name":"typescript","version":"7.0.2"}');
  if (opts.tsserver) fs.writeFileSync(path.join(ts, 'lib', 'tsserver.js'), '');
  if (opts.native) {
    const lib = path.join(ws, 'node_modules', '@typescript', `typescript-${process.platform}-${process.arch}`, 'lib');
    fs.mkdirSync(lib, { recursive: true });
    fs.writeFileSync(path.join(lib, 'tsc'), FAKE_NATIVE_TSC, { mode: 0o755 });
  }
  return ws;
}

// Speaks LSP only when launched as `--lsp --stdio` (like the real native binary).
const FAKE_NATIVE_TSC = `#!/usr/bin/env node
if (!process.argv.includes('--lsp') || !process.argv.includes('--stdio')) process.exit(2);
let buf = Buffer.alloc(0);
const send = (m) => { const b = JSON.stringify(m); process.stdout.write('Content-Length: ' + Buffer.byteLength(b) + '\\r\\n\\r\\n' + b); };
process.stdin.on('data', (c) => {
  buf = Buffer.concat([buf, c]);
  for (;;) {
    const he = buf.indexOf('\\r\\n\\r\\n'); if (he === -1) return;
    const len = Number(/Content-Length:\\s*(\\d+)/i.exec(buf.subarray(0, he).toString())[1]);
    if (buf.length < he + 4 + len) return;
    const msg = JSON.parse(buf.subarray(he + 4, he + 4 + len).toString()); buf = buf.subarray(he + 4 + len);
    if (msg.method === 'initialize') send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: {} } });
    if (msg.method === 'shutdown') send({ jsonrpc: '2.0', id: msg.id, result: null });
    if (msg.method === 'exit') process.exit(0);
  }
});
`;

describe('resolveNativeTypescriptLaunch', () => {
  it('returns the native binary with --lsp --stdio for a TS7 workspace (searches parent dirs)', { skip: process.platform === 'win32' && 'the fake server is a POSIX script' }, () => {
    const ws = workspace({ tsserver: false, native: true });
    const sub = path.join(ws, 'a', 'b'); fs.mkdirSync(sub, { recursive: true });
    const r = resolveNativeTypescriptLaunch(sub);
    assert.ok(r);
    assert.ok(r!.command.includes(`typescript-${process.platform}-${process.arch}`));
    assert.deepEqual(r!.args, ['--lsp', '--stdio']);
  });
  it('defers to typescript-language-server when tsserver.js exists', () => {
    assert.equal(resolveNativeTypescriptLaunch(workspace({ tsserver: true, native: true })), null);
  });
  it('returns null when TS7 has no native binary or no typescript is installed', () => {
    assert.equal(resolveNativeTypescriptLaunch(workspace({ tsserver: false, native: false })), null);
    const empty = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-nots-')); tmps.push(empty);
    assert.equal(resolveNativeTypescriptLaunch(empty, { exists: () => false, platform: 'linux', arch: 'x64', globalModuleDirs: () => [] }), null);
  });
  it('uses tsc.exe on win32', () => {
    const r = resolveNativeTypescriptLaunch('/w', {
      exists: (p) => p.endsWith('package.json') || p.endsWith('tsc.exe'), platform: 'win32', arch: 'x64', globalModuleDirs: () => [],
    });
    assert.ok(r!.command.endsWith('tsc.exe'));
  });
});

describe('typescript LSP in a TS7 workspace (real spawn)', () => {
  it('initializes the native server instead of failing', { skip: process.platform === 'win32' && 'the fake server is a POSIX script' }, async () => {
    const ws = workspace({ tsserver: false, native: true });
    const client = new LSPClient();
    try {
      assert.equal(await client.ensureServer('typescript', ws), true);
    } finally { client.shutdown(); }
  });
});

describe('built-in language coverage', () => {
  it('maps common source extensions to a server', () => {
    const exts = ['.ts', '.py', '.go', '.rs', '.c', '.cpp', '.h', '.java', '.kt', '.cs', '.rb', '.php',
      '.swift', '.dart', '.lua', '.zig', '.ex', '.hs', '.ml', '.sh', '.yaml', '.json', '.html', '.css', '.toml', '.tf', '.md'];
    for (const e of exts) assert.ok(resolveLanguageForExtension(e), `no server for ${e}`);
    assert.equal(typeof DEFAULT_LSP_SERVERS.typescript.resolveLaunch, 'function');
  });
});
