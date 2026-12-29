import { describe, it, mock, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { createHash } from 'crypto';

import { createMcpConnectTool, isAuthRequiredError } from '../src/tools/mcp-connect';
import { listMcpResourcesTool, readMcpResourceTool } from '../src/tools/mcp-resources';
import { lspDiagnosticsTool, lspReferencesTool, _lspDiagHooks, type LspDiagClient } from '../src/tools/lsp-diagnostics';
import type { ToolContext } from '../src/types';
import { projectStateDir } from '../src/reference-journal';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function ctx(overrides?: Partial<ToolContext>): ToolContext {
  return {
    cwd: '/tmp',
    abortSignal: new AbortController().signal,
    ...overrides,
  } as ToolContext;
}

/** Build a fake MCP manager whose individual methods can be customised. */
function fakeManager(impl: Record<string, unknown>): ToolContext {
  return ctx({ _mcpManager: impl as unknown as ToolContext['_mcpManager'] });
}

afterEach(() => {
  mock.restoreAll();
});

// ===========================================================================
// mcp-connect.ts
// ===========================================================================

describe('createMcpConnectTool', () => {
  it('normalizes the server name into a safe tool name', () => {
    const tool = createMcpConnectTool('My Server!42', 'desc text');
    // Every non-[A-Za-z0-9_] char becomes `_`.
    assert.equal(tool.name, 'mcp__My_Server_42__connect');
    assert.ok(tool.isReadOnly);
    assert.ok(tool.description.includes('My Server!42'));
    assert.ok(tool.description.includes('desc text'));
  });

  it('errors when the MCP manager is not initialized', async () => {
    const tool = createMcpConnectTool('srv', 'd');
    const res = await tool.execute!({}, ctx({ _mcpManager: undefined }));
    assert.equal(res.isError, true);
    assert.match(res.output, /MCP not initialized/);
  });

  it('connects and lists discovered tool names on success', async () => {
    let connectedWith: string | undefined;
    const tool = createMcpConnectTool('data-svc', 'd');
    const context = fakeManager({
      ensureConnected: async (name: string) => { connectedWith = name; },
      getToolsForServer: () => [{ name: 'alpha' }, { name: 'beta' }],
    });
    const res = await tool.execute!({}, context);
    assert.equal(res.isError, undefined);
    assert.equal(connectedWith, 'data-svc');
    assert.match(res.output, /Connected to MCP server 'data-svc'\. 2 tools available: alpha, beta/);
  });

  it('reports a connection failure from an Error (uses .message)', async () => {
    const tool = createMcpConnectTool('bad', 'd');
    const context = fakeManager({
      ensureConnected: async () => { throw new Error('image pull denied'); },
      getToolsForServer: () => [],
    });
    const res = await tool.execute!({}, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Failed to connect to MCP server 'bad': image pull denied/);
  });

  it('reports a connection failure from a non-Error throw (uses String)', async () => {
    const tool = createMcpConnectTool('bad', 'd');
    const context = fakeManager({
      ensureConnected: async () => { throw 'raw-string-failure'; },
      getToolsForServer: () => [],
    });
    const res = await tool.execute!({}, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Failed to connect to MCP server 'bad': raw-string-failure/);
  });

  it('uses singular wording for a single tool', async () => {
    const tool = createMcpConnectTool('solo', 'd');
    const res = await tool.execute!({}, fakeManager({
      ensureConnected: async () => {},
      getToolsForServer: () => [{ name: 'only' }],
    }));
    assert.match(res.output, /1 tool available: only/);
  });

  it('gives graceful wording when the server exposes zero tools', async () => {
    const tool = createMcpConnectTool('empty-svc', 'd');
    const res = await tool.execute!({}, fakeManager({
      ensureConnected: async () => {},
      getToolsForServer: () => [],
    }));
    assert.equal(res.isError, undefined);
    assert.match(res.output, /connected to MCP server 'empty-svc', but it currently exposes no tools/i);
    assert.equal(res.metadata?.toolCount, 0);
  });

  it('discriminates a needs-authentication failure and points to the auth tool', async () => {
    const tool = createMcpConnectTool('secure-svc', 'd');
    const res = await tool.execute!({}, fakeManager({
      ensureConnected: async () => { throw new Error('request failed: 401 Unauthorized'); },
      getToolsForServer: () => [],
    }));
    assert.equal(res.isError, true);
    assert.equal(res.metadata?.status, 'needs-auth');
    assert.match(res.output, /requires authentication/);
    assert.match(res.output, /mcp__secure-svc__authenticate/);
  });
});

describe('isAuthRequiredError', () => {
  it('detects auth-related failures', () => {
    for (const m of ['401 Unauthorized', 'HTTP 403', 'authentication required', 'WWW-Authenticate: Bearer', 'OAuth consent needed', 'login required']) {
      assert.equal(isAuthRequiredError(m), true, m);
    }
  });
  it('does not misclassify ordinary failures', () => {
    for (const m of ['image pull denied', 'connection refused', 'timeout', 'ENOENT']) {
      assert.equal(isAuthRequiredError(m), false, m);
    }
  });
});

// ===========================================================================
// mcp-resources.ts — listMcpResourcesTool
// ===========================================================================

describe('listMcpResourcesTool', () => {
  it('errors when the MCP manager is not initialized', async () => {
    const res = await listMcpResourcesTool.execute!({}, ctx({ _mcpManager: undefined }));
    assert.equal(res.isError, true);
    assert.match(res.output, /MCP is not initialized/);
  });

  it('reports no resources when the manager returns undefined', async () => {
    const context = fakeManager({ listResources: async () => undefined });
    const res = await listMcpResourcesTool.execute!({}, context);
    assert.equal(res.isError, undefined);
    assert.match(res.output, /No MCP resources available/);
  });

  it('reports no resources when the manager returns an empty array', async () => {
    const context = fakeManager({ listResources: async () => [] });
    const res = await listMcpResourcesTool.execute!({}, context);
    assert.match(res.output, /No MCP resources available/);
  });

  it('formats resources and passes the server filter through', async () => {
    let filter: string | undefined = 'UNSET';
    const context = fakeManager({
      listResources: async (server?: string) => {
        filter = server;
        return [
          { uri: 'file://a.txt', name: 'A', mimeType: 'text/plain' },
          { uri: 'file://b.bin' }, // missing name + mimeType → defaults
        ];
      },
    });
    const res = await listMcpResourcesTool.execute!({ server: 'srv1' }, context);
    assert.equal(filter, 'srv1');
    assert.match(res.output, /file:\/\/a\.txt — A \(text\/plain\)/);
    // Missing name -> '', missing mimeType -> 'unknown'
    assert.match(res.output, /file:\/\/b\.bin —  \(unknown\)/);
  });

  it('defaults the server filter to undefined when omitted', async () => {
    let filter: string | undefined = 'UNSET';
    const context = fakeManager({
      listResources: async (server?: string) => { filter = server; return []; },
    });
    await listMcpResourcesTool.execute!({}, context);
    assert.equal(filter, undefined);
  });

  it('reports an Error from listResources (uses .message)', async () => {
    const context = fakeManager({ listResources: async () => { throw new Error('boom-list'); } });
    const res = await listMcpResourcesTool.execute!({}, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Error listing MCP resources: boom-list/);
  });

  it('reports a non-Error throw from listResources (uses String)', async () => {
    const context = fakeManager({ listResources: async () => { throw 42; } });
    const res = await listMcpResourcesTool.execute!({}, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Error listing MCP resources: 42/);
  });

  it('is read-only and concurrency-safe', () => {
    assert.equal(listMcpResourcesTool.isReadOnly, true);
    assert.equal(listMcpResourcesTool.isConcurrencySafe, true);
  });

  it('rejects an unknown server filter and lists the available servers', async () => {
    const context = fakeManager({
      listServers: () => [{ name: 'alpha' }, { name: 'beta' }],
      listResources: async () => [],
    });
    const res = await listMcpResourcesTool.execute!({ server: 'ghost' }, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Unknown MCP server "ghost"/);
    assert.match(res.output, /Available servers: alpha, beta/);
  });

  it('rejects a known-but-not-connected server filter with its state + the connected servers', async () => {
    const context = fakeManager({
      listServers: () => [{ name: 'alpha', state: 'ready' }, { name: 'beta', state: 'error' }],
      // Would succeed if the pre-flight guard did not short-circuit first.
      listResources: async () => [{ uri: 'res://x', name: 'X', mimeType: 'text/plain', server: 'beta' }],
    });
    const res = await listMcpResourcesTool.execute!({ server: 'beta' }, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /MCP server "beta" is not connected \(state: error\)/);
    assert.match(res.output, /Connected servers: alpha/);
  });

  it('allows a filter for a ready server (state present) and lists its resources', async () => {
    const context = fakeManager({
      listServers: () => [{ name: 'alpha', state: 'ready' }],
      listResources: async () => [{ uri: 'res://1', name: 'One', mimeType: 'text/plain', server: 'alpha' }],
    });
    const res = await listMcpResourcesTool.execute!({ server: 'alpha' }, context);
    assert.equal(res.isError, undefined);
    assert.match(res.output, /res:\/\/1 — One/);
  });

  it('prefixes each resource with its server when listing across all servers', async () => {
    const context = fakeManager({
      listServers: () => [{ name: 'alpha' }, { name: 'beta' }],
      listResources: async () => [
        { uri: 'res://1', name: 'One', mimeType: 'text/plain', server: 'alpha' },
        { uri: 'res://2', title: 'Two', mimeType: 'application/json', server: 'beta' },
      ],
    });
    const res = await listMcpResourcesTool.execute!({}, context);
    assert.match(res.output, /\[alpha\] res:\/\/1 — One \(text\/plain\)/);
    assert.match(res.output, /\[beta\] res:\/\/2 — Two \(application\/json\)/);
    assert.equal(res.metadata?.count, 2);
  });

  it('explains resources vs tools in the empty message', async () => {
    const context = fakeManager({ listResources: async () => [] });
    const res = await listMcpResourcesTool.execute!({}, context);
    assert.match(res.output, /Servers may still provide tools or prompts/);
  });

  it('includes the per-resource description when the server provides one', async () => {
    const context = fakeManager({
      listResources: async () => [
        { uri: 'res://1', name: 'One', mimeType: 'text/plain', description: 'The first resource', server: 'alpha' },
      ],
    });
    const res = await listMcpResourcesTool.execute!({}, context);
    assert.match(res.output, /res:\/\/1 — One \(text\/plain\): The first resource/);
  });

  it('caps an oversized resource listing to disk (maxResultSizeChars parity)', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-mcp-list-'));
    try {
      // Many resources with long URIs so the joined output exceeds the 100k cap.
      const many = Array.from({ length: 4000 }, (_, i) => ({
        uri: `res://${'x'.repeat(40)}/${i}`,
        name: `Resource number ${i}`,
        mimeType: 'text/plain',
      }));
      const context = fakeManager({ listResources: async () => many });
      const res = await listMcpResourcesTool.execute!(
        { server: 'srv' },
        ctx({ cwd: tmp, _mcpManager: (context as ToolContext)._mcpManager }),
      );
      assert.ok(res.output.length <= 100_000, 'listing output should be capped at 100k chars');
      assert.match(res.output, /persisted to/);
      const spillDir = projectStateDir(tmp, 'tool-results');
      assert.ok(fs.readdirSync(spillDir).length >= 1, 'a spill file should exist');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// mcp-resources.ts — readMcpResourceTool
// ===========================================================================

describe('readMcpResourceTool', () => {
  it('errors when the MCP manager is not initialized', async () => {
    const res = await readMcpResourceTool.execute!(
      { server: 's', uri: 'u' },
      ctx({ _mcpManager: undefined }),
    );
    assert.equal(res.isError, true);
    assert.match(res.output, /MCP is not initialized/);
  });

  it('wraps a non-standard string result as a text content entry', async () => {
    let args: unknown[] = [];
    const context = fakeManager({
      readResource: async (...a: unknown[]) => { args = a; return 'plain text body'; },
    });
    const res = await readMcpResourceTool.execute!({ server: 'srvX', uri: 'res://1' }, context);
    assert.deepEqual(args.slice(0, 2), ['srvX', 'res://1']);
    assert.ok((args[2] as { signal?: unknown }).signal instanceof AbortSignal);
    assert.deepEqual(res.metadata?.contents, [{ text: 'plain text body' }]);
    assert.match(res.output, /"text": "plain text body"/);
  });

  it('normalizes the standard { contents } shape and pretty-prints text', async () => {
    const context = fakeManager({
      readResource: async () => ({ contents: [{ uri: 'res://1', mimeType: 'text/plain', text: 'hello' }] }),
    });
    const res = await readMcpResourceTool.execute!({ server: 's', uri: 'u' }, context);
    assert.deepEqual(res.metadata?.contents, [{ uri: 'res://1', mimeType: 'text/plain', text: 'hello' }]);
    assert.match(res.output, /\n  "contents": \[/); // indent-2 pretty JSON
  });

  it('decodes a binary blob to disk and returns blobSavedTo', async () => {
    const payload = Buffer.from('PNGDATA').toString('base64');
    const context = fakeManager({
      readResource: async () => ({ contents: [{ uri: 'res://img', mimeType: 'image/png', blob: payload }] }),
    });
    const res = await readMcpResourceTool.execute!({ server: 's', uri: 'u' }, context);
    const entry = (res.metadata?.contents as Array<{ blobSavedTo?: string }>)[0];
    assert.ok(entry.blobSavedTo && entry.blobSavedTo.endsWith('.png'));
    assert.equal(fs.readFileSync(entry.blobSavedTo!).toString(), 'PNGDATA');
    fs.rmSync(entry.blobSavedTo!, { force: true });
  });

  it('attaches a human-readable saved-to-disk message (with size + source) to a persisted blob', async () => {
    const payload = Buffer.from('PNGDATA').toString('base64');
    const context = fakeManager({
      readResource: async () => ({ contents: [{ uri: 'res://img', mimeType: 'image/png', blob: payload }] }),
    });
    const res = await readMcpResourceTool.execute!({ server: 'myserver', uri: 'res://img' }, context);
    const entry = (res.metadata?.contents as Array<{ blobSavedTo?: string; text?: string }>)[0];
    assert.ok(entry.blobSavedTo, 'blob should still be persisted');
    // Source description + mime + humanized size + the saved path, mirroring
    // Claude's getBinaryBlobSavedMessage.
    assert.match(entry.text ?? '', /^\[Resource from myserver at res:\/\/img\] Binary content \(image\/png, 7 B\) saved to /);
    assert.ok(entry.text?.includes(entry.blobSavedTo!), 'message should name the saved path');
    // The message is surfaced in the model-visible output, not just metadata.
    assert.match(res.output, /Binary content \(image\/png, 7 B\) saved to/);
    fs.rmSync(entry.blobSavedTo!, { force: true });
  });

  it('reports empty content distinctly', async () => {
    const context = fakeManager({ readResource: async () => ({ contents: [] }) });
    const res = await readMcpResourceTool.execute!({ server: 's', uri: 'res://empty' }, context);
    assert.match(res.output, /returned no content/);
  });

  it('spills an oversized string result to disk', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-mcp-read-'));
    try {
      const big = 'x'.repeat(100_001);
      const context = fakeManager({ readResource: async () => big });
      const res = await readMcpResourceTool.execute!(
        { server: 's', uri: 'u' },
        ctx({ cwd: tmp, _mcpManager: (context as ToolContext)._mcpManager }),
      );
      assert.ok(res.output.length < big.length, 'a reference in place of the data');
      assert.match(res.output, /Nothing was cut: all of it is saved at /);
      const spillDir = projectStateDir(tmp, 'tool-results');
      assert.ok(fs.readdirSync(spillDir).length >= 1, 'a spill file should exist');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('reports an Error from readResource (uses .message)', async () => {
    const context = fakeManager({ readResource: async () => { throw new Error('boom-read'); } });
    const res = await readMcpResourceTool.execute!({ server: 's', uri: 'u' }, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Error reading MCP resource: boom-read/);
  });

  it('reports a non-Error throw from readResource (uses String)', async () => {
    const context = fakeManager({ readResource: async () => { throw { code: 'X' }; } });
    const res = await readMcpResourceTool.execute!({ server: 's', uri: 'u' }, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Error reading MCP resource:/);
  });

  it('is read-only and concurrency-safe', () => {
    assert.equal(readMcpResourceTool.isReadOnly, true);
    assert.equal(readMcpResourceTool.isConcurrencySafe, true);
  });

  it('rejects an unknown server with the available-servers affordance', async () => {
    const context = fakeManager({
      listServers: () => [{ name: 'alpha' }],
      readResource: async () => ({ contents: [] }),
    });
    const res = await readMcpResourceTool.execute!({ server: 'ghost', uri: 'u' }, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /Unknown MCP server "ghost".*Available servers: alpha/s);
  });

  it('rejects a known-but-not-connected server with its state + the connected servers', async () => {
    let read = false;
    const context = fakeManager({
      listServers: () => [{ name: 'alpha', state: 'ready' }, { name: 'beta', state: 'connecting' }],
      readResource: async () => { read = true; return 'body'; },
    });
    const res = await readMcpResourceTool.execute!({ server: 'beta', uri: 'u' }, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /MCP server "beta" is not connected \(state: connecting\)/);
    assert.match(res.output, /Connected servers: alpha/);
    // The read must be short-circuited before reaching the transport.
    assert.equal(read, false);
  });

  it('omits the connected-servers hint when no server is ready', async () => {
    const context = fakeManager({
      listServers: () => [{ name: 'beta', state: 'error' }],
      readResource: async () => 'body',
    });
    const res = await readMcpResourceTool.execute!({ server: 'beta', uri: 'u' }, context);
    assert.equal(res.isError, true);
    assert.match(res.output, /MCP server "beta" is not connected \(state: error\)\.$/);
    assert.doesNotMatch(res.output, /Connected servers/);
  });

  it('allows a read when the server is present and ready (state) ', async () => {
    const context = fakeManager({
      listServers: () => [{ name: 'alpha', state: 'ready' }],
      readResource: async () => ({ contents: [{ uri: 'res://1', mimeType: 'text/plain', text: 'hi' }] }),
    });
    const res = await readMcpResourceTool.execute!({ server: 'alpha', uri: 'res://1' }, context);
    assert.equal(res.isError, undefined);
    assert.match(res.output, /hi/);
  });

  it('degrades to a text note when blob persistence fails', async () => {
    const blob = 'QUJD';
    const context = fakeManager({
      readResource: async () => ({ contents: [{ uri: 'res://img', mimeType: 'image/png', blob }] }),
    });
    // Pre-create the deterministic target path as a DIRECTORY so writeFileSync
    // fails (EISDIR) — exercises the catch branch without mocking fs.
    const dir = path.join(os.tmpdir(), 'ami-mcp-resources');
    const name = createHash('sha256').update(blob).digest('hex').slice(0, 16) + '.png';
    const clash = path.join(dir, name);
    fs.mkdirSync(dir, { recursive: true });
    fs.rmSync(clash, { recursive: true, force: true });
    fs.mkdirSync(clash);
    try {
      const res = await readMcpResourceTool.execute!({ server: 's', uri: 'u' }, context);
      const entry = (res.metadata?.contents as Array<{ text?: string; blobSavedTo?: string }>)[0];
      assert.equal(entry.blobSavedTo, undefined);
      assert.match(entry.text ?? '', /could not be saved/);
    } finally {
      fs.rmSync(clash, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// lsp-diagnostics.ts — lspDiagnosticsTool
// ===========================================================================

describe('lspDiagnosticsTool', () => {
  /** A client with no language server running, as on a machine that has none installed. */
  const noServer: LspDiagClient = {
    getDiagnostics: async () => null,
    getAllDiagnostics: () => [],
    isConnected: () => false,
    diagnostics: { hasBaseline: () => false, getNewDiagnostics: async () => [] },
  };

  it('returns a file-specific message when file_path is provided', async () => {
    // A real on-disk .ts file so the pre-flight existence validation passes and
    // the no-server affordance branch is reached.
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lsp-mcpcov-'));
    try {
      const foo = path.join(dir, 'foo.ts');
      fs.writeFileSync(foo, '');
      // No server for the file, whatever language servers this machine has installed.
      mock.method(_lspDiagHooks, 'getLSPClient', () => noServer);
      const res = await lspDiagnosticsTool.execute!({ file_path: foo }, ctx());
      assert.equal(res.isError, undefined);
      // With no running LSP server for the file, the tool reports the absence and
      // points at manual tooling. U052 parity: the message names the file TYPE
      // ("for file type: .ts") the way the reference does, with the path in parentheses.
      assert.match(res.output, new RegExp(`No LSP server available for file type: \\.ts \\(${foo.replace(/[.]/g, '\\.')}\\)\\.`));
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('returns a workspace message when no file_path is provided', async () => {
    mock.method(_lspDiagHooks, 'getLSPClient', () => noServer);
    const res = await lspDiagnosticsTool.execute!({}, ctx());
    assert.equal(res.isError, undefined);
    // With no connected server the tool reports the connection-gated affordance.
    assert.match(res.output, /No LSP server is currently connected/);
  });

  it('falls back gracefully when LSP client acquisition throws (catch branch)', async () => {
    mock.method(_lspDiagHooks, 'getLSPClient', () => { throw new Error('no lsp'); });
    const res = await lspDiagnosticsTool.execute!({ file_path: '/w/foo.ts' }, ctx());
    assert.equal(res.output, 'LSP not available. Run the project linter/compiler manually.');
    assert.equal(res.isError, undefined);
  });

  it('exercises the real (default) getLSPClient hook without throwing', async () => {
    // No mock: drives the default lazy-require implementation.
    const res = await lspDiagnosticsTool.execute!({}, ctx());
    assert.ok(res.output.length > 0);
  });
});

// ===========================================================================
// lsp-diagnostics.ts — lspReferencesTool
// ===========================================================================

describe('lspReferencesTool', () => {
  it('formats found references (results + map branch)', async () => {
    mock.method(_lspDiagHooks, 'findReferences', async () => [
      { name: 'MyClass', kind: 'definition', symbolType: 'class', filePath: '/w/a.ts', line: 10, column: 14, text: 'export class MyClass {}' },
      { name: 'MyClass', kind: 'export', filePath: '/w/b.ts', line: 3, column: 10, text: "export { MyClass } from 'shapes';" },
    ]);
    const res = await lspReferencesTool.execute!({ symbol: 'MyClass' }, ctx());
    assert.equal(res.isError, undefined);
    // Grouped, pluralized format: header with a per-kind tally, per-file grouping, each line's kind and text.
    assert.match(res.output, /Found 2 references to "MyClass" across 2 files \(1 definition, 1 export\):/);
    assert.match(res.output, /\/w\/a\.ts:/);
    assert.match(res.output, /Line 10:14 \(definition, class\): export class MyClass \{\}/);
    // A package specifier: the ESM coverage harness appends .mjs to relative ones, even inside string literals.
    assert.match(res.output, /Line 3:10 \(export\): export \{ MyClass \} from 'shapes';/);
  });

  it('reports no references when the indexer finds nothing', async () => {
    mock.method(_lspDiagHooks, 'findReferences', async () => []);
    const res = await lspReferencesTool.execute!({ symbol: 'nope' }, ctx());
    assert.equal(res.isError, undefined);
    // Actionable no-results message explaining why nothing was found.
    assert.match(res.output, /No references found for "nope"\./);
    assert.match(res.output, /index has not scanned/);
  });

  it('falls back to grep guidance when the indexer throws (catch branch)', async () => {
    mock.method(_lspDiagHooks, 'findReferences', async () => { throw new Error('index boom'); });
    const res = await lspReferencesTool.execute!({ symbol: 'boomSym' }, ctx());
    assert.equal(res.isError, true);
    assert.equal(res.output, 'Error searching for "boomSym". Use grep as fallback.');
  });

  it('exercises the real (default) findReferences hook over a temp workspace', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-lsp-ref-'));
    try {
      fs.writeFileSync(path.join(tmp, 'package.json'), '{}');
      fs.writeFileSync(path.join(tmp, 'x.ts'), 'export function zzUnique() { return 1; }\n');
      // No mock: drives the default path, which waits for the index to be queryable before looking.
      const res = await lspReferencesTool.execute!({ symbol: 'zzUnique' }, ctx({ cwd: tmp }));
      assert.match(res.output, /Found 1 reference to "zzUnique" across 1 file \(1 definition\):\n\nx\.ts:\n {2}Line 1:17 \(definition, function\): export function zzUnique/, res.output);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
