/**
 * Branch coverage for small MCP manager helpers: the connect dispatcher (SSE
 * header gate, non-Error transient retry), config-file read diagnostics, server
 * entry loading with a non-Error failure, policy compilation, the needs-auth
 * fingerprint and the GET-stream request handle.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import { connectMcpClientTransport, type ConnectMcpTransportHooks } from '../src/mcp/manager-mcp-connect-transport';
import { readMcpServerMap } from '../src/mcp/manager-mcp-read-server-map';
import { loadMcpServerEntries, type LoadMcpServerEntriesCtx } from '../src/mcp/manager-mcp-load-server-entries';
import { compileMcpPolicy } from '../src/mcp/manager-mcp-policy-compile';
import { needsAuthFingerprint } from '../src/mcp/needs-auth-cache';
import { McpHttpGetStream } from '../src/mcp/mcp-client-http-get-stream';

function hooks(logs: string[], warnings: string[]): ConnectMcpTransportHooks {
  return {
    isHeadersHelperTrusted: () => false,
    log: (m) => logs.push(m),
    logMcpDebug: () => {}, logMcpError: () => {},
    recordConfigWarning: (_n, w) => warnings.push(w),
    recordNeedsAuth: () => {}, clearNeedsAuth: () => {},
    mcpLogOpts: () => undefined,
    secretStore: {} as never,
  };
}

describe('connectMcpClientTransport', () => {
  it('gates an untrusted SSE headers helper and retries a non-Error transient failure', async () => {
    const logs: string[] = [];
    const warnings: string[] = [];
    let n = 0;
    const client = {
      setHeaders: () => {},
      connectSSE: async () => { if (n++ === 0) throw 'ECONNRESET'; },
      listTools: async () => [],
    };
    let listed = false;
    await connectMcpClientTransport('s', client as never, { transport: 'sse', url: 'https://x.example/sse', headersHelper: 'h' } as never, 'sse', hooks(logs, warnings), () => { listed = true; });
    assert.equal(listed, true);
    assert.ok(warnings.some((w) => w.startsWith('headersHelper not resolved')));
    assert.ok(logs.some((l) => /transient connect error .*: ECONNRESET, retrying/.test(l)), logs.join('\n'));
  });
});

describe('readMcpServerMap', () => {
  it('gives the generic hint for a read error that is not EACCES/EISDIR', () => {
    if (process.platform !== 'linux') return;
    const fatal: string[] = [];
    // /proc/self/mem exists but reading it from offset 0 fails with EIO.
    const r = readMcpServerMap('/proc/self/mem', { clearFileError: () => {}, recordFatalError: (d) => fatal.push(d.message), log: () => {} });
    assert.equal(r, null);
    assert.match(fatal[0], /Ensure the path is a readable MCP config file\./);
    assert.ok(fs.existsSync('/proc/self/mem'));
  });
});

describe('loadMcpServerEntries', () => {
  it('reports a non-Error failure as the validation message', () => {
    const errors: string[] = [];
    const ctx = {
      scope: 'user', platform: 'linux', allowManagedServersOnly: false,
      isServerDenied: () => false, isLive: () => false, projectMcpStatus: () => 'approved',
      expandConfig: () => { throw 'bad expand'; },
      recordServerScope: () => {}, recordConfigHash: () => {},
      setValidationError: (_n: string, m: string) => errors.push(m), clearValidationError: () => {},
      setConfigWarnings: () => {}, clearConfigWarnings: () => {}, recordSuppressedDuplicate: () => {},
      addPendingServer: () => {}, addServer: () => {}, log: () => {}, emit: () => true,
    } as unknown as LoadMcpServerEntriesCtx;
    loadMcpServerEntries({ a: { command: 'node' } }, ctx);
    assert.deepEqual(errors, ['bad expand']);
  });
});

describe('compileMcpPolicy', () => {
  it('compiles wildcard names and URLs, plain URLs and tolerates a missing list', () => {
    const p = compileMcpPolicy(['https://*.example.com/*', 'srv-*', 'https://a.example.com/mcp', { serverUrl: 'not a url' } as never]);
    assert.equal(p.urlPatterns.length, 1);
    assert.equal(p.namePatterns.length, 1);
    assert.equal(p.urls.size, 1);
    const empty = compileMcpPolicy(undefined as never);
    assert.equal(empty.names.size, 0);
  });
});

describe('needsAuthFingerprint', () => {
  it('hashes a missing config like an empty one', () => {
    assert.equal(needsAuthFingerprint(null), needsAuthFingerprint({}));
  });
});

describe('McpHttpGetStream.activeRequest', () => {
  it('is null when idle and no override is set', () => {
    const s = new McpHttpGetStream({} as never);
    assert.equal(s.activeRequest, null);
  });
});
