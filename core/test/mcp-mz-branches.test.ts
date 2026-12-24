import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { readMcpServerMap } from '../src/mcp/manager-mcp-read-server-map';

function hooks() {
  const fatal: string[] = [];
  return { fatal, h: { clearFileError: () => {}, recordFatalError: (d: { message: string }) => fatal.push(d.message), log: () => {} } };
}

describe('readMcpServerMap read failures', () => {
  it('names EACCES with a permissions hint', (t) => {
    if (process.getuid?.() === 0) return t.skip('root can read any file');
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-mcp-'));
    const f = path.join(tmp, 'mcp.json');
    try {
      fs.writeFileSync(f, '{}');
      fs.chmodSync(f, 0o000);
      const { fatal, h } = hooks();
      assert.equal(readMcpServerMap(f, h), null);
      assert.match(fatal[0], /\(EACCES\).*file permissions/);
    } finally {
      fs.chmodSync(f, 0o600);
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
  it('names EISDIR with a directory hint', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-mcp-'));
    try {
      const { fatal, h } = hooks();
      assert.equal(readMcpServerMap(tmp, h), null);
      assert.match(fatal[0], /\(EISDIR\).*A directory exists/);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
  it('reports a JSON syntax error', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-mcp-'));
    const f = path.join(tmp, 'mcp.json');
    try {
      fs.writeFileSync(f, '{"a":,}');
      const { fatal, h } = hooks();
      assert.equal(readMcpServerMap(f, h), null);
      assert.match(fatal[0], /Failed to parse MCP config .* as JSON: .+\. Check/);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

describe('followMcpTask edge arms', async () => {
  const { followMcpTask, extractCreatedTask } = await import('../src/mcp/client-task-follow');

  it('ignores a non-object task handle', () => {
    assert.equal(extractCreatedTask({ task: 'x' }), undefined);
    assert.equal(extractCreatedTask({ task: null }), undefined);
  });

  it('rejects at once when already aborted, and cancels', async () => {
    const calls: string[] = [];
    const ac = new AbortController();
    ac.abort();
    await assert.rejects(
      followMcpTask({ taskId: 't', status: 'working', pollInterval: Number.NaN }, {
        request: async (m) => { calls.push(m); throw new Error('cancel down'); },
        signal: ac.signal,
      }),
      /aborted/,
    );
    assert.deepEqual(calls, ['tasks/cancel']);
  });

  it('a failed task without a message names only the status', async () => {
    await assert.rejects(
      followMcpTask({ taskId: 't', status: 'failed' }, { request: async () => ({}) }),
      { message: 'MCP task t failed' },
    );
  });

  it('cancels when tasks/result fails after an abort', async () => {
    const calls: string[] = [];
    const ac = new AbortController();
    await assert.rejects(
      followMcpTask({ taskId: 't', status: 'completed' }, {
        signal: ac.signal,
        request: async (m) => {
          calls.push(m);
          if (m === 'tasks/result') { ac.abort(); throw new Error('result broke'); }
          return {};
        },
      }),
      /result broke/,
    );
    assert.deepEqual(calls, ['tasks/result', 'tasks/cancel']);
  });

  it('a tasks/result failure without abort does not cancel', async () => {
    const calls: string[] = [];
    await assert.rejects(
      followMcpTask({ taskId: 't', status: 'completed' }, {
        request: async (m) => { calls.push(m); throw new Error('nope'); },
      }),
      /nope/,
    );
    assert.deepEqual(calls, ['tasks/result']);
  });
});

describe('MCP request helpers', async () => {
  const http = await import('http');
  const { formatMcpRequestTimeoutMessage, postMcpHttpServerResponse } = await import('../src/mcp/mcp-client-request-helpers');

  it('names an unknown server and tool on a tools/call timeout', () => {
    assert.equal(formatMcpRequestTimeoutMessage('tools/call', {}, 500, undefined), 'MCP server "unknown" tool "unknown" timed out after 1s');
  });

  it('destroys a POST that times out', async () => {
    let closed!: () => void;
    const gone = new Promise<void>((r) => { closed = r; });
    const server = http.createServer((req) => { req.on('close', closed); /* never answer */ });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const { port } = server.address() as { port: number };
    try {
      postMcpHttpServerResponse(`http://127.0.0.1:${port}/mcp`, 1, { result: {} }, 50, async () => ({}));
      await gone;
    } finally {
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
    }
  });
});

describe('connectMcpViaSse edge arms', async () => {
  const http = await import('http');
  const { connectMcpViaSse } = await import('../src/mcp/mcp-client-connect-sse');
  const mkHost = (state = 'idle') => {
    const seen: { states: string[]; init: unknown[] } = { states: [], init: [] };
    const host = {
      getState: () => state as never,
      setState: (s: string) => { seen.states.push(s); },
      getConnectTimeout: () => 2000,
      getRequestTimeout: () => 2000,
      getHeaders: () => ({}),
      buildClientCapabilities: () => ({}),
      classifyError: () => ({}) as never,
      emit: () => true,
      onInitializeSuccess: (r: unknown) => { seen.init.push(r); },
    };
    return { host, seen };
  };

  it('resolves at once when already ready', async () => {
    const { host, seen } = mkHost('ready');
    await connectMcpViaSse('http://127.0.0.1:1/never', host);
    assert.deepEqual(seen.states, []);
  });

  it('treats a response without a result as an empty init', async () => {
    const server = http.createServer((_q, s) => { s.end('{"jsonrpc":"2.0","id":1}'); });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const { port } = server.address() as { port: number };
    try {
      const { host, seen } = mkHost();
      await connectMcpViaSse(`http://127.0.0.1:${port}/sse`, host);
      assert.deepEqual(seen.init, [{}]);
      assert.deepEqual(seen.states, ['connecting', 'ready']);
    } finally {
      await new Promise((r) => server.close(r));
    }
  });
});

describe('buildMcpConfigDiagnostics ordering', async () => {
  const { buildMcpConfigDiagnostics } = await import('../src/mcp/manager-mcp-build-config-diagnostics');
  it('sorts nameless file errors before named server errors', () => {
    const out = buildMcpConfigDiagnostics({
      fileErrors: [{ path: '/a.json', message: 'bad a', severity: 'fatal' }, { path: '/b.json', message: 'bad b', severity: 'fatal' }],
      validationErrors: [['zeta', 'z bad'], ['alpha', 'a bad']],
      validationSources: new Map(),
      serverSources: new Map([['alpha', '/c.json']]),
      configWarnings: [],
      suppressedDuplicates: [],
    });
    assert.deepEqual(out.map((d) => d.serverName ?? d.path), ['/a.json', '/b.json', 'alpha', 'zeta']);
    assert.equal(out[2].path, '/c.json');
  });
});

describe('McpHttpGetStream SSE framing', async () => {
  const { McpHttpGetStream } = await import('../src/mcp/mcp-client-http-get-stream');
  const mk = () => {
    const routed: unknown[] = [];
    const events: unknown[][] = [];
    const s = new McpHttpGetStream({
      getTransport: () => 'http' as never,
      getSseUrl: () => null,
      getClientState: () => 'idle' as never,
      getLivenessTimeoutMs: () => 1000,
      buildStreamHeaders: async () => ({}),
      routeMessage: (m) => { routed.push(m); },
      emit: (...a: unknown[]) => { events.push(a); return true; },
      onInboundDataActivity: () => {},
    });
    return { s, routed, events };
  };

  it('joins a CRLF split across two chunks', () => {
    const { s, routed } = mk();
    s.processHttpStreamBuffer('data: {"a":1}\r');
    assert.equal(routed.length, 0);
    s.processHttpStreamBuffer('\n\r\n');
    assert.deepEqual(routed, [{ a: 1 }]);
  });

  it('reads an id without a space and drops a duplicate', () => {
    const { s, routed, events } = mk();
    s.processHttpStreamBuffer('id:7\ndata:{"b":2}\n\nid:7\ndata:{"b":2}\n\n');
    assert.deepEqual(routed, [{ b: 2 }]);
    assert.equal(s.lastEventSequenceNum, 7);
    assert.deepEqual(events, [['http-stream-duplicate', 7]]);
  });

  it('prunes old sequence numbers past the cap', () => {
    const { s, events } = mk();
    let buf = '';
    for (let i = 1; i <= 1002; i++) buf += `id: ${i}\n\n`;
    s.processHttpStreamBuffer(buf);
    assert.equal(s.lastEventSequenceNum, 1002);
    // An id far below the prune threshold is no longer remembered.
    s.processHttpStreamBuffer('id: 1\n\n');
    assert.deepEqual(events, []);
    // A recent one still is.
    s.processHttpStreamBuffer('id: 1000\n\n');
    assert.deepEqual(events, [['http-stream-duplicate', 1000]]);
  });
});

describe('MCP inbound requests without params', async () => {
  const { handleMcpServerElicitation, handleMcpServerSampling } = await import('../src/mcp/client-mcp-server-inbound-requests');
  const mkHost = (over: Record<string, unknown>) => {
    const replies: unknown[] = [];
    return {
      replies,
      host: {
        registerInboundAbort: () => {},
        deleteInboundAbort: () => {},
        respondToServerRequest: (_id: number, p: unknown) => { replies.push(p); },
        ...over,
      },
    };
  };
  it('elicitation with no params gets an empty request', async () => {
    let seen: unknown;
    const { host, replies } = mkHost({ onElicitation: async (r: { message: string }) => { seen = r.message; return { action: 'accept' }; } });
    await handleMcpServerElicitation(host as never, { jsonrpc: '2.0', method: 'elicitation/create', id: 3 } as never);
    assert.equal(seen, '');
    assert.deepEqual(replies, [{ result: { action: 'accept' } }]);
  });
  it('sampling with no params and a non-Error rejection reports a generic error', async () => {
    let seen: unknown;
    const { host, replies } = mkHost({ onSampling: async (p: unknown) => { seen = p; throw 'boom'; } });
    await handleMcpServerSampling(host as never, { jsonrpc: '2.0', method: 'sampling/createMessage', id: 4 } as never);
    assert.deepEqual(seen, {});
    assert.deepEqual(replies, [{ error: { code: -32603, message: 'sampling failed' } }]);
  });
});

describe('MCP transport error paths', async () => {
  const { postMcpHttpServerResponse } = await import('../src/mcp/mcp-client-request-helpers');
  const { McpHttpGetStream } = await import('../src/mcp/mcp-client-http-get-stream');
  it('swallows a header build failure and a refused POST', async () => {
    postMcpHttpServerResponse('http://127.0.0.1:1/mcp', 1, { result: {} }, 500, async () => { throw new Error('no headers'); });
    postMcpHttpServerResponse('http://127.0.0.1:1/mcp', 2, { result: {} }, 500, async () => ({}));
    await new Promise((r) => setTimeout(r, 100));
  });
  it('opens over TLS and stays idle after a refused connection', async () => {
    const s = new McpHttpGetStream({
      getTransport: () => 'http' as never,
      getSseUrl: () => 'https://127.0.0.1:1/mcp',
      getClientState: () => 'idle' as never,
      getLivenessTimeoutMs: () => 1000,
      buildStreamHeaders: async () => ({}),
      routeMessage: () => {},
      emit: () => true,
      onInboundDataActivity: () => {},
    });
    await s.open();
    assert.ok(s.activeRequest);
    await new Promise((r) => setTimeout(r, 100));
    assert.equal(s.activeRequest, null);
    assert.equal(s.reconnectAttemptCount, 0);
  });
});

describe('MCP config small arms', async () => {
  const { expandMcpServerConfigEnv } = await import('../src/mcp/manager-mcp-expand-config-env');
  const { buildMcpOAuthProvider } = await import('../src/mcp/manager-mcp-build-oauth-provider');
  it('injects plugin vars for an explicit stdio transport', () => {
    const out = expandMcpServerConfigEnv({ name: 'p', transport: 'stdio', command: 'x', pluginRoot: '/pr' } as never);
    assert.equal(out.env?.CLAUDE_PLUGIN_ROOT, '/pr');
  });
  it('does not inject plugin vars for a remote transport', () => {
    const out = expandMcpServerConfigEnv({ name: 'p', transport: 'http', url: 'http://h', pluginRoot: '/pr' } as never);
    assert.equal(out.env?.CLAUDE_PLUGIN_ROOT, undefined);
  });
  it('no OAuth provider for an sse/http server without a url', () => {
    const base = { name: 'n', tokenFilePath: '/x', fetchImpl: fetch, replaceOAuthAbort: () => {}, onOAuthLog: () => {}, onAuthorizationUrl: () => {}, oauthAuthorizer: async () => ({}) } as never as Record<string, unknown>;
    assert.equal(buildMcpOAuthProvider({ ...base, config: { name: 'n', transport: 'sse', oauth: {} } } as never), undefined);
    assert.equal(buildMcpOAuthProvider({ ...base, config: { name: 'n', transport: 'stdio', url: 'http://h', oauth: {} } } as never), undefined);
  });
});
