/**
 * MCP GET-stream: the idle request handle reads as null, and a reconnect whose
 * re-open fails (header build rejects) is swallowed without an unhandled rejection.
 */
import { describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { McpHttpGetStream, type McpHttpGetStreamHost } from '../src/mcp/mcp-client-http-get-stream';

describe('McpHttpGetStream sweep3', () => {
  it('reports no active request when idle', () => {
    const s = new McpHttpGetStream({} as McpHttpGetStreamHost);
    assert.equal(s.activeRequest, null);
    const handle = { destroy: () => {} };
    s.testActiveRequest = handle;
    assert.equal(s.activeRequest, handle);
  });

  it('swallows a failed re-open scheduled after a non-200 response', async () => {
    let gets = 0;
    const server = http.createServer((_req, res) => { gets++; res.writeHead(500); res.end(); });
    await new Promise<void>(r => server.listen(0, '127.0.0.1', () => r()));
    const port = (server.address() as { port: number }).port;
    let builds = 0;
    let secondBuild!: () => void;
    const rebuilt = new Promise<void>(r => { secondBuild = r; });
    const host: McpHttpGetStreamHost = {
      getTransport: () => 'http' as never,
      getSseUrl: () => `http://127.0.0.1:${port}/mcp`,
      getClientState: () => 'ready' as never,
      getLivenessTimeoutMs: () => 60_000,
      buildStreamHeaders: async () => {
        builds++;
        if (builds === 1) return {};
        secondBuild();
        throw new Error('token refresh failed');
      },
      routeMessage: () => {},
      emit: () => true,
      onInboundDataActivity: () => {},
    };
    const unhandled = mock.fn();
    process.on('unhandledRejection', unhandled);
    mock.timers.enable({ apis: ['setTimeout'] });
    try {
      const s = new McpHttpGetStream(host);
      await s.open();
      while (gets === 0 || s.activeRequest !== null) await new Promise(r => setImmediate(r));
      mock.timers.tick(5_000);
      await rebuilt;
      await new Promise(r => setImmediate(r));
      assert.equal(builds, 2);
      assert.equal(gets, 1);
      assert.equal(unhandled.mock.callCount(), 0);
      s.close(() => {});
    } finally {
      mock.timers.reset();
      process.off('unhandledRejection', unhandled);
      server.close();
    }
  });
});
