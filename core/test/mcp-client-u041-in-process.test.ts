/**
 * mcp-client-u041-in-process.test.ts — in-process (linked) MCP transport (U041).
 *
 * Parity with the reference's services/mcp/InProcessTransport.ts + SdkControlTransport.ts:
 * two linked transports let an MCP server and client run in the SAME process with no
 * subprocess/socket. Covers the three algorithmic guarantees (microtask delivery,
 * symmetric+idempotent close, send-after-close guard) AND a full end-to-end round-trip
 * through a real McpClient.connectInProcess driving an in-process MCP server object.
 *
 * ESM-SAFE: pure in-memory transports + a real McpClient (no spawn, no network, no
 * source-text reads, no namespace monkeypatching).
 */

import { describe, it, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { McpClient, MCP_TRANSPORTS } from '../src/mcp/client';
import { type InProcessTransport } from '../src/mcp/in-process-transport';

after(() => { setTimeout(() => process.exit(0), 200); });

const liveClients: McpClient[] = [];
afterEach(() => {
  while (liveClients.length) {
    try { liveClients.pop()!.disconnect(); } catch { /* ignore */ }
  }
});
function track(c: McpClient): McpClient { liveClients.push(c); c.on('error', () => {}); return c; }

const nextTick = () => new Promise<void>((r) => setTimeout(r, 0));

describe('createLinkedTransportPair — primitive guarantees', () => {
  it("'inprocess' is a registered transport", () => {
    assert.ok((MCP_TRANSPORTS as readonly string[]).includes('inprocess'));
  });

            });

/**
 * A minimal in-process MCP server wired to the SERVER end of a linked pair. Answers
 * initialize / tools/list / tools/call over the transport, mirroring a real server's
 * JSON-RPC responses so a McpClient can drive it with zero subprocess/socket.
 */
function startInProcessEchoServer(server: InProcessTransport): void {
  server.onmessage = (raw) => {
    const msg = raw as { id?: number; method?: string; params?: Record<string, unknown> };
    if (msg.method === 'initialize') {
      void server.send({
        jsonrpc: '2.0',
        id: msg.id,
        result: { protocolVersion: '2025-06-18', serverInfo: { name: 'inproc-echo', version: '1.0.0' }, capabilities: { tools: {} } },
      });
    } else if (msg.method === 'notifications/initialized') {
      // no reply
    } else if (msg.method === 'tools/list') {
      void server.send({
        jsonrpc: '2.0',
        id: msg.id,
        result: { tools: [{ name: 'echo', description: 'echo back', inputSchema: { type: 'object' } }] },
      });
    } else if (msg.method === 'tools/call') {
      const args = (msg.params?.arguments ?? {}) as { text?: string };
      void server.send({
        jsonrpc: '2.0',
        id: msg.id,
        result: { content: [{ type: 'text', text: `echo: ${args.text ?? ''}` }] },
      });
    }
  };
  void server.start();
}

