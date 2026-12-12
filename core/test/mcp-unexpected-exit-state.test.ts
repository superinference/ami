/**
 * A stdio MCP server whose process exits on its own (crash or clean exit) is a
 * connection change: the manager must emit `server-state-changed` so the engine's
 * connection notice reports the drop. Before this, only `server-close` fired and a
 * dead server stayed silent for the rest of the session.
 */
import { describe, it, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { McpManager } from '../src/mcp/manager';
import { createMcpConnectionNoticeBuffer } from '../src/mcp/connection-notice';

after(() => { setTimeout(() => process.exit(0), 200).unref(); });

/** A minimal stdio MCP server that exits with `code` shortly after it is listed. */
function exitingServerArgs(code: number): string[] {
  const script = `
    const rl = require('readline').createInterface({ input: process.stdin });
    const send = (o) => process.stdout.write(JSON.stringify(o) + '\\n');
    rl.on('line', (line) => {
      let msg; try { msg = JSON.parse(line); } catch { return; }
      if (msg.method === 'initialize') {
        send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2024-11-05',
          serverInfo: { name: 'srv', version: '1.0' }, capabilities: { tools: {} } } });
      } else if (msg.method === 'tools/list') {
        send({ jsonrpc: '2.0', id: msg.id, result: { tools: [] } });
        setTimeout(() => process.exit(${code}), 200);
      } else if (msg.id !== undefined) {
        send({ jsonrpc: '2.0', id: msg.id, result: {} });
      }
    });
  `;
  return ['-e', script];
}

function waitFor(cond: () => boolean, ms = 5000): Promise<void> {
  const end = Date.now() + ms;
  return new Promise((resolve, reject) => {
    const tick = () => (cond() ? resolve() : Date.now() > end ? reject(new Error('timed out')) : setTimeout(tick, 20));
    tick();
  });
}

describe('McpManager: a stdio server that exits on its own', () => {
  let mgr: McpManager;
  afterEach(() => { mgr?.disconnectAll(); });

  for (const [code, state] of [[3, 'error'], [0, 'stopped']] as const) {
    it(`reports exit code ${code} as a drop to '${state}'`, async () => {
      mgr = new McpManager();
      const states: string[] = [];
      mgr.on('server-state-changed', (_n: string, s: string) => { states.push(s); });
      const notices = createMcpConnectionNoticeBuffer(mgr);
      mgr.addServer('srv', { command: process.execPath, args: exitingServerArgs(code) });
      await mgr.ensureConnected('srv');
      await waitFor(() => states.includes(state));
      assert.equal(states[states.length - 1], state);
      const drained = notices.drain();
      assert.ok(drained.some((n) => n.server === 'srv' && n.state === 'lost'), 'the connection notice reports the drop');
    });
  }

  it('does not report a drop when the server is stopped on purpose', async () => {
    mgr = new McpManager();
    const states: string[] = [];
    mgr.addServer('srv', { command: process.execPath, args: exitingServerArgs(0) });
    await mgr.ensureConnected('srv');
    mgr.on('server-state-changed', (_n: string, s: string) => { states.push(s); });
    await mgr.stopServer('srv');
    await new Promise((r) => setTimeout(r, 500));
    assert.deepEqual(states, ['stopped'], 'only the stop itself, no extra drop from the close');
  });
});
