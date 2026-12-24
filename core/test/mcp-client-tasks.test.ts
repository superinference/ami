/**
 * mcp-client-tasks.test.ts — McpClient follows a task-augmented tools/call.
 *
 * An in-process MCP server answers tools/call with a task handle; the client must
 * poll tasks/get until terminal, fetch tasks/result, and return it as the tool
 * result. Aborting the call sends tasks/cancel. Servers that answer inline are
 * unaffected.
 */

import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import { McpClient } from '../src/mcp/client';
import type { InProcessTransport } from '../src/mcp/in-process-transport';
import { extractCreatedTask, followMcpTask } from '../src/mcp/client-task-follow';

after(() => { setTimeout(() => process.exit(0), 200); });

function linkedPair(): [InProcessTransport, InProcessTransport] {
  const make = (): InProcessTransport & { peer?: InProcessTransport; _closed: boolean } => ({
    _closed: false,
    get closed() { return this._closed; },
    async start() {},
    async send(m: unknown) { const p = this.peer!; queueMicrotask(() => p.onmessage?.(m)); },
    async close() { this._closed = true; },
  });
  const a = make(); const b = make();
  a.peer = b; b.peer = a;
  return [a, b];
}

type Msg = { id?: number; method?: string; params?: Record<string, unknown> };

function startServer(server: InProcessTransport, opts: { completeAfter: number; inline?: boolean }) {
  const seen: Msg[] = [];
  let polls = 0;
  const reply = (id: number | undefined, result: unknown) => void server.send({ jsonrpc: '2.0', id, result });
  server.onmessage = (raw) => {
    const msg = raw as Msg;
    seen.push(msg);
    switch (msg.method) {
      case 'initialize':
        reply(msg.id, { protocolVersion: '2025-11-25', serverInfo: { name: 'tasks', version: '1' }, capabilities: { tools: {}, tasks: {} } });
        break;
      case 'tools/call':
        if (opts.inline) reply(msg.id, { content: [{ type: 'text', text: 'INLINE' }] });
        else reply(msg.id, { task: { taskId: 't-1', status: 'working', pollInterval: 10, ttl: 60_000 } });
        break;
      case 'tasks/get':
        polls++;
        reply(msg.id, { taskId: 't-1', status: polls >= opts.completeAfter ? 'completed' : 'working', statusMessage: `poll ${polls}`, pollInterval: 10 });
        break;
      case 'tasks/result':
        reply(msg.id, { content: [{ type: 'text', text: 'DONE' }] });
        break;
      case 'tasks/cancel':
        reply(msg.id, { taskId: 't-1', status: 'cancelled' });
        break;
      default:
        if (msg.id !== undefined) reply(msg.id, {});
    }
  };
  return seen;
}

async function connect(opts: { completeAfter: number; inline?: boolean }) {
  const [clientEnd, serverEnd] = linkedPair();
  const seen = startServer(serverEnd, opts);
  const client = new McpClient({ command: '', args: [] });
  client.on('error', () => {});
  await client.connectInProcess(clientEnd);
  return { client, seen };
}

describe('McpClient task-augmented tools/call', () => {
  it('polls tasks/get until completed and returns tasks/result', async () => {
    const { client, seen } = await connect({ completeAfter: 2 });
    const progress: string[] = [];
    client.on('tool-progress', (p: { message?: string }) => progress.push(String(p.message)));
    const result = await client.callTool('slow', {});
    assert.deepEqual(result, { content: [{ type: 'text', text: 'DONE' }] });
    const methods = seen.map((m) => m.method);
    assert.equal(methods.filter((m) => m === 'tasks/get').length, 2);
    assert.ok(methods.includes('tasks/result'));
    assert.equal(seen.find((m) => m.method === 'tasks/result')!.params!.taskId, 't-1');
    assert.ok(progress.includes('poll 1'));
    client.disconnect();
  });

  it('abort sends tasks/cancel and rejects', async () => {
    const { client, seen } = await connect({ completeAfter: Number.POSITIVE_INFINITY });
    const ac = new AbortController();
    const p = client.callTool('slow', {}, { signal: ac.signal });
    for (let i = 0; i < 400 && !seen.some((m) => m.method === 'tasks/get'); i++) await new Promise((r) => setTimeout(r, 5));
    ac.abort();
    await assert.rejects(p, /aborted/);
    await new Promise((r) => setTimeout(r, 20));
    const cancel = seen.find((m) => m.method === 'tasks/cancel');
    assert.ok(cancel, 'tasks/cancel was sent');
    assert.equal(cancel!.params!.taskId, 't-1');
    client.disconnect();
  });

  it('inline results are returned unchanged', async () => {
    const { client, seen } = await connect({ completeAfter: 1, inline: true });
    assert.deepEqual(await client.callTool('fast', {}), { content: [{ type: 'text', text: 'INLINE' }] });
    assert.ok(!seen.some((m) => m.method?.startsWith('tasks/')));
    client.disconnect();
  });
});

describe('followMcpTask', () => {
  it('extractCreatedTask ignores non-task results', () => {
    assert.equal(extractCreatedTask(null), undefined);
    assert.equal(extractCreatedTask({ content: [], task: { taskId: 'x', status: 'working' } }), undefined);
    assert.equal(extractCreatedTask({ task: { taskId: '', status: 'working' } }), undefined);
    assert.equal(extractCreatedTask({ task: { taskId: 'x', status: 'bogus' } }), undefined);
    assert.equal(extractCreatedTask({ task: { taskId: 'x', status: 'working' } })!.taskId, 'x');
  });

  it('failed task rejects with the status message', async () => {
    await assert.rejects(
      followMcpTask({ taskId: 'x', status: 'working', pollInterval: 10 }, {
        request: async () => ({ taskId: 'x', status: 'failed', statusMessage: 'boom' }),
      }),
      /x failed: boom/,
    );
  });

  it('expired ttl cancels the task', async () => {
    const calls: string[] = [];
    let t = 0;
    await assert.rejects(
      followMcpTask({ taskId: 'x', status: 'working', ttl: 5 }, {
        request: async (m) => { calls.push(m); return {}; },
        now: () => (t += 10),
      }),
      /ttl/,
    );
    assert.deepEqual(calls, ['tasks/cancel']);
  });

  it('malformed tasks/get rejects', async () => {
    await assert.rejects(
      followMcpTask({ taskId: 'x', status: 'working', pollInterval: 10 }, { request: async () => ({}) }),
      /malformed/,
    );
  });
});
