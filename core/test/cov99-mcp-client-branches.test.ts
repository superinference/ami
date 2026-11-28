/**
 * McpClient branches driven over the in-memory linked transport: no subprocess and
 * no socket is involved.
 */
import { describe, it, afterEach, after } from 'node:test';
import assert from 'node:assert/strict';
import { McpClient } from '../src/mcp/client';
import { createLinkedTransportPair, type InProcessTransport } from '../src/mcp/in-process-transport';

after(() => { setTimeout(() => process.exit(0), 200); });
const live: McpClient[] = [];
afterEach(() => { while (live.length) live.pop()!.disconnect(); });

type Frame = { id?: number; method?: string; result?: unknown; error?: { code: number; message: string } };

async function connect(extra: Record<string, unknown> = {}, instructions: unknown = 'read me') {
  const [clientSide, serverSide] = createLinkedTransportPair();
  const received: Frame[] = [];
  const waiters: Array<() => void> = [];
  serverSide.onmessage = (raw) => {
    const frame = raw as Frame;
    received.push(frame);
    if (frame.method === 'initialize') void serverSide.send({ jsonrpc: '2.0', id: frame.id, result: { capabilities: {}, instructions } });
    for (const w of waiters.splice(0)) w();
  };
  await serverSide.start();
  const client = new McpClient({ command: "", requestTimeout: 5000, ...extra } as never);
  Object.assign(client, extra);
  client.on('error', () => {});
  live.push(client);
  await client.connectInProcess(clientSide);
  const reply = async (id: number): Promise<Frame> => {
    for (;;) {
      const found = received.find((f) => f.id === id && !f.method);
      if (found) return found;
      await new Promise<void>((r) => waiters.push(r));
    }
  };
  const push = (message: Record<string, unknown>) => serverSide.send({ jsonrpc: '2.0', ...message });
  return { client, clientSide, received, reply, push };
}

describe('handshake metadata', () => {
  it('keeps only textual instructions and ignores a second connect', async () => {
    const { client, clientSide } = await connect();
    assert.equal(client.instructions, 'read me');
    await client.connectInProcess(clientSide);
    await client.connectWebSocket('ws://unused.example.test');
    assert.equal(client.state, 'ready');
    const other = await connect({}, 42);
    assert.equal(other.client.instructions, null);
  });
});

describe('server-initiated requests', () => {
  it('declines an elicitation that has no parameters and no handler', async () => {
    const { push, reply } = await connect();
    await push({ id: 900, method: 'elicitation/create' });
    assert.deepEqual((await reply(900)).result, { action: 'decline' });
  });

  it('hands an empty sampling request to the handler and reports a non-Error failure', async () => {
    let seen: unknown;
    const { push, reply } = await connect({ onSampling: async (params: unknown) => { seen = params; throw 'model offline'; } });
    await push({ id: 901, method: 'sampling/createMessage' });
    const frame = await reply(901);
    assert.deepEqual(seen, {});
    assert.deepEqual(frame.error, { code: -32603, message: 'sampling failed' });
  });

  it('cancels pending prompts when the client disconnects', async () => {
    let signal: AbortSignal | undefined;
    let started!: () => void;
    const running = new Promise<void>((r) => { started = r; });
    const { client, push } = await connect({
      onSampling: (_p: unknown, s: AbortSignal) => { signal = s; started(); return new Promise(() => {}); },
    });
    await push({ id: 902, method: 'sampling/createMessage', params: {} });
    await running;
    client.disconnect();
    assert.equal(signal?.aborted, true);
  });
});

describe('URL elicitations raised by a tool', () => {
  type Internals = { resolveUrlElicitations(e: unknown[], s?: AbortSignal): Promise<{ content: Array<{ text: string }> } | undefined> };
  const prompt = [{ message: 'sign in', url: 'https://login.example.test', elicitationId: 'e1' }];

  it('describes a dismissal and a refusal differently', async () => {
    for (const [action, verb] of [['decline', 'declined'], ['cancel', 'cancelled']] as const) {
      const { client } = await connect({ onElicitation: async () => ({ action }) });
      const result = await (client as unknown as Internals).resolveUrlElicitations(prompt);
      assert.match(result!.content[0].text, new RegExp(verb));
    }
    const accepted = await connect({ onElicitation: async () => ({ action: 'accept' }) });
    assert.equal(await (accepted.client as unknown as Internals).resolveUrlElicitations(prompt), undefined);
  });

  it('stops for an already aborted call', async () => {
    const { client } = await connect({ onElicitation: async () => ({ action: 'accept' }) });
    await assert.rejects((client as unknown as Internals).resolveUrlElicitations(prompt, AbortSignal.abort()), /aborted/);
  });
});

describe('transport plumbing', () => {
  it('decodes binary socket frames and keeps a partial line buffered', async () => {
    const { client } = await connect();
    const seen: string[] = [];
    client.on('tools-changed', () => seen.push('tools'));
    const inner = client as unknown as { handleWsMessage(d: unknown): void; buffer: string; processBuffer(): void; routeMessage(m: unknown): void; sseUrl: string | null; postServerResponse(id: number, p: unknown): void };
    const routed: unknown[] = [];
    inner.routeMessage = (m) => routed.push(m);
    inner.handleWsMessage(Buffer.from('{"jsonrpc":"2.0","method":"x"}'));
    assert.equal(routed.length, 1);
    inner.buffer = '{"jsonrpc":"2.0","method":"y"}\n{"partial"';
    inner.processBuffer();
    assert.equal(inner.buffer, '{"partial"');
    inner.sseUrl = null;
    assert.doesNotThrow(() => inner.postServerResponse(1, { result: {} }));
  });

  it('signs out completely through the auth provider', async () => {
    const scopes: string[] = [];
    const { client } = await connect({ oauth: { revoke: async () => {}, invalidateCredentials: async (s: string) => { scopes.push(s); } } });
    await client.revokeAuth();
    assert.ok(scopes.includes('all'));
  });
});
