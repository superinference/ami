/** Keep-alive and liveness timers, driven with mocked clocks and stub sockets. */
import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { McpClient } from '../src/mcp/client';

type Internals = {
  _state: string; transport: string; ws: unknown; sseUrl: string | null; httpStreamClosed: boolean;
  httpStreamReq: { destroy: () => void } | null; httpStreamLastDataActivity: number;
  startWsKeepalive(): void; stopWsKeepalive(): void; startHttpKeepalive(): void;
  stopHttpKeepalive(): void; resetHttpStreamLiveness(): void; scheduleHttpStreamReconnect(): void; ping(): Promise<void>;
  postServerResponse(id: number, payload: unknown): void; buildStreamHeaders(accept: string): Promise<Record<string, string>>;
};
const make = (options: Record<string, unknown> = {}) => new McpClient({ command: '', ...options } as never) as unknown as Internals;
const REMOTE = process.env.AMI_REMOTE;
afterEach(() => { mock.timers.reset(); mock.restoreAll(); if (REMOTE === undefined) delete process.env.AMI_REMOTE; else process.env.AMI_REMOTE = REMOTE; });

describe('socket keep-alive', () => {
  it('pings only an open socket and drops it when the ping fails', async () => {
    delete process.env.AMI_REMOTE;
    mock.timers.enable({ apis: ['setInterval'] });
    const client = make();
    let pings = 0;
    client.ping = async () => { pings++; throw new Error('no pong'); };
    client.startWsKeepalive();
    mock.timers.tick(10 * 60_000);
    assert.equal(pings, 0, 'not ready yet');
    client._state = 'ready';
    client.ws = { readyState: 1, close: () => { throw new Error('already gone'); } };
    mock.timers.tick(10 * 60_000);
    await new Promise<void>((r) => setImmediate(r));
    assert.ok(pings >= 1);
    assert.equal(client.ws, null);
    client.stopWsKeepalive();
  });
});

describe('stream keep-alive and liveness', () => {
  it('stays quiet until the transport is a ready HTTP stream', () => {
    delete process.env.AMI_REMOTE;
    mock.timers.enable({ apis: ['setInterval'] });
    const client = make({ httpStreamKeepaliveInterval: 1000 });
    let pings = 0;
    client.ping = async () => { pings++; };
    client.startHttpKeepalive();
    mock.timers.tick(5000);
    assert.equal(pings, 0);
    client._state = 'ready';
    client.transport = 'http';
    (client as unknown as { httpGetStream: { prepareForNewSession: () => void } }).httpGetStream.prepareForNewSession();
    client.httpStreamLastDataActivity = 0;
    mock.timers.tick(1000);
    assert.equal(pings, 1);
    client.stopHttpKeepalive();
  });

  it('reconnects even when the silent request cannot be destroyed', () => {
    mock.timers.enable({ apis: ['setTimeout'] });
    const client = make({ httpStreamLivenessTimeout: 1000 });
    const stream = (client as unknown as { httpGetStream: { scheduleHttpStreamReconnect: () => void } }).httpGetStream;
    let reconnects = 0;
    mock.method(stream, 'scheduleHttpStreamReconnect', () => { reconnects++; });
    client.httpStreamReq = { destroy: () => { throw new Error('gone'); } };
    client.resetHttpStreamLiveness();
    mock.timers.tick(1000);
    assert.equal(reconnects, 1);
  });
});

describe('posting a reply over TLS', () => {
  it('swallows a refused loopback connection', async () => {
    const client = make({ requestTimeout: 2000 });
    client.sseUrl = 'https://127.0.0.1:1/mcp';
    let built = 0;
    client.buildStreamHeaders = async () => { built++; return {}; };
    assert.doesNotThrow(() => client.postServerResponse(1, { result: {} }));
    await new Promise<void>((r) => setImmediate(r));
    assert.equal(built, 1);
  });
});
