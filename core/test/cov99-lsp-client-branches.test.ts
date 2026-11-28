/** LSPClient protocol branches over an in-memory connection: no language server runs. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { LSPClient } from '../src/lsp/client';

type Conn = { buffer: Buffer; initialized: boolean; proc: { stdin: { write(s: string): void }; stdout: unknown; exitCode: number | null; signalCode: string | null } };
type Internals = {
  requestHandlers: Map<string, (params: unknown) => unknown>;
  servers: Map<string, Conn>;
  serverStatus: Map<string, Record<string, unknown>>;
  setStatus(language: string, patch: Record<string, unknown>): void;
  handleServerRequest(conn: Conn, message: Record<string, unknown>): void;
  pendingInits: number;
};

const conn = (write: (s: string) => void, over: Partial<Conn['proc']> = {}): Conn =>
  ({ buffer: Buffer.alloc(0), initialized: true, proc: { stdin: { write }, stdout: {}, exitCode: null, signalCode: null, ...over } });
const make = () => { const client = new LSPClient(); return { client, inner: client as unknown as Internals }; };
const settle = () => new Promise<void>((r) => setImmediate(r));

describe('server requests', () => {
  it('answers configuration pulls with one null per item', () => {
    const { inner } = make();
    const handler = inner.requestHandlers.get('workspace/configuration')!;
    assert.deepEqual(handler({ items: [{}, {}] }), [null, null]);
    assert.deepEqual(handler(undefined), []);
  });

  it('turns an empty handler result into null and survives a closed pipe', async () => {
    const { inner } = make();
    const written: string[] = [];
    inner.requestHandlers.set('x/empty', () => undefined);
    inner.handleServerRequest(conn((s) => written.push(s)), { id: 1, method: 'x/empty' });
    await settle();
    assert.match(written[0], /"result":null/);
    assert.doesNotThrow(() => inner.handleServerRequest(conn(() => { throw new Error('EPIPE'); }), { id: 2, method: 'x/unknown' }));
  });
});

describe('status reporting', () => {
  it('starts an unknown server as stopped', () => {
    const { inner } = make();
    inner.setStatus('go', {});
    assert.equal(inner.serverStatus.get('go')?.state, 'stopped');
    assert.equal(inner.serverStatus.get('go')?.restartCount, 0);
  });

  it('distinguishes pending, failed and untouched initialisation', () => {
    const { client, inner } = make();
    assert.deepEqual(client.getInitializationStatus(), { status: 'not-started' });
    inner.pendingInits = 1;
    assert.deepEqual(client.getInitializationStatus(), { status: 'pending' });
    inner.pendingInits = 0;
    inner.setStatus('go', { state: 'error', lastError: 'no binary' });
    assert.deepEqual(client.getInitializationStatus(), { status: 'failed', error: 'no binary' });
  });
});

describe('diagnostic registration', () => {
  it('explains every server that cannot deliver diagnostics', () => {
    const { client, inner } = make();
    inner.setStatus('a', {});
    inner.serverStatus.set('b', { language: 'b' });
    inner.setStatus('c', { state: 'ready' });
    inner.servers.set('c', conn(() => {}, { exitCode: 1 }));
    const report = client.registerDiagnosticHandlers(() => {});
    assert.deepEqual(report.registrationErrors.map((e) => e.serverName).sort(), ['a', 'b', 'c']);
    assert.ok(report.registrationErrors.some((e) => /not readable/.test(e.error)));
  });
});
