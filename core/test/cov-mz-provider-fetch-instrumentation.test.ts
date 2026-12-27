// Fetch instrumentation edges: request-id reuse, tracing that must not perturb
// a response or mask an error, and the dump-write serializer after a failure.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  buildRequestIdHeader,
  requestIdHooks,
  resolveClientRequestId,
  serializedDumpWrite,
  withRequestIdDebugTrace,
} from '../src/provider-fetch-instrumentation';

describe('client request id', () => {
  it('reuses a caller header, skips an empty one, and mints only where accepted', () => {
    const orig = requestIdHooks.generate;
    requestIdHooks.generate = () => 'minted';
    try {
      assert.equal(resolveClientRequestId({ extraHeaders: { 'X-SuperInference-Request-Id': 'given' } }, 'openai'), 'given');
      assert.equal(resolveClientRequestId({ extraHeaders: { 'x-superinference-request-id': '', other: 'v' } }, 'openai'), 'minted');
      assert.equal(resolveClientRequestId({ extraHeaders: { other: 'v' } }, 'amazon-bedrock'), undefined);
      assert.deepEqual(buildRequestIdHeader({ other: 'v' }), { 'x-superinference-request-id': 'minted' });
      assert.deepEqual(buildRequestIdHeader({ 'X-SUPERINFERENCE-REQUEST-ID': 'k' }), {});
      assert.deepEqual(buildRequestIdHeader(undefined, false), {});
    } finally {
      requestIdHooks.generate = orig;
    }
  });
});

describe('withRequestIdDebugTrace', () => {
  it('returns the response even when reading it for the trace throws', async () => {
    const res = { get status(): number { throw new Error('no status'); }, ok: true };
    const f = withRequestIdDebugTrace((async () => res) as never, 'test');
    assert.equal(await f('http://127.0.0.1/v1/x'), res);
  });

  it('rethrows the transport error even when describing it throws', async () => {
    const err = new Error('x');
    Object.defineProperty(err, 'message', { get() { throw new Error('unreadable'); } });
    const f = withRequestIdDebugTrace((async () => { throw err; }) as never, 'test');
    await assert.rejects(() => f('http://127.0.0.1/v1/x'), (e) => e === err);
  });

  it('rethrows a non-Error rejection', async () => {
    const f = withRequestIdDebugTrace((async () => { throw 'boom'; }) as never, 'test');
    await assert.rejects(() => f({ url: 'not a url' } as never), (e) => e === 'boom');
  });
});

describe('serializedDumpWrite', () => {
  it('a failed job rejects to its caller and does not block the next one', async () => {
    const order: string[] = [];
    const a = serializedDumpWrite('/zeta/file', async () => { order.push('a'); throw new Error('fail'); });
    const b = serializedDumpWrite('/zeta/file', async () => { order.push('b'); });
    await assert.rejects(a, /fail/);
    await b;
    assert.deepEqual(order, ['a', 'b']);
  });
});
