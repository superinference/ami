import { test } from 'node:test';
import assert from 'node:assert/strict';
import { runHttpHookViaProxyForManager } from '../src/hooks-hook-manager-http-proxy-run.ts';
import { combineHookAbort } from '../src/hooks-event-concurrency-limiter.ts';

const fail = () => 'FAIL';
const failWith = (d: string) => `FAIL:${d}`;
const host = (f?: unknown) => ({ _proxiedHookFetch: f } as never);
const cfg = { type: 'http', url: 'http://127.0.0.1:9/h' } as never;

test('failure detail: timeout, cancel, non-Error and empty message', async () => {
  const t = combineHookAbort(undefined, 1);
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(await runHttpHookViaProxyForManager(host(async () => { throw new Error('x'); }), cfg, '{}', {}, t, 1, fail, failWith), 'FAIL:timed out after 1ms');
  const ac = new AbortController(); ac.abort();
  const a = combineHookAbort(ac.signal, 10_000);
  assert.equal(await runHttpHookViaProxyForManager(host(async () => { throw new Error('x'); }), cfg, '{}', {}, a, 10_000, fail, failWith), 'FAIL:request cancelled');
  const n = combineHookAbort(undefined, 10_000);
  assert.equal(await runHttpHookViaProxyForManager(host(async () => { throw 'str'; }), cfg, '{}', {}, n, 10_000, fail, failWith), 'FAIL:transport error');
  const e = combineHookAbort(undefined, 10_000);
  assert.equal(await runHttpHookViaProxyForManager(host(async () => { throw new Error(''); }), cfg, '{}', {}, e, 10_000, fail, failWith), 'FAIL:transport error');
});

test('non-2xx and 2xx responses', async () => {
  const r1 = combineHookAbort(undefined, 10_000);
  assert.equal(await runHttpHookViaProxyForManager(host(async () => new Response('no', { status: 500 })), cfg, '{}', {}, r1, 10_000, fail, failWith), 'FAIL');
  const r2 = combineHookAbort(undefined, 10_000);
  assert.equal(await runHttpHookViaProxyForManager(host(async () => new Response('ok', { status: 200 })), cfg, '{}', {}, r2, 10_000, fail, failWith), 'ok');
});

test('without an injected fetch, the provider proxy wrapper is used', async () => {
  const r = combineHookAbort(undefined, 2_000);
  const out = await runHttpHookViaProxyForManager(host(undefined), cfg, '{}', {}, r, 2_000, fail, failWith);
  assert.match(out, /^FAIL/);
});
