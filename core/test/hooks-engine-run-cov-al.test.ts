import { test } from 'node:test';
import assert from 'node:assert/strict';
import { runEngineHookForManager } from '../src/hooks-hook-manager-engine-http-run.ts';
import type { HookManagerEngineHttpRunHost } from '../src/hooks-hook-manager-engine-http-run.ts';

type Ev = Record<string, unknown>;
function host(events: Ev[] | (() => AsyncIterable<Ev>)): HookManagerEngineHttpRunHost {
  return {
    _engineFactory: (() => ({
      submit: typeof events === 'function' ? events : async function* () { for (const e of events) yield e; },
      shutdown: () => {},
    })) as never,
    _providerConfig: { model: 'm' }, _cwd: '/tmp', _hookEnginePermissionMode: 'ask', _engineHookDepth: 0,
    _httpHookPolicy: {}, _validateUrlSafety: (async () => ({ resolvedIP: '127.0.0.1' })) as never,
    _proxiedHookFetch: undefined, resolveHookTranscriptPath: () => undefined, emitHookError: () => {}, emit: () => true,
  };
}
const run = (h: HookManagerEngineHttpRunHost, signal?: AbortSignal, timeoutSec?: number) =>
  runEngineHookForManager(h, 'prompt', 'check', 'Event data', undefined, timeoutSec, 30_000, '{}', signal);

test('an error event without text uses the generic engine error', async () => {
  const r = await run(host([{ type: 'error' }]));
  assert.deepEqual(r, { output: '', error: 'hook engine error' });
});

test('a failed verdict without a reason uses the default wording', async () => {
  const r = await run(host([{ type: 'text_delta', text: '{"ok": false}' }]));
  assert.equal(r.output, 'DENY:Prompt hook condition was not met: condition not met');
});

test('events after an abort are ignored and the run reports cancelled', async () => {
  const ac = new AbortController();
  const r = await run(host(async function* () { ac.abort(); yield { type: 'text_delta', text: '{"ok":true}' }; }), ac.signal);
  assert.equal(r.output, '');
  assert.equal(r.error, 'cancelled');
});

test('a hook that outlives its timeout reports timed out', async () => {
  const r = await run(host(async function* () {
    await new Promise((res) => setTimeout(res, 1_200));
    yield { type: 'text_delta', text: 'late' };
  }), undefined, 1);
  assert.equal(r.error, 'timed out');
});

import * as http from 'node:http';
import { runHttpHookForManager } from '../src/hooks-hook-manager-engine-http-run.ts';

test('http hook: a throwing URL-safety check propagates', async () => {
  const h = host([]);
  h._validateUrlSafety = (async () => { throw new Error('dns down'); }) as never;
  await assert.rejects(runHttpHookForManager(h, { type: 'http', url: 'http://127.0.0.1:9/x' } as never, '{}'), /dns down/);
});

test('http hook: cancelled and timed-out requests name the cause', async () => {
  const srv = http.createServer(() => { /* never answers */ });
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
  const port = (srv.address() as { port: number }).port;
  try {
    const url = `http://127.0.0.1:${port}/h`;
    const ac = new AbortController();
    const p = runHttpHookForManager(host([]), { type: 'http', url, onFailure: 'block' } as never, '{}', ac.signal);
    setTimeout(() => ac.abort(), 50);
    assert.equal(await p, 'DENY:HTTP hook failed: request cancelled');
    const t = await runHttpHookForManager(host([]), { type: 'http', url, onFailure: 'block', timeout: 1 } as never, '{}');
    assert.match(String(t), /timed out after 1000ms/);
  } finally {
    srv.closeAllConnections();
    srv.close();
  }
});
