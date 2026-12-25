/**
 * HTTP hook response-stream failure and the pre-aborted raceAbort path. The
 * server is a loopback one on port 0 that cuts the connection mid-body.
 */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { runHttpHookForManager } from '../src/hooks-hook-manager-engine-http-run.ts';
import type { HookManagerEngineHttpRunHost } from '../src/hooks-hook-manager-engine-http-run.ts';
import { raceAbort } from '../src/hooks-event-concurrency-limiter.ts';

const host = (): HookManagerEngineHttpRunHost => ({
  _engineFactory: undefined as never,
  _providerConfig: { model: 'm' }, _cwd: '/', _hookEnginePermissionMode: 'ask', _engineHookDepth: 0,
  _httpHookPolicy: {}, _validateUrlSafety: (async () => ({ resolvedIP: '127.0.0.1' })) as never,
  _proxiedHookFetch: undefined, resolveHookTranscriptPath: () => undefined, emitHookError: () => {}, emit: () => true,
} as never);

test('a response cut off mid-body fails the hook', async () => {
  const srv = http.createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.write('{"partial"');
    setTimeout(() => res.socket?.destroy(), 20);
  });
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
  const port = (srv.address() as { port: number }).port;
  try {
    const out = await runHttpHookForManager(host(), { type: 'http', url: `http://127.0.0.1:${port}/h`, onFailure: 'block' } as never, '{}');
    assert.match(String(out), /^DENY:HTTP hook failed: /);
  } finally {
    srv.closeAllConnections();
    srv.close();
  }
});

test('raceAbort with an already-aborted signal rejects and swallows the late failure', async () => {
  const ac = new AbortController();
  ac.abort();
  let fail!: (e: Error) => void;
  const work = new Promise<never>((_r, rej) => { fail = rej; });
  await assert.rejects(raceAbort(work, ac.signal), /aborted/);
  fail(new Error('late'));
  await new Promise((r) => setImmediate(r));
});
