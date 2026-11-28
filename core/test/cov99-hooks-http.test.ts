/**
 * HTTP hook failure paths. Nothing leaves the machine: blocked URLs never open a
 * socket and proxied requests go to an injected fetch or a closed loopback port.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { HookManager } from '../src/hooks';

const PROXY_VARS = ['HTTP_PROXY', 'http_proxy', 'HTTPS_PROXY', 'https_proxy', 'NO_PROXY', 'no_proxy', 'ALL_PROXY', 'all_proxy', 'HOME'];
let saved: Record<string, string | undefined> = {};
let cwd = '';
beforeEach(() => {
  saved = Object.fromEntries(PROXY_VARS.map((k) => [k, process.env[k]]));
  for (const k of PROXY_VARS) delete process.env[k];
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-hooks-http-'));
  process.env.HOME = cwd;
});
afterEach(() => {
  for (const k of PROXY_VARS) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
  fs.rmSync(cwd, { recursive: true, force: true });
});

type Fetch = (url: string, init: { signal: AbortSignal; headers: Record<string, string> }) => Promise<Response>;

function httpHook(config: Record<string, unknown>, fetchImpl?: Fetch) {
  const hm = new HookManager();
  if (fetchImpl) (hm as unknown as { _proxiedHookFetch: Fetch })._proxiedHookFetch = fetchImpl;
  hm.registerConfigEntries([{ event: 'taskCreated', hook: { type: 'http', url: 'http://hooks.example.test/x', ...config } as never }], cwd);
  const errors: unknown[] = [];
  hm.on('hookError', (e) => errors.push(e));
  return { hm, errors, run: () => hm.executeTaskCreated({ taskId: '1', subject: 's' } as never) };
}

describe('HTTP hooks outside the allowlist', () => {
  it('fails open without onFailure:block', async () => {
    const hook = httpHook({});
    hook.hm.setHttpHookPolicy({ allowedHttpHookUrls: ['http://only.example.test/*'] });
    assert.equal(await hook.run(), undefined);
  });
});

describe('proxied HTTP hooks', () => {
  beforeEach(() => { process.env.HTTP_PROXY = 'http://127.0.0.1:1'; });

  it('interpolates only variables allowed by both the hook and the policy', async () => {
    let headers: Record<string, string> = {};
    const hook = httpHook({ headers: { 'X-A': '$HOME', 'X-B': '$HOME' }, allowedEnvVars: ['HOME'] },
      async (_u, init) => { headers = init.headers; return new Response(''); });
    hook.hm.setHttpHookPolicy({});
    await hook.run();
    assert.equal(headers['X-A'], '');
    hook.hm.setHttpHookPolicy({ httpHookAllowedEnvVars: ['HOME'] });
    await hook.run();
    assert.equal(headers['X-A'], cwd);
  });

  it('denies a non-2xx reply only when configured to block', async () => {
    const reply = async () => new Response('no', { status: 500 });
    assert.match(JSON.stringify(await httpHook({ onFailure: 'block' }, reply).run()), /fail-closed/);
    assert.equal(await httpHook({}, reply).run(), undefined);
  });

  it('names a timeout', async () => {
    const stall: Fetch = (_u, init) => new Promise((_r, reject) => {
      const keepAlive = setInterval(() => {}, 1000);
      init.signal.addEventListener('abort', () => { clearInterval(keepAlive); reject(new Error('aborted')); }, { once: true });
    });
    const result = await httpHook({ onFailure: 'block', timeout: 0.05 }, stall).run();
    assert.match(JSON.stringify(result), /timed out after/);
  });

  it('reports a non-Error rejection as a transport error', async () => {
    const hook = httpHook({ onFailure: 'block' }, async () => { throw 'boom'; });
    assert.match(JSON.stringify(await hook.run()), /transport error/);
  });

  it('surfaces a fail-open transport error through the default proxy dispatcher', async () => {
    const hook = httpHook({ timeout: 5 });
    assert.equal(await hook.run(), undefined);
    assert.equal(hook.errors.length, 1);
  });
});
