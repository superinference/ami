/**
 * McpOAuthSession edges: the scheduled refresh callback, silent refresh on a
 * 401 without a scheduler, non-Error failures, revocation best-effort paths,
 * a registered client secret, the XAA refresh/cancel paths, and an
 * authorizer whose outcome callback throws.
 *
 * All I/O goes through an injected FetchLike; no network.
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { McpOAuthSession, MCP_ENABLE_XAA_ENV, ID_JAG_TOKEN_TYPE, performCrossAppAccess } from '../src/mcp/oauth';
import type { FetchLike, XaaConfig } from '../src/mcp/oauth';

const serverUrl = 'https://mcp.example.com';
const prmUrl = 'https://mcp.example.com/.well-known/oauth-protected-resource';
const asWellKnown = 'https://as.example.com/.well-known/oauth-authorization-server';
const tokenUrl = 'https://as.example.com/token';

type Route = { ok?: boolean; status?: number; body: unknown } | (() => never);

function routes(extraAs: Record<string, unknown> = {}, token: Route = { body: { access_token: 'at', token_type: 'Bearer', refresh_token: 'rt', expires_in: 3600 } }): Record<string, Route> {
  return {
    [prmUrl]: { body: { resource: serverUrl, authorization_servers: ['https://as.example.com'] } },
    [asWellKnown]: { body: { issuer: 'https://as.example.com', authorization_endpoint: 'https://as.example.com/auth', token_endpoint: tokenUrl, registration_endpoint: 'https://as.example.com/register', ...extraAs } },
    'https://as.example.com/register': { body: { client_id: 'dyn-client' } },
    [tokenUrl]: token,
  };
}

function fetchOf(map: Record<string, Route>, calls: string[] = []): FetchLike {
  return async (url) => {
    calls.push(url);
    const r = map[url];
    if (typeof r === 'function') r();
    if (!r) return { ok: false, status: 404, json: async () => ({}) };
    const rr = r as { ok?: boolean; status?: number; body: unknown };
    return { ok: rr.ok ?? true, status: rr.status ?? 200, json: async () => rr.body };
  };
}

function fakeTimers() {
  const pending: Array<() => void> = [];
  return {
    timers: { setTimer: (fn: () => void) => { pending.push(fn); return pending.length; }, clearTimer: () => {}, now: () => 10_000 },
    async fire() { const fn = pending.shift(); fn?.(); for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r)); },
    count: () => pending.length,
  };
}

const authorize = async ({ state }: { state: string }) => ({ code: 'c', state });

describe('McpOAuthSession refresh paths', () => {
  it('the scheduled callback refreshes and re-arms; a failed refresh does not re-arm from expiry', async () => {
    const ft = fakeTimers();
    let tokenCalls = 0;
    const map = routes();
    const fn: FetchLike = async (url, init) => {
      if (url === tokenUrl) {
        tokenCalls++;
        if (tokenCalls >= 3) throw 'socket closed';
      }
      return fetchOf(map)(url, init);
    };
    const steps: string[] = [];
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fn, redirectUri: 'http://localhost:1/cb', authorize, now: () => 10_000, retry: { retries: 0 }, autoRefresh: true, refreshTimers: ft.timers, onLog: (e) => steps.push(`${e.step}:${e.error ?? ''}`) });
    assert.equal(await s.onUnauthorized(null), true);
    await ft.fire(); // refresh #1 (token call 2) succeeds
    assert.equal(tokenCalls, 2);
    await ft.fire(); // refresh #2 throws a string
    assert.equal(tokenCalls, 3);
    assert.ok(steps.some((x) => x.startsWith('refresh:') && x.includes('socket closed')), steps.join(','));
  });

  it('a 401 with a refresh token refreshes silently when no scheduler exists', async () => {
    const calls: string[] = [];
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(routes(), calls), redirectUri: 'http://localhost:1/cb', authorize, now: () => 10_000 });
    assert.equal(await s.onUnauthorized(null), true);
    assert.equal(await s.onUnauthorized(null), true);
    assert.equal(calls.filter((u) => u === tokenUrl).length, 2);
    assert.equal(calls.filter((u) => u === 'https://as.example.com/auth').length, 0);
  });
});

describe('McpOAuthSession authorization edges', () => {
  it('stores a dynamically registered client secret', async () => {
    const map = routes();
    map['https://as.example.com/register'] = { body: { client_id: 'dyn', client_secret: 'dyn-secret' } };
    let tokenBody = '';
    const base = fetchOf(map);
    const fn: FetchLike = async (url, init) => { if (url === tokenUrl) tokenBody = String((init as { body?: string })?.body ?? '') + JSON.stringify((init as { headers?: unknown })?.headers ?? {}); return base(url, init); };
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fn, redirectUri: 'http://localhost:1/cb', authorize, now: () => 0 });
    assert.equal(await s.onUnauthorized(null), true);
    assert.ok(tokenBody.includes('dyn-secret') || tokenBody.includes('Basic'), tokenBody);
  });

  it('reports a non-Error authorizer failure as a failed flow', async () => {
    const outcomes: unknown[] = [];
    const steps: string[] = [];
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(routes()), redirectUri: 'http://localhost:1/cb', authorize: async () => { throw 'closed'; }, now: () => 0, onLog: (e) => steps.push(`${e.step}:${e.error ?? ''}`) });
    assert.equal(await s.onUnauthorized(null), false);
    assert.ok(steps.includes('authorize:closed'), steps.join(','));
    assert.deepEqual(outcomes, []);
  });

  it('a throwing outcome callback does not turn a stored grant into a failure', async () => {
    const outcomes: Array<{ ok: boolean }> = [];
    const s = new McpOAuthSession({
      serverUrl, fetchImpl: fetchOf(routes()), redirectUri: 'http://localhost:1/cb', now: () => 0,
      authorize: async ({ state }) => ({ code: 'c', state, reportOutcome: (o: { ok: boolean }) => { outcomes.push(o); throw new Error('page gone'); } }),
    });
    assert.equal(await s.onUnauthorized(null), true);
    assert.deepEqual(outcomes.map((o) => o.ok), [true]);
    assert.equal(await s.authorizationHeader(), 'Bearer at');
  });
});

describe('McpOAuthSession revoke best-effort', () => {
  it('skips a missing refresh token and swallows a revocation failure', async () => {
    const calls: string[] = [];
    const map = routes({ revocation_endpoint: 'https://as.example.com/revoke' }, { body: { access_token: 'at', token_type: 'Bearer', expires_in: 3600 } });
    map['https://as.example.com/revoke'] = () => { throw new Error('down'); };
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(map, calls), redirectUri: 'http://localhost:1/cb', authorize, now: () => 0 });
    assert.equal(await s.onUnauthorized(null), true);
    await s.revoke();
    assert.equal(calls.filter((u) => u.endsWith('/revoke')).length, 1);
    assert.equal(await s.authorizationHeader(), null);
  });

  it('clears local state when rediscovery fails before revoking', async () => {
    let fail = false;
    const base = fetchOf(routes());
    const fn: FetchLike = async (url, init) => { if (fail) throw new Error('offline'); return base(url, init); };
    const s1 = new McpOAuthSession({ serverUrl, fetchImpl: fn, redirectUri: 'http://localhost:1/cb', authorize, now: () => 0 });
    assert.equal(await s1.onUnauthorized(null), true);
    // A second session sharing the same store but without discovered metadata.
    const store = (s1 as unknown as { store: unknown }).store;
    const s2 = new McpOAuthSession({ serverUrl, fetchImpl: fn, redirectUri: 'http://localhost:1/cb', authorize, now: () => 0, store } as never);
    fail = true;
    await s2.revoke();
    assert.equal(await s2.authorizationHeader(), null);
  });
});

const XAA: XaaConfig = {
  clientId: 'as-client', clientSecret: 'as-secret', idpClientId: 'idp-client',
  idpIdToken: 'the-id-token', idpTokenEndpoint: 'https://idp.example.com/token',
};

function xaaRoutes(token: Route): Record<string, Route> {
  return {
    [prmUrl]: { body: { resource: serverUrl, authorization_servers: ['https://as.example.com'] } },
    [asWellKnown]: { body: { issuer: 'https://as.example.com', authorization_endpoint: 'https://as.example.com/auth', token_endpoint: tokenUrl } },
    [XAA.idpTokenEndpoint]: { body: { access_token: 'the-jag', issued_token_type: ID_JAG_TOKEN_TYPE } },
    [tokenUrl]: token,
  };
}

describe('McpOAuthSession XAA edges', () => {
  it('arms the scheduler when the XAA grant carries a refresh token', async () => {
    const ft = fakeTimers();
    const s = new McpOAuthSession({
      serverUrl, fetchImpl: fetchOf(xaaRoutes({ body: { access_token: 'x', token_type: 'Bearer', refresh_token: 'r', expires_in: 3600 } })),
      redirectUri: 'http://localhost:1/cb', authorize, xaa: XAA, env: { [MCP_ENABLE_XAA_ENV]: '1' }, now: () => 0, autoRefresh: true, refreshTimers: ft.timers,
    });
    assert.equal(await s.onUnauthorized(null), true);
    assert.equal(ft.count(), 1);
  });

  it('logs a cancelled XAA flow as cancelled and a non-Error failure verbatim', async () => {
    const ac = new AbortController();
    ac.abort();
    const steps: string[] = [];
    const bad = xaaRoutes(() => { throw 'refused'; });
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(bad), redirectUri: 'http://localhost:1/cb', authorize, xaa: XAA, env: { [MCP_ENABLE_XAA_ENV]: '1' }, now: () => 0, signal: ac.signal, onLog: (e) => steps.push(e.step) });
    assert.equal(await s.onUnauthorized(null), false);
    assert.ok(steps.includes('cancelled'), steps.join(','));
    const steps2: string[] = [];
    const s2 = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(bad), redirectUri: 'http://localhost:1/cb', authorize, xaa: XAA, env: { [MCP_ENABLE_XAA_ENV]: '1' }, now: () => 0, onLog: (e) => steps2.push(`${e.step}:${e.error ?? ''}`) });
    assert.equal(await s2.onUnauthorized(null), false);
    assert.ok(steps2.some((x) => x.startsWith('xaa-exchange:') && x.includes('refused')), steps2.join(','));
  });

  it('performCrossAppAccess records a non-Error discovery failure', async () => {
    const map = xaaRoutes({ body: {} });
    map[asWellKnown] = () => { throw 'dns'; };
    await assert.rejects(performCrossAppAccess(fetchOf(map), serverUrl, XAA, 0), /as\.example\.com: .*dns|dns/);
  });
});

import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { FileOAuthTokenStore, registerClient, retryWithBackoff, redactTokenBody } from '../src/mcp/oauth';

describe('McpOAuthSession scheduler wiring on silent paths', () => {
  it('re-arms after a silent 401 refresh and cancels on token invalidation', async () => {
    const ft = fakeTimers();
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(routes()), redirectUri: 'http://localhost:1/cb', authorize, now: () => 10_000, autoRefresh: true, refreshTimers: ft.timers });
    assert.equal(await s.onUnauthorized(null), true);
    assert.equal(await s.onUnauthorized(null), true);
    assert.ok(ft.count() >= 1);
    await s.invalidateCredentials('tokens');
    assert.equal(await s.authorizationHeader(), null);
  });

  it('reports a non-Error authorization-server discovery failure', async () => {
    const map = routes();
    map[asWellKnown] = () => { throw 'dns'; };
    const steps: string[] = [];
    const s = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(map), redirectUri: 'http://localhost:1/cb', authorize, now: () => 0, onLog: (e) => steps.push(`${e.step}:${e.error ?? ''}`) });
    assert.equal(await s.onUnauthorized(null), false);
    assert.ok(steps.some((x) => x.includes('dns')), steps.join(','));
  });
});

describe('FileOAuthTokenStore refresh under the lock', () => {
  it('refreshes over the network when no other process refreshed', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-oauth-'));
    try {
      const file = path.join(dir, 't.json');
      let clock = 10_000;
      const store = new FileOAuthTokenStore(file);
      const calls: string[] = [];
      const s = new McpOAuthSession({ serverUrl, fetchImpl: fetchOf(routes({}, { body: { access_token: 'at', token_type: 'Bearer', refresh_token: 'rt', expires_in: 60 } }), calls), redirectUri: 'http://localhost:1/cb', authorize, now: () => clock, store });
      assert.equal(await s.onUnauthorized(null), true);
      clock += 3_600_000; // the stored token has expired
      assert.equal(await s.authorizationHeader(), 'Bearer at');
      assert.equal(calls.filter((u) => u === tokenUrl).length, 2);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('proceeds without the lock when the lock path cannot be inspected', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-oauth-'));
    try {
      const file = path.join(dir, 't.json');
      fs.symlinkSync(path.join(dir, 'missing'), `${file}.lock`); // mkdir → EEXIST, stat → ENOENT
      const store = new FileOAuthTokenStore(file, { lockRetries: 2, sleep: async () => {} });
      assert.equal(await store.withRefreshLock(async () => 7), 7);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('a lock that cannot be removed does not fail the refresh', async () => {
    if (process.getuid?.() === 0) return; // root ignores directory permissions
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-oauth-'));
    try {
      const file = path.join(dir, 't.json');
      const store = new FileOAuthTokenStore(file, { sleep: async () => {} });
      const v = await store.withRefreshLock(async () => { fs.chmodSync(dir, 0o500); return 'ok'; });
      assert.equal(v, 'ok');
    } finally {
      fs.chmodSync(dir, 0o700);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('oauth helper edges', () => {
  it('registerClient tolerates an unparseable error body', async () => {
    const fn: FetchLike = async () => ({ ok: false, status: 500, json: async () => { throw new Error('not json'); } });
    await assert.rejects(registerClient(fn, 'https://as.example.com/register', ['http://localhost:1/cb']), /registration failed \(500\)/);
  });
  it('retryWithBackoff reports each retry', async () => {
    const seen: number[] = [];
    let n = 0;
    const v = await retryWithBackoff(async () => { if (n++ < 2) throw new Error('x'); return 'done'; }, { retries: 3, baseMs: 0, onRetry: (e) => seen.push(e.attempt) });
    assert.equal(v, 'done');
    assert.deepEqual(seen, [1, 2]);
  });
  it('redactTokenBody renders undefined as empty', () => {
    assert.equal(redactTokenBody(undefined), '');
  });
});
