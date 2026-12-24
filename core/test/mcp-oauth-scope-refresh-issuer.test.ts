import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { McpOAuthSession, assertIssuerMatch } from '../src/mcp/oauth';
import { extractOAuthErrorBody } from '../src/mcp/oauth-auth-server-metadata';
import type { FetchLike } from '../src/mcp/oauth';

type Route = { ok?: boolean; status?: number; body: unknown } | ((init?: { body?: string }) => { ok?: boolean; status?: number; body: unknown });
function fakeFetch(routes: Record<string, Route>): { fn: FetchLike; calls: Array<{ url: string; init?: { body?: string } }> } {
  const calls: Array<{ url: string; init?: { body?: string } }> = [];
  const fn: FetchLike = async (url, init) => {
    calls.push({ url, init });
    const route = routes[url];
    if (!route) return { ok: false, status: 404, json: async () => ({}) };
    const r = typeof route === 'function' ? route(init) : route;
    return { ok: r.ok ?? true, status: r.status ?? 200, json: async () => r.body };
  };
  return { fn, calls };
}

const SERVER = 'https://rs.example/mcp';
const PRM_URL = 'https://rs.example/.well-known/oauth-protected-resource/mcp';
const PINNED = 'https://as.example/pinned-meta.json';
const AS_META = { issuer: 'x', authorization_endpoint: 'https://as.example/authorize', token_endpoint: 'https://as.example/token', scopes_supported: ['a', 'b', 'c'] };

describe('MCP OAuth: the scope to request', () => {
  it('uses the scope named in the 401 challenge over the resource and auth-server scopes', async () => {
    const { fn } = fakeFetch({
      [PRM_URL]: { body: { resource: SERVER, authorization_servers: ['https://as.example'], scopes_supported: ['prm:all'] } },
      [PINNED]: { body: AS_META },
      'https://as.example/token': { body: { access_token: 'AT', token_type: 'Bearer', expires_in: 3600 } },
    });
    let authUrl = '';
    const session = new McpOAuthSession({
      serverUrl: SERVER, fetchImpl: fn, redirectUri: 'http://127.0.0.1:9/cb', clientId: 'cid', authServerMetadataUrl: PINNED,
      authorize: async ({ authorizationUrl }) => { authUrl = authorizationUrl; return { code: 'c' }; }, now: () => 1000,
    });
    assert.equal(await session.onUnauthorized(`Bearer resource_metadata="${PRM_URL}", scope="mcp:read offline_access"`), true);
    assert.equal(new URL(authUrl).searchParams.get('scope'), 'mcp:read offline_access');
  });

  it('without a challenge scope, prefers the resource scopes over the auth-server list', async () => {
    const { fn } = fakeFetch({
      [PRM_URL]: { body: { resource: SERVER, authorization_servers: ['https://as.example'], scopes_supported: ['prm:all'] } },
      [PINNED]: { body: AS_META },
      'https://as.example/token': { body: { access_token: 'AT', token_type: 'Bearer', expires_in: 3600 } },
    });
    let authUrl = '';
    const session = new McpOAuthSession({
      serverUrl: SERVER, fetchImpl: fn, redirectUri: 'http://127.0.0.1:9/cb', clientId: 'cid', authServerMetadataUrl: PINNED,
      authorize: async ({ authorizationUrl }) => { authUrl = authorizationUrl; return { code: 'c' }; }, now: () => 1000,
    });
    await session.onUnauthorized(`Bearer resource_metadata="${PRM_URL}"`);
    assert.equal(new URL(authUrl).searchParams.get('scope'), 'prm:all');
  });
});

describe('MCP OAuth: refresh that rejects the scope', () => {
  it('retries the refresh once without scope instead of forcing a new login', async () => {
    let t = 0;
    const { fn, calls } = fakeFetch({
      [PRM_URL]: { body: { resource: SERVER, authorization_servers: ['https://as.example'] } },
      [PINNED]: { body: AS_META },
      'https://as.example/token': (init) => {
        const form = new URLSearchParams(init?.body ?? '');
        if (form.get('grant_type') === 'authorization_code') return { body: { access_token: 'AT1', token_type: 'Bearer', refresh_token: 'RT', expires_in: 100 } };
        if (form.has('scope')) return { ok: false, status: 400, body: { code: 'invalid_scope', error_description: 'scope not allowed on refresh' } };
        return { body: { access_token: 'AT2', token_type: 'Bearer', refresh_token: 'RT', expires_in: 100 } };
      },
    });
    const session = new McpOAuthSession({
      serverUrl: SERVER, fetchImpl: fn, redirectUri: 'r', clientId: 'cid', scope: 'read', authServerMetadataUrl: PINNED,
      authorize: async () => ({ code: 'c' }), now: () => t, retry: { retries: 0 },
    } as never);
    await session.onUnauthorized(`Bearer resource_metadata="${PRM_URL}"`);
    t = 200_000;
    assert.equal(await session.authorizationHeader(), 'Bearer AT2');
    const refreshes = calls.filter((c) => c.url === 'https://as.example/token').map((c) => new URLSearchParams(c.init!.body)).filter((f) => f.get('grant_type') === 'refresh_token');
    assert.deepEqual(refreshes.map((f) => f.get('scope')), ['read', null]);
  });

  it('reads the error code from a non-standard `code` field', () => {
    assert.equal(extractOAuthErrorBody({ code: 'invalid_scope' }).code, 'invalid_scope');
    assert.equal(extractOAuthErrorBody({ error: 'invalid_grant', code: 'other' }).code, 'invalid_grant');
  });
});

describe('MCP OAuth: multi-tenant issuer', () => {
  it('accepts an Entra {tenantid} issuer for a tenant-specific issuer URL', () => {
    assert.doesNotThrow(() => assertIssuerMatch('https://login.microsoftonline.com/{tenantid}/v2.0', 'https://login.microsoftonline.com/72f988bf-86f1-41af-91ab-2d7cd011db47/v2.0'));
  });
  it('still rejects a different host or path', () => {
    assert.throws(() => assertIssuerMatch('https://login.microsoftonline.com/{tenantid}/v2.0', 'https://evil.example/72f988bf/v2.0'), /issuer mismatch/);
    assert.throws(() => assertIssuerMatch('https://login.microsoftonline.com/{tenantid}/v2.0', 'https://login.microsoftonline.com/a/b/v2.0'), /issuer mismatch/);
    assert.throws(() => assertIssuerMatch('https://as.example', 'https://other.example'), /issuer mismatch/);
  });
});
