import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { FileOAuthTokenStore } from '../src/mcp/oauth-mcp-o-auth-session-options';
import { normalizeOAuthUrl, revokeToken, McpOAuthSession } from '../src/mcp/oauth';

let dir = '';
beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-oauth-br-')); });
afterEach(() => { fs.rmSync(dir, { recursive: true, force: true }); });
const tokens = { accessToken: 'a', tokenType: 'Bearer', refreshToken: 'r', expiresAt: Date.now() + 3_600_000 };

describe('file token store', () => {
  it('stays usable in memory when the file cannot be written', () => {
    fs.writeFileSync(path.join(dir, 'blocker'), '');
    const store = new FileOAuthTokenStore(path.join(dir, 'blocker', 'tokens.json'));
    store.set(tokens as never);
    assert.equal(store.get()?.accessToken, 'a');
    assert.doesNotThrow(() => store.clear());
    assert.ok(!store.get());
  });

  it('proceeds without the lock when it cannot be created', async () => {
    const store = new FileOAuthTokenStore(path.join(dir, 'missing-parent', 'tokens.json'));
    assert.equal(await store.withRefreshLock(async () => 7), 7);
  });

  it('backs off with the default sleeper while another holder is fresh', async () => {
    const file = path.join(dir, 't.json');
    fs.mkdirSync(`${file}.lock`);
    const store = new FileOAuthTokenStore(file, { lockRetries: 1 });
    // Nothing else keeps the loop alive, and the sleeper's timer is unref'd.
    const keepAlive = setInterval(() => {}, 1000);
    try { assert.equal(await store.withRefreshLock(async () => 'ran'), 'ran'); } finally { clearInterval(keepAlive); }
    assert.ok(fs.existsSync(`${file}.lock`), "another holder's lock is left alone");
  });
});

describe('URL and revocation helpers', () => {
  it('keeps an explicit port when normalising', () => {
    assert.equal(normalizeOAuthUrl('HTTPS://Host.test:8443/p/'), 'https://host.test:8443/p');
  });

  it('retries revocation with a bearer header and no type hint', async () => {
    const bodies: string[] = [];
    const fetchImpl = (async (_u: string, init: { body: string }) => { bodies.push(String(init.body)); return new Response('', { status: bodies.length === 1 ? 401 : 200 }); }) as never;
    const ok = await revokeToken(fetchImpl, { revocationEndpoint: 'https://auth.example.test/revoke', token: 'tok', clientId: 'c' });
    assert.equal(ok, true);
    assert.equal(bodies[1], 'token=tok');
  });
});

describe('background refresh', () => {
  it('does nothing when there is no way to refresh silently', async () => {
    const store = new FileOAuthTokenStore(path.join(dir, 't.json'));
    const session = new McpOAuthSession({ serverUrl: 'https://mcp.example.test/x', config: {}, store, autoRefresh: true } as never);
    const scheduler = (session as unknown as { refreshScheduler: { refresh: () => Promise<number | undefined> } & Record<string, unknown> }).refreshScheduler;
    const refresh = Object.values(scheduler).find((v) => typeof v === 'function') as () => Promise<number | undefined>;
    assert.equal(await refresh(), undefined);
  });
});
