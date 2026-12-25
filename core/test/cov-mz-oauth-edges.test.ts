import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { retryWithBackoff } from '../src/mcp/oauth-auth-server-metadata';
import { buildMcpOAuthProvider, type BuildMcpOAuthProviderParams } from '../src/mcp/manager-mcp-build-oauth-provider';

describe('retryWithBackoff default sleep', () => {
  it('retries with the built-in timer and returns the eventual value', async () => {
    let n = 0;
    const v = await retryWithBackoff(async () => { if (n++ < 1) throw new Error('flaky'); return 7; }, { retries: 2, baseMs: 1 });
    assert.equal(v, 7);
    assert.equal(n, 2);
  });
});

describe('buildMcpOAuthProvider opt-in gate', () => {
  it('returns undefined for stdio, missing url, or no oauth block', () => {
    const base = { name: 's', tokenFilePath: '/nonexistent/t.json' } as unknown as BuildMcpOAuthProviderParams;
    assert.equal(buildMcpOAuthProvider({ ...base, config: { transport: 'stdio', command: 'x', oauth: {} } } as never), undefined);
    assert.equal(buildMcpOAuthProvider({ ...base, config: { transport: 'http', oauth: {} } } as never), undefined);
    assert.equal(buildMcpOAuthProvider({ ...base, config: { transport: 'http', url: 'https://mcp.example.com' } } as never), undefined);
  });
});
