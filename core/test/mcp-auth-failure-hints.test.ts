/** What the MCP authenticate tool reports for a forced login that fails. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { createMcpAuthTool } from '../src/tools/mcp-auth';
import type { ToolContext } from '../src/types';

function run(manager: Record<string, unknown>, input: Record<string, unknown>) {
  const context = { cwd: process.cwd(), abortSignal: new AbortController().signal, _mcpManager: manager } as unknown as ToolContext;
  return createMcpAuthTool('srv', { transport: 'http', url: 'https://example.invalid' }).execute(input, context);
}

describe('mcp authenticate failures', () => {
  for (const force of [true, false]) {
    for (const [reason, hint] of [
      ['not configured', /Check the server's OAuth configuration in \.ami\/mcp\.json/],
      ['ECONNREFUSED', /connectivity problem/],
      ['401 unauthorized', /Re-authentication is required/],
    ] as const) {
      it(`explains "${reason}" ${force ? 'after discarding the cached credential' : 'on a normal login'}`, async () => {
        const forgotten: string[] = [];
        const r = await run({
          forgetOAuthToken: (name: string) => { forgotten.push(name); return true; },
          reconnect: async () => { throw new Error(reason); },
        }, { force });
        assert.equal(r.isError, true);
        assert.match(r.output, hint);
        assert.equal(r.metadata?.forced, force ? true : undefined);
        assert.deepEqual(forgotten, force ? ['srv'] : []);
      });
    }
  }

  for (const force of [true, false]) {
    it(`keeps the forced marker when the flow hands back a URL (force ${force})`, async () => {
      const r = await run({ startAuth: async () => ({ authUrl: 'https://example.invalid/authorize' }) }, { force });
      assert.equal(r.metadata?.auth_url, 'https://example.invalid/authorize');
      assert.equal(r.metadata?.forced, force ? true : undefined);
    });
  }
});
