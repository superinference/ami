// Provider transport edges: a rejected prompt-dump write stays contained, and the
// native Anthropic path composes over the bare transport when no header wrapper
// exists (a gateway provider that receives no client request-id).
import { after, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { withPromptDump } from '../src/provider-fetch-instrumentation';
import { clearProxyAgentCache, resolveModel } from '../src/provider-resolve-model';

const KEYS = ['HTTPS_PROXY', 'https_proxy', 'HTTP_PROXY', 'http_proxy', 'AMI_DUMP_PROMPTS', 'AMI_API_CONTEXT_EDIT',
  'AMI_EXTRA_BODY', 'CLAUDE_CODE_EXTRA_BODY', 'AMI_CLIENT_CERT', 'AMI_CLIENT_KEY', 'AMI_CLIENT_CA'];
const saved = new Map(KEYS.map((k) => [k, process.env[k]]));
beforeEach(() => { for (const k of KEYS) delete process.env[k]; clearProxyAgentCache(); });
after(() => {
  for (const [k, v] of saved) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
});

describe('withPromptDump write failures', () => {
  it('swallows a rejected append so the live response still returns', async () => {
    const attempted: string[] = [];
    const base = (async () => new Response(JSON.stringify({ ok: 1 }), {
      status: 200, headers: { 'content-type': 'application/json' },
    })) as typeof fetch;
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown) => { unhandled.push(e); };
    process.on('unhandledRejection', onUnhandled);
    try {
      const wrapped = withPromptDump(base, {
        enabled: true, dir: '/nonexistent-dir', sessionId: 'sweep5',
        defer: (fn) => fn(),
        write: async (_p, line) => { attempted.push(line); throw new Error('disk full'); },
      });
      const res = await wrapped('https://example.invalid/v1/messages', {
        method: 'POST', body: JSON.stringify({ system: 's', messages: [{ role: 'user', content: 'hi' }] }),
      });
      assert.equal(res.status, 200);
      assert.deepEqual(await res.json(), { ok: 1 });
      await new Promise((r) => setTimeout(r, 20));
      assert.ok(attempted.length >= 2, 'request and response lines were both attempted');
      assert.ok(attempted.some((l) => l.includes('"type":"response"')));
      assert.deepEqual(unhandled, []);
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
  });
});

describe('resolveModel native Anthropic path without a header wrapper', () => {
  it('routes an anthropic.com base URL to the Anthropic SDK even for a gateway provider', () => {
    const m = resolveModel({ provider: 'azure-openai', model: 'zeta-model', apiKey: 'k', baseUrl: 'https://api.anthropic.com/v1' } as never) as unknown as { provider: string; modelId: string };
    assert.match(m.provider, /anthropic/);
    assert.equal(m.modelId, 'zeta-model');
  });
});
