/**
 * Small helper edges: a tool_use block with no name or input, a search tool call
 * without input, and a ZDR feed fetch that throws.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { estimateBlockTokens, estimateTextTokens, estimateTokensForFileType } from '../src/token-estimator';
import { classifyToolGroupKind } from '../src/tool-group-counts';
import { fetchZdrModelIds } from '../src/openrouter-zdr';

describe('sweep4 small helpers', () => {
  it('estimates a tool_use block that has neither a name nor an input', () => {
    assert.equal(estimateBlockTokens({ type: 'tool_use' }), estimateTextTokens('') + estimateTokensForFileType('{}', 'json'));
    assert.equal(estimateBlockTokens({ type: 'tool_use', name: 'grep', input: { q: 'x' } }),
      estimateTextTokens('grep') + estimateTokensForFileType('{"q":"x"}', 'json'));
  });

  it('classifies a search call without input as a plain search', () => {
    assert.equal(classifyToolGroupKind('grep'), 'search');
    assert.equal(classifyToolGroupKind('grep', { path: '/mem' }, { isMemoryPath: () => true }), 'memorySearch');
    assert.equal(classifyToolGroupKind('glob', { file_path: '/mem/a' }, { isMemoryPath: (p) => p === '/mem/a' }), 'memorySearch');
    assert.equal(classifyToolGroupKind('glob', { path: 3 }, { isMemoryPath: () => true }), 'search');
  });

  it('returns an empty ZDR set when the request throws', async () => {
    const got = await fetchZdrModelIds({ fetchImpl: (async () => { throw new Error('offline'); }) as typeof fetch });
    assert.equal(got.size, 0);
  });

  it('sends the API key and returns an empty set for a failed response', async () => {
    let auth: string | undefined;
    const got = await fetchZdrModelIds({
      apiKey: 'zeta-key', timeoutMs: 1000,
      fetchImpl: (async (_u: unknown, init?: RequestInit) => {
        auth = (init?.headers as Record<string, string>).Authorization;
        return new Response('no', { status: 503 });
      }) as typeof fetch,
    });
    assert.equal(got.size, 0);
    assert.equal(auth, 'Bearer zeta-key');
  });
});
