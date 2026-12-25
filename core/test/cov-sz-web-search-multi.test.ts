import { describe, it, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import { webSearchTool, type WebSearchHooks } from '../src/tools/web-search';
import type { httpGet, validateUrlSafety } from '../src/tools/web-utils';
import type { ToolContext } from '../src/types';

const hooks: WebSearchHooks = {
  httpGet: (async (url: string) => {
    const q = decodeURIComponent(url.split('q=')[1] ?? '');
    if (q === 'gone') throw new Error('Aborted');
    return {
      body: '<div class="result web-result"><a class="result__a" href="https://docs.example.com/a">A</a><a class="result__snippet">s</a></div>',
      statusCode: 200, headers: {}, url,
    };
  }) as unknown as typeof httpGet,
  validateUrlSafety: (async () => ({ resolvedIP: '127.0.0.1' })) as typeof validateUrlSafety,
  searchUrl: (q: string) => `mock://search?q=${encodeURIComponent(q)}`,
};

describe('web_search multi-query summary', () => {
  it('reports a single success, an aborted search, and a seconds duration', async () => {
    let t = 1_000_000;
    const now = mock.method(Date, 'now', () => (t += 1500));
    const status: string[] = [];
    try {
      const r = await webSearchTool.execute(
        { query: 'ok', queries: ['gone'] },
        { cwd: process.cwd(), abortSignal: new AbortController().signal, _webSearchHooks: hooks, onStatus: (s: string) => status.push(s) } as unknown as ToolContext,
      );
      assert.match(r.output, /^Did 1 search \(2 queries\) in \d+s/);
      assert.match(r.output, /Web search error for "gone": search aborted\./);
      assert.ok(status.includes('Did 1 search of 2'));
    } finally {
      now.mock.restore();
    }
  });
});
