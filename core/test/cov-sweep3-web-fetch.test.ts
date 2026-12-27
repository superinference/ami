/**
 * web_fetch: the HTML-rendition fallback of a PDF re-runs the SSRF check, so a
 * host that resolves public for the PDF fetch but private for the fallback
 * (DNS rebinding) is never fetched a second time.
 */
import { describe, it, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import dns from 'node:dns';
import type { LookupAddress } from 'node:dns';
import { syncBuiltinESMExports } from 'node:module';
import { webFetchTool } from '../src/tools/web-fetch';
import type { ToolContext } from '../src/types';

describe('web_fetch PDF fallback SSRF re-check', () => {
  it('refuses the HTML fallback when its host now resolves to a private address', async () => {
    const answers = ['93.184.216.34', '10.0.0.7'];
    const lookup = mock.method(dns, 'lookup', (_h: string, _o: unknown, cb: (e: null, a: LookupAddress[]) => void) => {
      cb(null, [{ address: answers.shift() ?? '10.0.0.7', family: 4 }]);
    });
    syncBuiltinESMExports();
    const fetched: string[] = [];
    const ctx = {
      cwd: process.cwd(),
      abortSignal: new AbortController().signal,
      _webFetchHttpGet: async (url: string) => {
        fetched.push(url);
        return { body: '%PDF-not-really', statusCode: 200, contentType: 'application/pdf', finalUrl: url, headers: {} };
      },
    } as unknown as ToolContext;
    try {
      const r = await webFetchTool.execute({ url: 'https://rebind-sweep3.example/pdf/paper' }, ctx);
      assert.equal(r.isError, true);
      assert.match(r.output, /Could not extract text from PDF/);
      assert.deepEqual(fetched, ['https://rebind-sweep3.example/pdf/paper']);
      assert.equal(lookup.mock.callCount(), 2);
    } finally {
      lookup.mock.restore();
      syncBuiltinESMExports();
    }
  });
});
