/**
 * web_fetch edge arms driven through the `_webFetchHttpGet` seam (no socket):
 * status codes without a reason phrase, redirects with no status / to a
 * non-http scheme, and seams that return no raw byte buffer.
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as nodePath from 'path';
import { webFetchTool } from '../src/tools/web-fetch';
import type { ToolContext } from '../src/types';

type Resp = {
  body: string;
  bodyBuffer?: Buffer;
  statusCode: number;
  contentType: string;
  finalUrl: string;
  redirectStatusCode?: number;
};

function ctx(cwd: string, resp: Partial<Resp>): ToolContext {
  return {
    cwd,
    abortSignal: new AbortController().signal,
    _allowLocalhostForTesting: true,
    _webFetchHttpGet: async (url: string): Promise<Resp> => ({
      body: '',
      statusCode: 200,
      contentType: 'text/plain',
      finalUrl: url,
      ...resp,
    }),
  } as ToolContext;
}

describe('web_fetch sweep', () => {
  it('omits the reason phrase for a status code with none', async () => {
    const r = await webFetchTool.execute({ url: 'https://sweep.example/u1' }, ctx(process.cwd(), { statusCode: 299, body: 'hello' }));
    assert.match(r.output, /Status: 299\n/);
  });

  it('reports a redirect without a status part when no code is known', async () => {
    const r = await webFetchTool.execute(
      { url: 'https://sweep.example/u2' },
      ctx(process.cwd(), { statusCode: 0, finalUrl: 'https://other.example/b' }),
    );
    assert.match(r.output, /Redirect detected: \S+ → https:\/\/other\.example\/b\n/);
    assert.ok(!r.output.includes('(HTTP'));
  });

  it('reports a redirect code with no reason phrase', async () => {
    const r = await webFetchTool.execute(
      { url: 'https://sweep.example/u3' },
      ctx(process.cwd(), { redirectStatusCode: 399, finalUrl: 'https://other.example/b' }),
    );
    assert.match(r.output, /\(HTTP 399\)\n/);
  });

  it('treats a redirect to a non-http scheme on the same host as a port change', async () => {
    const r = await webFetchTool.execute(
      { url: 'https://sweep.example/u4' },
      ctx(process.cwd(), { finalUrl: 'ftp://sweep.example/b' }),
    );
    assert.match(r.output, /a different port/);
  });

  it('saves binary content from the string body when no buffer is supplied', async () => {
    const tmp = fs.mkdtempSync(nodePath.join(os.tmpdir(), 'cov-sweep-wf-'));
    try {
      const r = await webFetchTool.execute(
        { url: 'https://sweep.example/bin' },
        ctx(tmp, { body: 'abcd', contentType: 'application/octet-stream' }),
      );
      const m = r.output.match(/saved to (\S+)\]/);
      assert.ok(m, r.output);
      assert.equal(fs.readFileSync(m![1], 'binary'), 'abcd');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('fails a PDF with no extractable text and no buffer', async () => {
    const r = await webFetchTool.execute(
      { url: 'https://sweep.example/doc' },
      ctx(process.cwd(), { body: '%PDF-garbage', contentType: 'application/pdf' }),
    );
    assert.equal(r.isError, true);
    assert.match(r.output, /Could not extract text from PDF/);
  });
});
