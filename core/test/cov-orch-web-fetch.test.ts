import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { webFetchTool } from '../src/tools/web-fetch';
import type { ToolContext } from '../src/types';

// A public IPv4 literal: validateUrlSafety resolves it without any DNS traffic,
// and the injected _webFetchHttpGet seam means nothing is ever sent on the wire.
const PUBLIC_HOST = '93.184.215.14';

type Got = { url: string; resolvedIP?: string };

function seam(responses: Array<Record<string, unknown>>, calls: Got[]) {
  return async (url: string, _signal: AbortSignal, opts?: { resolvedIP?: string }) => {
    calls.push({ url, resolvedIP: opts?.resolvedIP });
    const r = responses.shift();
    if (!r) throw new Error('unexpected extra fetch');
    return { statusCode: 200, headers: {}, finalUrl: url, ...r };
  };
}

function ctx(cwd: string, extra: Record<string, unknown>): ToolContext {
  return { cwd, abortSignal: new AbortController().signal, ...extra } as unknown as ToolContext;
}

function tmp(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch-wf-'));
}

/** Build a small, valid one-page PDF whose text layer is `text`. */
function makePdf(text: string): Buffer {
  const stream = `BT /F1 12 Tf 20 700 Td (${text}) Tj ET`;
  const objs = [
    '<< /Type /Catalog /Pages 2 0 R >>',
    '<< /Type /Pages /Kids [3 0 R] /Count 1 >>',
    '<< /Type /Page /Parent 2 0 R /MediaBox [0 0 2000 800] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>',
    `<< /Length ${stream.length} >>\nstream\n${stream}\nendstream`,
    '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>',
  ];
  let out = '%PDF-1.4\n';
  const offsets: number[] = [];
  objs.forEach((o, i) => {
    offsets.push(out.length);
    out += `${i + 1} 0 obj\n${o}\nendobj\n`;
  });
  const xref = out.length;
  out += `xref\n0 ${objs.length + 1}\n0000000000 65535 f \n`;
  for (const off of offsets) out += `${String(off).padStart(10, '0')} 00000 n \n`;
  out += `trailer\n<< /Size ${objs.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
  return Buffer.from(out, 'latin1');
}

describe('web_fetch — SSRF-pinned fetch through the seam', () => {
  it('pins the resolved IP of a public host and returns the page', async () => {
    const calls: Got[] = [];
    const res = await webFetchTool.execute(
      { url: `https://${PUBLIC_HOST}/page` },
      ctx(tmp(), {
        _webFetchHttpGet: seam([{ body: 'hello world', contentType: 'text/plain' }], calls),
      }),
    );
    assert.equal(res.isError, undefined);
    assert.match(res.output, /hello world/);
    assert.equal(calls[0].resolvedIP, PUBLIC_HOST);
  });
});

describe('web_fetch — PDF handling', () => {
  it('extracts the text layer of a PDF with more than 100 characters', async () => {
    const text = 'Quarterly report body text '.repeat(6).trim();
    const pdf = makePdf(text);
    const calls: Got[] = [];
    const res = await webFetchTool.execute(
      { url: `https://${PUBLIC_HOST}/doc.pdf` },
      ctx(tmp(), {
        _webFetchHttpGet: seam(
          [{ body: pdf.toString('latin1'), bodyBuffer: pdf, contentType: 'application/pdf' }],
          calls,
        ),
      }),
    );
    assert.equal(res.isError, false);
    assert.match(res.output, /Type: PDF \(1 pages\)/);
    assert.match(res.output, /Quarterly report body text/);
  });

  it('falls back to the /html/ version with an SSRF-pinned second fetch', async () => {
    const calls: Got[] = [];
    const html = `<html><body><h1>Title</h1><p>${'Readable html version of the paper. '.repeat(10)}</p></body></html>`;
    const res = await webFetchTool.execute(
      { url: `https://${PUBLIC_HOST}/pdf/1234` },
      ctx(tmp(), {
        _webFetchHttpGet: seam(
          [
            { body: '%PDF-broken', bodyBuffer: Buffer.from('%PDF-broken'), contentType: 'application/pdf' },
            { body: html, contentType: 'text/html; charset=utf-8' },
          ],
          calls,
        ),
      }),
    );
    assert.equal(res.isError, false);
    assert.match(res.output, /HTML version of PDF/);
    assert.equal(calls.length, 2);
    assert.equal(calls[1].url, `https://${PUBLIC_HOST}/html/1234`);
    assert.equal(calls[1].resolvedIP, PUBLIC_HOST);
  });
});

describe('web_fetch — PDF fallback failure', () => {
  it('reports an unextractable PDF when the /html/ fallback fetch fails', async () => {
    const calls: Got[] = [];
    const res = await webFetchTool.execute(
      { url: `https://${PUBLIC_HOST}/pdf/9` },
      ctx(tmp(), {
        _webFetchHttpGet: seam(
          [{ body: '%PDF-broken', bodyBuffer: Buffer.from('%PDF-broken'), contentType: 'application/pdf' }],
          calls,
        ),
      }),
    );
    assert.equal(res.isError, true);
    assert.match(res.output, /Could not extract text from PDF/);
    assert.equal(calls.length, 2, 'the fallback fetch was attempted');
  });
});

describe('web_fetch — deadline during summarization', () => {
  it('reports the overall deadline when the summarizer outlives it', async () => {
    const calls: Got[] = [];
    const engineFactory = () => ({
      async *submit() {
        await new Promise((r) => setTimeout(r, 120));
        yield { type: 'text_delta', text: 'late summary' };
      },
      shutdown() {},
    });
    const res = await webFetchTool.execute(
      { url: 'http://127.0.0.1:9/page', prompt: 'summarize' },
      ctx(tmp(), {
        _allowLocalhostForTesting: true,
        _fetchDeadlineMs: 30,
        _providerConfig: {},
        _engineFactory: engineFactory,
        _webFetchHttpGet: seam([{ body: 'some page body', contentType: 'text/plain' }], calls),
      }),
    );
    assert.equal(res.isError, true);
    assert.match(res.output, /overall deadline/);
  });
});
