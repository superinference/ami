/**
 * file_read remaining arms: a FIFO is refused before any read, the PDF path
 * (fake parser through `pdfHooks`), and notebook cell/output shapes.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { execFileSync } from 'child_process';
import { fileReadTool, pdfHooks } from '../src/tools/file-read';
import type { ToolContext } from '../src/types';

let tmpDir = '';
const ctx = (o: Partial<ToolContext> = {}): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal, ...o });
const savedPdf = { ...pdfHooks };

beforeEach(() => { tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'si-fr-al-'))); });
afterEach(() => {
  Object.assign(pdfHooks, savedPdf);
  mock.restoreAll();
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

function fakePdf(getText: () => Promise<{ text?: string; total?: number }>): void {
  pdfHooks.loadPdfParse = () => ({
    PDFParse: class { getText = getText; async destroy() {} } as never,
  });
}
function writePdf(name = 'a.pdf'): string {
  const p = path.join(tmpDir, name);
  fs.writeFileSync(p, '%PDF-1.4\nfake\n');
  return p;
}

describe('file_read special files', () => {
  it('refuses a named pipe without opening it', async (t) => {
    if (process.platform === 'win32') { t.skip('posix only'); return; }
    const fifo = path.join(tmpDir, 'pipe');
    try { execFileSync('mkfifo', [fifo]); } catch { t.skip('mkfifo unavailable'); return; }
    const r = await fileReadTool.execute({ file_path: fifo }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /special file|not a regular file/);
  });
});

describe('file_read PDF arms', () => {
  it('rejects an invalid pages parameter', async () => {
    fakePdf(async () => ({ text: 'x', total: 1 }));
    const r = await fileReadTool.execute({ file_path: writePdf(), pages: 'zz' }, ctx());
    assert.equal(r.isError, true);
  });

  it('a text-less PDF with no page renderer falls back to the (empty) text result', async () => {
    fakePdf(async () => ({ total: 2 }));
    pdfHooks.execFile = async () => ({ code: 1, stdout: '', stderr: '' });
    const r = await fileReadTool.execute({ file_path: writePdf() }, ctx());
    assert.equal(r.isError, false, r.output);
    assert.match(r.output, /PDF, 2 pages/);
    const r2 = await fileReadTool.execute({ file_path: writePdf('b.pdf'), pages: '1-2' }, ctx());
    assert.match(r2.output, /pages 1-2/);
  });

  it('classifies a non-Error parser failure', async () => {
    fakePdf(async () => { throw 'parser exploded'; });
    const r = await fileReadTool.execute({ file_path: writePdf() }, ctx());
    assert.equal(r.isError, true);
  });
});

describe('file_read notebook shapes', () => {
  it('renders a notebook without a cells array as zero cells', async () => {
    const p = path.join(tmpDir, 'empty.ipynb');
    fs.writeFileSync(p, JSON.stringify({ metadata: {} }));
    const r = await fileReadTool.execute({ file_path: p }, ctx());
    assert.match(r.output, /0 cells/);
  });

  it('handles string / missing sources and string / array outputs', async () => {
    const p = path.join(tmpDir, 'nb.ipynb');
    fs.writeFileSync(p, JSON.stringify({
      metadata: { kernelspec: { name: 'k' } },
      cells: [
        { cell_type: 'markdown', source: 'plain string source' },
        { cell_type: 'code' },
        { cell_type: 'code', source: ['a'], outputs: [
          { text: 'string text out' },
          { data: { 'text/plain': 'plain data out' } },
          { data: { 'text/plain': ['arr ', 'data'] } },
          { ename: 'Boom' },
          { data: { 'image/png': 'iVBORw0KGgo=' } },
        ] },
      ],
    }));
    const r = await fileReadTool.execute({ file_path: p }, ctx());
    assert.match(r.output, /plain string source/);
    assert.match(r.output, /string text out/);
    assert.match(r.output, /plain data out/);
    assert.match(r.output, /arr data/);
    assert.match(r.output, /\[error\] Boom: /);
  });

  it('reports a non-Error notebook failure', async () => {
    const p = path.join(tmpDir, 'bad.ipynb');
    fs.writeFileSync(p, '{}');
    const real = fs.promises.readFile;
    mock.method(fs.promises, 'readFile', (async (f: fs.PathLike, o?: unknown) => {
      if (String(f) === p) throw 'nb read failed';
      return real(f as never, o as never);
    }) as typeof fs.promises.readFile);
    const r = await fileReadTool.execute({ file_path: p }, ctx());
    assert.match(r.output, /Error reading notebook: nb read failed/);
  });
});
