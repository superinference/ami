/**
 * file_read: image compression through an injected image processor, encode
 * fallbacks, TOCTOU re-checks (symlink swapped / file replaced after resolve),
 * device and /proc refusals, PDF size/render arms, tail clipping and the
 * suite-log second check.
 */
import { describe, it, beforeEach, afterEach, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { execFileSync } from 'child_process';
import {
  fileReadTool, pdfHooks, fsHooks, imageHooks, compressImageBuffer, encodeImageFile,
  ImageResizeError, loadImageProcessor, parseImageToolOutput, detectImageFormatFromBase64,
  getAlternateScreenshotPath,
} from '../src/tools/file-read';
import type { ToolContext } from '../src/types';

let tmpDir = '';
const ctx = (o: Partial<ToolContext> = {}): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal, ...o });
const savedPdf = { ...pdfHooks };
const savedFs = { ...fsHooks };
const savedImage = { ...imageHooks };

beforeEach(() => { tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'si-fr-seam-'))); });
afterEach(() => {
  Object.assign(pdfHooks, savedPdf);
  Object.assign(fsHooks, savedFs);
  imageHooks.loadSharp = savedImage.loadSharp;
  imageHooks.loaders = savedImage.loaders;
  fs.rmSync(tmpDir, { recursive: true, force: true });
});
after(() => { fs.rmSync(tmpDir, { recursive: true, force: true }); });

/** Fake image processor: sizes are chosen per operation chain. */
function fakeSharp(meta: { format?: string; width?: number; height?: number }, size: (ops: string[]) => number) {
  return (_buf: Buffer) => {
    const ops: string[] = [];
    const api = {
      metadata: async () => meta,
      png: (o?: unknown) => { ops.push(`png${o ? '' : ':plain'}`); return api; },
      jpeg: (o: { quality: number }) => { ops.push(`jpeg${o.quality}`); return api; },
      resize: (w: number, h: number) => { ops.push(`resize${w}x${h}`); return api; },
      toBuffer: async () => Buffer.alloc(size(ops)),
    };
    return api;
  };
}
const use = (s: unknown) => { imageHooks.loaders = [() => s]; };
const BIG = 10_000;
const SMALL = 10;

function pngHeader(w: number, h: number, total = 64): Buffer {
  const b = Buffer.alloc(total);
  Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]).copy(b, 0);
  b.writeUInt32BE(13, 8);
  b.write('IHDR', 12, 'latin1');
  b.writeUInt32BE(w, 16);
  b.writeUInt32BE(h, 20);
  return b;
}

describe('compressImageBuffer ladder', () => {
  const max = 100;
  const input = Buffer.alloc(500);

  it('PNG within the pixel cap: palette re-encode fits', async () => {
    use(fakeSharp({ format: 'png', width: 100, height: 100 }, ops => (ops.join() === 'png' ? SMALL : BIG)));
    const r = await compressImageBuffer(input, max);
    assert.equal(r.mediaType, 'image/png');
  });

  it('within the pixel cap: JPEG quality ladder steps down', async () => {
    use(fakeSharp({ format: 'png', width: 100, height: 100 }, ops => (ops.join() === 'jpeg60' ? SMALL : BIG)));
    const r = await compressImageBuffer(input, max);
    assert.equal(r.mediaType, 'image/jpeg');
  });

  it('wide image is resized to the width cap', async () => {
    use(fakeSharp({ format: 'jpeg', width: 4000, height: 1000 }, ops => (ops.join() === 'resize2000x500' ? SMALL : BIG)));
    const r = await compressImageBuffer(Buffer.alloc(5), max);
    assert.equal(r.dimensions?.displayWidth, 2000);
    assert.equal(r.dimensions?.displayHeight, 500);
  });

  it('tall PNG: resized PNG re-encode fits', async () => {
    use(fakeSharp({ format: 'png', width: 1000, height: 4000 }, ops => (ops.length === 2 && ops[1] === 'png' ? SMALL : BIG)));
    const r = await compressImageBuffer(input, max);
    assert.equal(r.mediaType, 'image/png');
    assert.equal(r.dimensions?.displayHeight, 2000);
    assert.equal(r.dimensions?.displayWidth, 500);
  });

  it('resized JPEG ladder, then the last-resort shrink', async () => {
    use(fakeSharp({ format: 'jpeg', width: 3000, height: 3000 }, ops => (ops[1] === 'jpeg40' ? SMALL : BIG)));
    assert.equal((await compressImageBuffer(input, max)).mediaType, 'image/jpeg');
    use(fakeSharp({ format: 'jpeg', width: 3000, height: 3000 }, () => BIG));
    const last = await compressImageBuffer(input, max);
    assert.equal(last.dimensions?.displayWidth, 1000);
  });

  it('format falls back to the media type, then to jpeg; missing dimensions count as 0', async () => {
    use(fakeSharp({}, () => SMALL));
    assert.equal((await compressImageBuffer(Buffer.alloc(5), max, 'image/webp')).mediaType, 'image/webp');
    const r = await compressImageBuffer(Buffer.alloc(5), max, 'weird');
    assert.equal(r.mediaType, 'image/jpeg');
    assert.equal(r.dimensions?.displayWidth, 0);
    assert.equal((await compressImageBuffer(Buffer.alloc(5), max)).mediaType, 'image/octet-stream');
  });

  it('processor failure (non-Error) passes small raw bytes through with PNG dimensions', async () => {
    imageHooks.loaders = [() => (() => { throw 'boom'; })];
    const r = await compressImageBuffer(pngHeader(10, 10), max);
    assert.equal(r.mediaType, 'image/png');
    assert.equal(r.dimensions?.originalWidth, 10);
    const raw = await compressImageBuffer(Buffer.alloc(5), max);
    assert.equal(raw.dimensions, undefined);
  });

  it('processor failure rejects over-dimension and over-size images', async () => {
    imageHooks.loaders = [() => { throw new Error('no sharp'); }];
    await assert.rejects(compressImageBuffer(pngHeader(5000, 10), max), (e: unknown) => e instanceof ImageResizeError && /dimensions exceed/.test(e.message));
    await assert.rejects(compressImageBuffer(Buffer.alloc(4 * 1024 * 1024), max), (e: unknown) => e instanceof ImageResizeError && /below the 5 MB/.test(e.message));
  });
});

describe('image helpers', () => {
  it('loadImageProcessor logs non-Error loader failures and throws a generic error', () => {
    imageHooks.loaders = [() => { throw 'str'; }];
    assert.throws(() => loadImageProcessor(), /No image processor available/);
    imageHooks.loaders = [() => null, () => { throw new Error('x'); }];
    assert.throws(() => loadImageProcessor(), /^Error: x$/);
  });
  it('parseImageToolOutput rejects non-strings; base64 sniff of junk is null', () => {
    assert.equal(parseImageToolOutput(42 as unknown as string), null);
    assert.equal(detectImageFormatFromBase64('!!!!'), null);
  });
  it('getAlternateScreenshotPath swaps the space in the file name only', { skip: process.platform === 'win32' && 'POSIX paths and permissions' }, () => {
    const dir = '/x/Shot at 1.02 PM.png';
    const p = `${dir}/Screenshot at 1.02.03 PM.png`;
    assert.equal(getAlternateScreenshotPath(p), `${dir}/Screenshot at 1.02.03 PM.png`);
    assert.equal(getAlternateScreenshotPath('Shot AM.png'), 'Shot AM.png');
  });
});

describe('encodeImageFile', () => {
  it('falls back to the extension media type and keeps raw BMP when transcode fails', async () => {
    const gif = path.join(tmpDir, 'a.gif');
    fs.writeFileSync(gif, 'not really a gif');
    imageHooks.loaders = [() => { throw 'unavailable'; }];
    assert.equal((await encodeImageFile(gif)).media_type, 'image/gif');
    const bmp = path.join(tmpDir, 'a.bmp');
    fs.writeFileSync(bmp, Buffer.concat([Buffer.from('BM'), Buffer.alloc(40)]));
    assert.equal((await encodeImageFile(bmp)).media_type, 'image/bmp');
  });
  it('file_read rejects an image whose payload stays over the API ceiling', async () => {
    const big = path.join(tmpDir, 'big.jpg');
    fs.writeFileSync(big, Buffer.alloc(16));
    use(fakeSharp({ format: 'jpeg', width: 3000, height: 3000 }, () => 4 * 1024 * 1024));
    const r = await fileReadTool.execute({ file_path: big }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /too large to send even after compression/);
  });
});

describe('file_read path refusals', () => {
  it('refuses a UNC path before touching the filesystem', async () => {
    const r = await fileReadTool.execute({ file_path: '\\\\srv\\share\\x' }, ctx());
    assert.match(r.output, /UNC paths are not allowed/);
  });
  it('refuses a /dev device path and a /proc fd path without any read roots', async (t) => {
    if (process.platform !== 'linux') { t.skip('linux paths'); return; }
    const dev = await fileReadTool.execute({ file_path: '/dev/tcp/127.0.0.1/9' }, { cwd: '/dev', abortSignal: new AbortController().signal });
    assert.equal(dev.isError, true);
    assert.match(dev.output, /device\/special files is not allowed/);
    const proc = await fileReadTool.execute({ file_path: `/proc/${process.pid}/fd/0` }, ctx());
    assert.equal(proc.isError, true);
    assert.match(proc.output, /sensitive system path/);
  });
  it('suggests the path under cwd when the model dropped the project folder', async () => {
    const proj = path.join(tmpDir, 'proj');
    fs.mkdirSync(proj);
    fs.writeFileSync(path.join(proj, 'zz-note.txt'), 'x');
    const r = await fileReadTool.execute({ file_path: path.join(tmpDir, 'zz-note.txt') }, { cwd: proj, allowedReadRoots: [tmpDir], abortSignal: new AbortController().signal });
    assert.equal(r.isError, true);
    assert.ok(r.output.includes(`Did you mean ${path.join(proj, 'zz-note.txt')}?`), r.output);
  });
});

describe('file_read TOCTOU re-checks', () => {
  it('blocks a symlink re-pointed outside the workspace after path resolution', async (t) => {
    if (process.platform === 'win32') { t.skip('posix symlinks'); return; }
    const ws = path.join(tmpDir, 'ws');
    fs.mkdirSync(ws);
    fs.writeFileSync(path.join(ws, 'in.txt'), 'inside');
    const outside = path.join(tmpDir, 'outside.txt');
    fs.writeFileSync(outside, 'secret');
    const link = path.join(ws, 'link.txt');
    fs.symlinkSync(path.join(ws, 'in.txt'), link);
    fsHooks.lstatSync = (p: string) => {
      if (p === link) { fs.unlinkSync(link); fs.symlinkSync(outside, link); }
      return fs.lstatSync(p);
    };
    const r = await fileReadTool.execute({ file_path: link }, { cwd: ws, abortSignal: new AbortController().signal });
    assert.equal(r.isError, true);
    assert.match(r.output, /Symlink resolves outside the workspace/);
    assert.equal(r.output.includes('secret'), false);
  });
  it('a vanished lstat falls through, and a file replaced by a FIFO is refused', async (t) => {
    if (process.platform === 'win32') { t.skip('posix only'); return; }
    const f = path.join(tmpDir, 'f.txt');
    fs.writeFileSync(f, 'hello');
    fsHooks.lstatSync = () => { throw new Error('gone'); };
    assert.match((await fileReadTool.execute({ file_path: f }, ctx())).output, /hello/);
    const g = path.join(tmpDir, 'g.txt');
    fs.writeFileSync(g, 'x');
    fsHooks.lstatSync = (p: string) => {
      fs.unlinkSync(p);
      execFileSync('mkfifo', [p]);
      return fs.lstatSync(p);
    };
    const r = await fileReadTool.execute({ file_path: g }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /not a regular file/);
  });
  it('a large file that becomes unreadable after the access check reports the size cap', async (t) => {
    if (process.platform === 'win32' || process.getuid?.() === 0) { t.skip('needs non-root posix'); return; }
    const f = path.join(tmpDir, 'large.md');
    fs.writeFileSync(f, 'a\n'.repeat(2000));
    fsHooks.lstatSync = (p: string) => { fs.chmodSync(p, 0o000); return fs.lstatSync(p); };
    const r = await fileReadTool.execute({ file_path: f }, ctx({ outputBudget: { fileReadMaxSizeBytes: 100 } }));
    fs.chmodSync(f, 0o600);
    assert.equal(r.isError, true);
    assert.match(r.output, /exceeds the .* limit/);
  });
  it('a BOM probe failure falls through to the normal read', async () => {
    const f = path.join(tmpDir, 'bom.txt');
    fs.writeFileSync(f, 'plain text');
    fsHooks.openForBom = async () => { throw new Error('probe'); };
    assert.match((await fileReadTool.execute({ file_path: f }, ctx())).output, /plain text/);
  });
  it('an abort during a large allow_large read is rethrown', async () => {
    const f = path.join(tmpDir, 'huge.txt');
    fs.writeFileSync(f, 'abcdefghi\n'.repeat(1024 * 1024 + 1));
    const ac = new AbortController();
    fsHooks.lstatSync = (p: string) => { ac.abort(); return fs.lstatSync(p); };
    await assert.rejects(fileReadTool.execute({ file_path: f, allow_large: true }, { cwd: tmpDir, abortSignal: ac.signal }));
  });
});

describe('file_read PDF', () => {
  it('rejects a PDF over the raw size limit', async () => {
    const f = path.join(tmpDir, 'big.pdf');
    fs.writeFileSync(f, '%PDF-1.4\n');
    fs.truncateSync(f, 21 * 1024 * 1024);
    const r = await fileReadTool.execute({ file_path: f }, ctx());
    assert.match(r.output, /PDF too large/);
  });
  it('renders a text-less PDF to page images', async () => {
    const f = path.join(tmpDir, 'scan.pdf');
    fs.writeFileSync(f, '%PDF-1.4\nfake\n');
    pdfHooks.loadPdfParse = () => ({ PDFParse: class { async getText() { return { total: 1 }; } async destroy() {} } as never });
    pdfHooks.execFile = async (_cmd, args) => {
      if (args[0] === '-v') return { code: 0, stdout: '', stderr: '' };
      fs.writeFileSync(`${args[args.length - 1]}-1.jpg`, Buffer.from([0xff, 0xd8, 0xff]));
      return { code: 0, stdout: '', stderr: '' };
    };
    const filesRead = new Set<string>();
    const r = await fileReadTool.execute({ file_path: f }, ctx({ filesRead }));
    assert.match(r.output, /rendered 1 page image\b/);
    assert.ok(filesRead.has(f));
  });
  it('the default execFile hook reports exit codes and spawn failures', async () => {
    const ok = await savedPdf.execFile(process.execPath, ['-e', 'process.exit(3)'], { timeout: 10_000 });
    assert.equal(ok.code, 3);
    const missing = await savedPdf.execFile(path.join(tmpDir, 'no-such-binary'), [], { timeout: 10_000 });
    assert.equal(missing.code, 1);
  });
});

describe('file_read tail, memory and suite-log arms', () => {
  it('tail of one line, and a tail clipped by the byte budget', async () => {
    const f = path.join(tmpDir, 't.txt');
    fs.writeFileSync(f, Array.from({ length: 50 }, (_, i) => `line-${i}-${'x'.repeat(40)}`).join('\n'));
    const one = await fileReadTool.execute({ file_path: f, tail: 1 }, ctx());
    assert.match(one.output, /Showing last 1 line \(/);
    const clipped = await fileReadTool.execute({ file_path: f, tail: 40 }, ctx({ outputBudget: { fileReadMaxSizeBytes: 300 }, filesRead: new Set() }));
    assert.match(clipped.output, /output clipped at the/);
  });
  it('range and full reads without a filesRead set', async () => {
    const f = path.join(tmpDir, 'r.txt');
    fs.writeFileSync(f, 'a\nb\nc\n');
    assert.match((await fileReadTool.execute({ file_path: f, offset: 1, limit: 1 }, ctx())).output, /b/);
    assert.match((await fileReadTool.execute({ file_path: f, offset: 1, limit: 1 }, ctx())).output, /unchanged/i);
  });
  it('prepends the freshness reminder for .ami session files', async () => {
    const dir = path.join(tmpDir, '.ami', 'sessions');
    fs.mkdirSync(dir, { recursive: true });
    const f = path.join(dir, 's.txt');
    fs.writeFileSync(f, 'session notes');
    const old = Date.now() / 1000 - 10 * 86400;
    fs.utimesSync(f, old, old);
    const r = await fileReadTool.execute({ file_path: f }, ctx());
    assert.match(r.output, /session notes/);
    assert.match(r.output, /system-reminder/);
  });
  it('a file that looks like a suite log only in its head is read normally', async () => {
    const f = path.join(tmpDir, 'run.log');
    const head = Array.from({ length: 10 }, (_, i) => `--- PASS: TestX${i} (0.00s)`).join('\n');
    fs.writeFileSync(f, `${head}\n${'y'.repeat(70_000)}\nShowing failing output only\n`);
    const r = await fileReadTool.execute({ file_path: f, allow_large: true }, ctx());
    assert.equal(r.output.includes('Passing tests were omitted'), false);
  });
});

describe('file_read filesRead bookkeeping and remaining arms', () => {
  it('records reads on the notebook, range, tail, suite-log and multi-page render paths', { skip: process.platform === 'win32' && 'POSIX paths and permissions' }, async () => {
    const filesRead = new Set<string>();
    const nb = path.join(tmpDir, 'n.ipynb');
    fs.writeFileSync(nb, JSON.stringify({ cells: [{ cell_type: 'code', source: ['print(1)'], outputs: [] }] }));
    await fileReadTool.execute({ file_path: nb }, ctx({ filesRead }));
    const txt = path.join(tmpDir, 'r.txt');
    fs.writeFileSync(txt, 'a\nb\nc\n');
    await fileReadTool.execute({ file_path: txt, offset: 1, limit: 1 }, ctx({ filesRead }));
    await fileReadTool.execute({ file_path: txt, offset: 1, limit: 1 }, ctx({ filesRead }));
    await fileReadTool.execute({ file_path: txt, tail: 2 }, ctx({ filesRead }));
    const log = path.join(tmpDir, 'suite.log');
    fs.writeFileSync(log, Array.from({ length: 30 }, (_, i) => `--- PASS: TestY${i} (0.00s)`).join('\n') + '\n--- FAIL: TestZ (0.01s)\n');
    const suite = await fileReadTool.execute({ file_path: log }, ctx({ filesRead }));
    assert.match(suite.output, /Passing tests were omitted/);
    await fileReadTool.execute({ file_path: log }, ctx());
    const pdf = path.join(tmpDir, 'two.pdf');
    fs.writeFileSync(pdf, '%PDF-1.4\nfake\n');
    pdfHooks.loadPdfParse = () => ({ PDFParse: class { async getText() { return { total: 2 }; } async destroy() {} } as never });
    pdfHooks.execFile = async (_cmd, args) => {
      if (args[0] === '-v') return { code: 0, stdout: '', stderr: '' };
      const prefix = args[args.length - 1];
      fs.writeFileSync(`${prefix}-1.jpg`, 'a');
      fs.writeFileSync(`${prefix}-2.jpg`, 'b');
      // An undeletable entry makes the best-effort cleanup fail (swallowed).
      const locked = path.join(path.dirname(prefix), 'locked');
      fs.mkdirSync(locked);
      fs.writeFileSync(path.join(locked, 'x'), 'x');
      if (process.platform !== 'win32' && process.getuid?.() !== 0) fs.chmodSync(locked, 0o500);
      lockedDirs.push(locked);
      return { code: 0, stdout: '', stderr: '' };
    };
    const r = await fileReadTool.execute({ file_path: pdf }, ctx());
    for (const d of lockedDirs.splice(0)) { fs.chmodSync(d, 0o700); fs.rmSync(path.dirname(d), { recursive: true, force: true }); }
    assert.match(r.output, /rendered 2 page images/);
    for (const p of [nb, txt, log]) assert.ok(filesRead.has(p), p);
  });
  it('rejects a path with a NUL byte', async () => {
    const r = await fileReadTool.execute({ file_path: 'a\0b' }, ctx());
    assert.equal(r.isError, true);
  });
  it('encodeImageFile: unknown extension and an Error from the BMP transcode', async () => {
    const f = path.join(tmpDir, 'x.dat');
    fs.writeFileSync(f, 'junk');
    imageHooks.loaders = [() => { throw new Error('no processor'); }];
    assert.equal((await encodeImageFile(f)).media_type, 'application/octet-stream');
    const bmp = path.join(tmpDir, 'b.bmp');
    fs.writeFileSync(bmp, Buffer.concat([Buffer.from('BM'), Buffer.alloc(40)]));
    assert.equal((await encodeImageFile(bmp)).media_type, 'image/bmp');
  });
  it('a screenshot alternate that is a special file is not used', async (t) => {
    if (process.platform === 'win32') { t.skip('posix only'); return; }
    const alt = path.join(tmpDir, 'Screenshot at 1.02.03 PM.png');
    try { execFileSync('mkfifo', [alt]); } catch { t.skip('mkfifo unavailable'); return; }
    const r = await fileReadTool.execute({ file_path: path.join(tmpDir, 'Screenshot at 1.02.03 PM.png') }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /not found/);
  });
});
const lockedDirs: string[] = [];

describe('pdf-parse capability probe', () => {
  it('reports false when pdf-parse resolves from neither the project nor the optional-deps folder', () => {
    const prevCwd = process.cwd();
    process.chdir(tmpDir);
    try {
      assert.equal(savedPdf.isPdfParseResolvable(), false);
    } finally {
      process.chdir(prevCwd);
    }
  });
});
