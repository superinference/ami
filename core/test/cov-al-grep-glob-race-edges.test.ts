// grep in-process walk and glob root check: entries that change between the
// directory listing and the stat (race-only arms), reached by patching the shared
// builtin fs object and syncing it into the ESM namespace.
import { it, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { createRequire, syncBuiltinESMExports } from 'module';
import { searchFilesForPattern } from '../src/tools/grep';
import { globTool } from '../src/tools/glob';
import type { ToolContext } from '../src/types';

const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cov-al-gg-race-')));
after(() => { fs.rmSync(root, { recursive: true, force: true }); });
const realFs = createRequire(import.meta.url)('fs') as typeof fs;

function patch<K extends 'lstatSync' | 'statSync'>(name: K, impl: (orig: (...a: unknown[]) => unknown, p: string, ...rest: unknown[]) => unknown): () => void {
  const orig = (realFs[name] as (...a: unknown[]) => unknown).bind(realFs);
  const m = mock.method(realFs, name as never, ((p: string, ...rest: unknown[]) => impl(orig, p, ...rest)) as never);
  syncBuiltinESMExports();
  return () => { (m as unknown as { mock: { restore(): void } }).mock.restore(); syncBuiltinESMExports(); };
}

it('grep fallback skips entries that vanish or turn into links mid-walk', () => {
  const dir = path.join(root, 'g');
  fs.mkdirSync(dir);
  for (const n of ['gone.txt', 'link.txt', 'late.txt', 'ok.txt']) fs.writeFileSync(path.join(dir, n), 'needle\n');
  const calls = new Map<string, number>();
  const symlinkStat = { isSymbolicLink: () => true, isFile: () => false, mtimeMs: 0, size: 0 };
  const restore = patch('lstatSync', (orig, p, ...rest) => {
    const base = path.basename(p);
    const n = (calls.get(base) ?? 0) + 1;
    calls.set(base, n);
    if (base === 'gone.txt') throw Object.assign(new Error('ENOENT'), { code: 'ENOENT' });
    if (base === 'link.txt') return symlinkStat;
    if (base === 'late.txt' && n === 2) return symlinkStat;
    return orig(p, ...rest);
  });
  let out: string;
  try {
    out = searchFilesForPattern(dir, 'needle', {});
  } finally { restore(); }
  assert.match(out, /ok\.txt:1:needle/);
  assert.doesNotMatch(out, /gone\.txt|link\.txt|late\.txt/);
});

it('glob: a root whose stat fails after the readability check still searches', async () => {
  const dir = path.join(root, 'h');
  fs.mkdirSync(dir);
  fs.writeFileSync(path.join(dir, 'a.ts'), 'x');
  let thrown = false;
  const restore = patch('statSync', (orig, p, ...rest) => {
    if (p === dir && !thrown) { thrown = true; throw Object.assign(new Error('EIO'), { code: 'EIO' }); }
    return orig(p, ...rest);
  });
  try {
    const r = await globTool.execute!({ pattern: '*.ts', path: dir }, { cwd: dir, abortSignal: new AbortController().signal } as ToolContext);
    assert.equal(thrown, true);
    assert.match(r.output, /a\.ts/);
  } finally { restore(); }
});
