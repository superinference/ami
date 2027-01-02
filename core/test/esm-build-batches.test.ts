import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { pathToFileURL } from 'node:url';

// By location, not by a relative specifier: the coverage build runs this file from a
// copy of the tree that holds src/ and test/ only.
const builder = (): Promise<typeof import('../scripts/compile-batches.mjs')> =>
  import(pathToFileURL(path.join(__dirname, '..', 'scripts', 'compile-batches.mjs')).href);

describe('the test tree is compiled in batches', () => {
  it('gives esbuild every file once, never more than one batch at a time', async () => {
    const { COMPILE_BATCH, compileFiles } = await builder();
    const files = Array.from({ length: COMPILE_BATCH * 2 + 3 }, (_, i) => `f${i}.ts`);
    const calls: Array<{ entryPoints: string[]; outdir: string }> = [];
    await compileFiles(files, { outdir: 'out' }, async (o: { entryPoints: string[]; outdir: string }) => { calls.push(o); });
    assert.deepEqual(calls.map((c) => c.entryPoints.length), [COMPILE_BATCH, COMPILE_BATCH, 3]);
    assert.deepEqual(calls.flatMap((c) => c.entryPoints), files);
    assert.ok(calls.every((c) => c.outdir === 'out'));
  });

  it('compiles real files with esbuild by default', async () => {
    const { compileFiles } = await builder();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'compile-batches-'));
    try {
      const source = path.join(dir, 'zeta.ts');
      fs.writeFileSync(source, 'export const answer: number = 42;\n');
      await compileFiles([source], { outdir: path.join(dir, 'out'), format: 'esm', outExtension: { '.js': '.mjs' }, logLevel: 'silent' });
      assert.match(fs.readFileSync(path.join(dir, 'out', 'zeta.mjs'), 'utf8'), /answer = 42/);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
