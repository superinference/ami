import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as path from 'node:path';
import { pathToFileURL } from 'node:url';

// By location, not by a relative specifier: the coverage build runs this file from a
// copy of the tree that holds src/ and test/ only.
const builder = (): Promise<typeof import('../scripts/esm-build.mjs')> =>
  import(pathToFileURL(path.join(__dirname, '..', 'scripts', 'esm-build.mjs')).href);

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
});
