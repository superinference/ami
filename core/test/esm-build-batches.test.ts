import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { COMPILE_BATCH, compileFiles } from '../scripts/esm-build.mjs';

describe('the test tree is compiled in batches', () => {
  it('gives esbuild every file once, never more than one batch at a time', async () => {
    const files = Array.from({ length: COMPILE_BATCH * 2 + 3 }, (_, i) => `f${i}.ts`);
    const calls: Array<{ entryPoints: string[]; outdir: string }> = [];
    await compileFiles(files, { outdir: 'out' }, async (o: { entryPoints: string[]; outdir: string }) => { calls.push(o); });
    assert.deepEqual(calls.map((c) => c.entryPoints.length), [COMPILE_BATCH, COMPILE_BATCH, 3]);
    assert.deepEqual(calls.flatMap((c) => c.entryPoints), files);
    assert.ok(calls.every((c) => c.outdir === 'out'));
  });
});
