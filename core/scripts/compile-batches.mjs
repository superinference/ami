/** Compiling a whole source and test tree with esbuild, a bounded number of files per call. */
import { build, stop } from 'esbuild';

/**
 * How many files one esbuild call compiles. It links each entry point against
 * everything else in the same call, so its memory grows with the square of that
 * number: a few thousand files in one call take gigabytes and run a Windows CI
 * machine out of memory.
 */
export const COMPILE_BATCH = 200;

/** Compiles `entryPoints` in batches, then ends the esbuild process so none of its memory outlives the build. */
export async function compileFiles(entryPoints, options, compile = build) {
  for (let i = 0; i < entryPoints.length; i += COMPILE_BATCH) {
    await compile({ ...options, entryPoints: entryPoints.slice(i, i + COMPILE_BATCH) });
  }
  await stop();
}
