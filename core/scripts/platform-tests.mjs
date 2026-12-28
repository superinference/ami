#!/usr/bin/env node
// ===========================================================================
// The tests worth running on every operating system, run there without coverage.
//
// A test is one of them when it names an operating system, or when it covers a module that
// handles media: those are where systems differ. The list is discovered
// from the test files, so a new test of that kind joins by itself.
//
// Usage: node scripts/platform-tests.mjs            (run them)
//        node scripts/platform-tests.mjs --list     (print them)
// ===========================================================================
import { readFileSync } from 'fs';
import { spawnSync } from 'child_process';
import { relative, resolve } from 'path';
import { fileURLToPath, pathToFileURL } from 'url';

const OS_NAMED = /process\.platform|\bwin32\b|\bdarwin\b|NodeJS\.Platform/;
/** Names of the modules that handle pictures and video. */
export const MEDIA_MODULES = /image|video|ffmpeg|media|png|jpe?g|gif|webp|bmp/;
const IMPORTS = /(?:\bfrom\s+|\bimport\s*\(\s*)['"](\.\.?\/[^'"]+)['"]/g;

/** Whether a test file's source says it should run on every system. `covers` names the modules where systems differ. */
export function isPlatformTest(source, covers = MEDIA_MODULES) {
  if (OS_NAMED.test(source)) return true;
  return [...source.matchAll(IMPORTS)].some(([, spec]) => spec.includes('/src/') && covers.test(spec.slice(spec.lastIndexOf('/') + 1)));
}

/** The files among `testFiles` to run on every system. */
export function platformTestFiles(testFiles, covers = MEDIA_MODULES, read = (file) => readFileSync(file, 'utf8')) {
  return testFiles.filter((file) => isPlatformTest(read(file), covers));
}

/** Run the platform tests of a tree built by `buildLayerTree`. Returns the exit status. */
export function runPlatformTests(built, env, covers = MEDIA_MODULES) {
  const chosen = new Set(platformTestFiles(built.testFiles, covers));
  const tests = built.testMjs.filter((_, i) => chosen.has(built.testFiles[i]));
  if (tests.length === 0) {
    console.error('No platform tests found: the discovery rule no longer matches anything.');
    return 1;
  }
  console.error(`ℹ ${tests.length} of ${built.testFiles.length} test files run on every system (${process.platform})`);
  const imports = built.nodeImports.flatMap((file) => ['--import', pathToFileURL(file).href]);
  // Relative paths: Windows limits how long a command line may be.
  const res = spawnSync(process.execPath, [...imports, '--test', '--test-isolation=process', '--test-concurrency=2', '--test-timeout=120000', ...tests.map((file) => relative(built.layer.base, file))], {
    cwd: built.layer.base,
    env,
    stdio: 'inherit',
  });
  return res.status ?? 1;
}

// Kept out of the top level: a test imports the functions above, and the build needs esbuild.
async function main() {
  const { LAYERS, buildLayerTree, ciChildEnv, walk } = await import('./esm-build.mjs');
  const layer = LAYERS.core;
  if (process.argv.includes('--list')) {
    const all = walk(resolve(layer.base, layer.testDir), (name) => layer.testFilter(name));
    for (const file of platformTestFiles(all)) console.log(relative(layer.base, file));
    return 0;
  }
  const built = await buildLayerTree('core');
  const status = runPlatformTests(built, ciChildEnv());
  built.cleanup();
  return status;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main().then((status) => process.exit(status));
}
