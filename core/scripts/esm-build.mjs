// ===========================================================================
// Native-ESM test build for the core package.
//
// Ported from superinference/ui scripts/esm-build.mjs, trimmed to the single
// self-contained `core` layer. core is HEADLESS (no ink/react), so unlike the UI
// layers it needs no runtime mock — just compile src + tests to native ESM.
//
// Why native ESM and not `node --import tsx`: tsx transpiles to CommonJS, whose
// CJS-interop helpers (__toESM, __copyProps, …) inject branch arms no test can
// reach, capping measured branch coverage well below the real source. Compiling
// to native ESM removes those helpers so branch coverage reflects the true source.
// ===========================================================================
import { build, stop } from 'esbuild';
import { readFileSync, writeFileSync, readdirSync, rmSync, existsSync, mkdirSync, symlinkSync } from 'fs';
import { join, relative, dirname, resolve as resolvePath } from 'path';
import { fileURLToPath } from 'url';

// Package root (the dir holding src/, test/, node_modules/, package.json).
export const ROOT = fileURLToPath(new URL('..', import.meta.url)).replace(/[\\/]$/, '');

/** Windows lets anyone make a junction; a directory symlink needs extra rights there. */
const DIRECTORY_LINK = process.platform === 'win32' ? 'junction' : 'dir';

/** A file's name, from a path written with either separator. */
export const baseName = (file) => file.split(/[\\/]/).pop();

/**
 * The lines every compiled file starts with: `require`, and `__filename`/`__dirname` as they
 * were for the source, outside the build folder.
 */
export const sourceFileBanner = (buildDirName) =>
  "const __filename=__fu(import.meta.url).replace(/([\\\\/])" + buildDirName.replace(/\./g, '\\.') + "[\\\\/]/,'$1');";


// Single layer. `base` is the build root; `srcDirs` are compiled for coverage;
// `testDir` supplies the test entry points; `coverageInclude` scopes the report.
export const LAYERS = {
  core: {
    base: ROOT,
    srcDirs: ['src'],
    testDir: 'test',
    incompatible: new Set([]),
    testFilter: (f) => f.endsWith('.test.ts'),
    coverageInclude: ['src/'],
    nodeImports: ['test/preload-catalog.ts'],
  },
};

export function walk(dir, filter, acc = []) {
  for (const e of readdirSync(dir, { withFileTypes: true })) {
    const p = join(dir, e.name);
    if (e.isDirectory()) walk(p, filter, acc);
    else if (filter(e.name)) acc.push(p);
  }
  return acc;
}

const isCompilable = (n) => (n.endsWith('.ts') || n.endsWith('.tsx')) && !n.endsWith('.d.ts');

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

/**
 * Compile the layer's src + tests to native ESM and return everything callers
 * need to run them. Pure build; does not spawn node. Call cleanup() when done.
 *
 * @param {string} layerName  core
 * @param {{shardIdx?: number, shardTotal?: number, includeIncompatible?: boolean}} [opts]
 */
export async function buildLayerTree(layerName, opts = {}) {
  const layer = LAYERS[layerName];
  if (!layer) throw new Error(`Unknown layer: ${layerName}`);
  const shardIdx = opts.shardIdx ?? 0;
  const shardTotal = opts.shardTotal ?? 0;

  // Unique build dir per process so concurrent runs don't clobber each other.
  const BUILD_DIRNAME = `.esm-build-${process.pid}`;
  const outRoot = join(layer.base, BUILD_DIRNAME);
  rmSync(outRoot, { recursive: true, force: true });

  const srcFiles = [...layer.srcDirs, ...(layer.extraCompileDirs ?? [])]
    .map((d) => join(layer.base, d))
    .filter((d) => existsSync(d))
    .flatMap((d) => walk(d, isCompilable));
  const incompatible = layer.incompatible ?? new Set();
  const includeIncompatible = opts.includeIncompatible ?? false;
  const allTestTs = walk(join(layer.base, layer.testDir), isCompilable);
  const allTestFiles = allTestTs.filter(
    (f) => layer.testFilter(baseName(f)) && (includeIncompatible || !incompatible.has(baseName(f))));
  const testFiles = shardTotal > 0
    ? allTestFiles.filter((_, i) => (i % shardTotal) + 1 === shardIdx)
    : allTestFiles;

  await compileFiles([...srcFiles, ...allTestTs], {
    outbase: layer.base,
    outdir: outRoot,
    format: 'esm',
    platform: 'node',
    target: 'node26',
    bundle: false,
    sourcemap: 'inline',
    outExtension: { '.js': '.mjs' },
    banner: {
      js:
        "import{createRequire as __cr}from'module';import{fileURLToPath as __fu}from'url';import{dirname as __dn}from'path';" +
        "const require=__cr(import.meta.url);" +
        sourceFileBanner(BUILD_DIRNAME) +
        "const __dirname=__dn(__filename);",
    },
    logLevel: 'error',
  });

  // Rewrite relative import/export/dynamic-import AND lazy require() specifiers to
  // .mjs so both static ESM resolution and createRequire find the compiled files.
  const REL = /(\bfrom\s*['"])(\.\.?\/[^'"]+?)(['"])/g;
  const DYN = /(\bimport\s*\(\s*['"])(\.\.?\/[^'"]+?)(['"]\s*\))/g;
  const REQ = /(\brequire\s*\(\s*['"])(\.\.?\/[^'"]+?)(['"]\s*\))/g;
  // Bare side-effect imports (`import './x';`) — e.g. the evaluation-order-preserving
  // imports a move-only module split leaves behind.
  const SIDE = /(\bimport\s*['"])(\.\.?\/[^'"]+?)(['"])/g;
  for (const f of walk(outRoot, (n) => n.endsWith('.mjs'))) {
    const fileDir = dirname(f);
    const addExt = (m, a, spec, c) => {
      if (spec.endsWith('.mjs') || spec.endsWith('.json')) return m;
      const extRewritten = spec.replace(/\.(jsx?|tsx?)$/, '.mjs');
      if (extRewritten !== spec) return `${a}${extRewritten}${c}`;
      const abs = resolvePath(fileDir, spec);
      if (existsSync(abs + '.mjs')) return `${a}${spec}.mjs${c}`;
      if (existsSync(resolvePath(abs, 'index.mjs'))) return `${a}${spec}/index.mjs${c}`;
      return `${a}${spec}.mjs${c}`;
    };
    let s = readFileSync(f, 'utf8');
    s = s.replace(REL, addExt).replace(DYN, addExt).replace(REQ, addExt).replace(SIDE, addExt);
    writeFileSync(f, s);
  }

  // Mirror the package's node_modules into the build tree so a compiled .mjs
  // resolves bare specifiers exactly as its original .ts would.
  {
    const realNm = join(layer.base, 'node_modules');
    const linkNm = join(outRoot, 'node_modules');
    if (existsSync(realNm) && !existsSync(linkNm)) {
      mkdirSync(dirname(linkNm), { recursive: true });
      symlinkSync(realNm, linkNm, DIRECTORY_LINK);
    }
  }

  const catalogData = join(layer.base, 'test/fixture-catalog');
  const catalogLink = join(outRoot, 'test/fixture-catalog');
  if (existsSync(catalogData) && !existsSync(catalogLink)) {
    mkdirSync(dirname(catalogLink), { recursive: true });
    symlinkSync(catalogData, catalogLink, DIRECTORY_LINK);
  }

  const testMjs = testFiles.map(
    (f) => join(outRoot, relative(layer.base, f)).replace(/\.ts$/, '.mjs'));
  const nodeImports = (layer.nodeImports ?? []).map((p) => {
    const tsPath = join(layer.base, p);
    if (p.endsWith('.ts')) {
      return join(outRoot, relative(layer.base, tsPath)).replace(/\.ts$/, '.mjs');
    }
    return tsPath;
  });

  return {
    layer,
    outRoot,
    BUILD_DIRNAME,
    srcFiles,
    testFiles,
    testMjs,
    nodeImports,
    cleanup: () => rmSync(outRoot, { recursive: true, force: true }),
  };
}

/**
 * Child-process env pinned to the CI terminal-color baseline so local runs
 * reproduce GitHub Actions results.
 */
export function ciChildEnv() {
  const env = { ...process.env, NODE_OPTIONS: '--max-old-space-size=8192', TERM: 'dumb' };
  delete env.COLORTERM;
  delete env.FORCE_COLOR;
  return env;
}
