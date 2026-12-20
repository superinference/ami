/**
 * Workspace-aware TypeScript language-server launch.
 *
 * `typescript-language-server` drives the workspace's `typescript/lib/tsserver.js`.
 * TypeScript 7+ (the native compiler) ships NO `tsserver.js`, so the server exits
 * during `initialize` ("provides no tsserver.js"). TypeScript 7 serves LSP itself
 * through its native binary: `<pkg>/lib/tsc --lsp --stdio`. This resolver picks the
 * right launch per workspace and returns `null` when the default
 * (`typescript-language-server`) applies, so older workspaces are unaffected.
 */
import * as fs from 'fs';
import * as path from 'path';

export interface LspLaunch { command: string; args: string[] }

export interface NativeTsDeps {
  exists: (p: string) => boolean;
  platform: NodeJS.Platform;
  arch: string;
  /** Global `node_modules` directories to look in when the workspace has no TypeScript. */
  globalModuleDirs: () => string[];
}

/**
 * Where `npm install -g typescript` puts packages: npm's configured prefix, the prefix of the running
 * node (nvm and system installs keep node and npm together), and the prefix implied by each PATH entry.
 */
export function npmGlobalModuleDirs(
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
  execPath: string = process.execPath,
): string[] {
  const prefixes: string[] = [];
  const fromEnv = env.NPM_CONFIG_PREFIX ?? env.npm_config_prefix;
  if (fromEnv) prefixes.push(fromEnv);
  prefixes.push(platform === 'win32' ? path.dirname(execPath) : path.dirname(path.dirname(execPath)));
  for (const dir of (env.PATH ?? '').split(path.delimiter).filter(Boolean)) {
    prefixes.push(platform === 'win32' ? dir : path.dirname(dir));
  }
  const dirs = prefixes.map((p) => (platform === 'win32' ? path.join(p, 'node_modules') : path.join(p, 'lib', 'node_modules')));
  return [...new Set(dirs)];
}

const defaultDeps: NativeTsDeps = {
  exists: (p) => fs.existsSync(p),
  platform: process.platform,
  arch: process.arch,
  globalModuleDirs: () => npmGlobalModuleDirs(),
};

/** The native binary for the TypeScript package at `tsDir`, hoisted beside it or nested inside it. */
function nativeBinary(tsDir: string, deps: NativeTsDeps): string | null {
  const exe = deps.platform === 'win32' ? 'tsc.exe' : 'tsc';
  const rel = path.join('@typescript', `typescript-${deps.platform}-${deps.arch}`, 'lib', exe);
  for (const candidate of [path.join(path.dirname(tsDir), rel), path.join(tsDir, 'node_modules', rel)]) {
    if (deps.exists(candidate)) return candidate;
  }
  return null;
}

/** The launch for one TypeScript package: native for TS 7+, null (keep typescript-language-server) for classic. */
function launchFor(tsDir: string, deps: NativeTsDeps): LspLaunch | null {
  // A classic TypeScript (has tsserver.js) → keep typescript-language-server.
  if (deps.exists(path.join(tsDir, 'lib', 'tsserver.js'))) return null;
  const native = nativeBinary(tsDir, deps);
  return native ? { command: native, args: ['--lsp', '--stdio'] } : null;
}

export function resolveNativeTypescriptLaunch(
  cwd: string,
  deps: NativeTsDeps = defaultDeps,
): LspLaunch | null {
  let dir = path.resolve(cwd);
  for (;;) {
    const tsDir = path.join(dir, 'node_modules', 'typescript');
    if (deps.exists(path.join(tsDir, 'package.json'))) return launchFor(tsDir, deps);
    const parent = path.dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  // No TypeScript in the workspace: a global install (a clean machine's `npm install -g typescript`).
  for (const modules of deps.globalModuleDirs()) {
    const tsDir = path.join(modules, 'typescript');
    if (deps.exists(path.join(tsDir, 'package.json'))) return launchFor(tsDir, deps);
  }
  return null;
}
