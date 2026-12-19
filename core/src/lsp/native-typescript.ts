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
}

const defaultDeps: NativeTsDeps = {
  exists: (p) => fs.existsSync(p),
  platform: process.platform,
  arch: process.arch,
};

export function resolveNativeTypescriptLaunch(
  cwd: string,
  deps: NativeTsDeps = defaultDeps,
): LspLaunch | null {
  let dir = path.resolve(cwd);
  for (;;) {
    const tsDir = path.join(dir, 'node_modules', 'typescript');
    if (deps.exists(path.join(tsDir, 'package.json'))) {
      // A classic TypeScript (has tsserver.js) → keep typescript-language-server.
      if (deps.exists(path.join(tsDir, 'lib', 'tsserver.js'))) return null;
      const exe = deps.platform === 'win32' ? 'tsc.exe' : 'tsc';
      const native = path.join(
        dir, 'node_modules', '@typescript', `typescript-${deps.platform}-${deps.arch}`, 'lib', exe,
      );
      return deps.exists(native) ? { command: native, args: ['--lsp', '--stdio'] } : null;
    }
    const parent = path.dirname(dir);
    if (parent === dir) return null;
    dir = parent;
  }
}
