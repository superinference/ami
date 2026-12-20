import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as path from 'node:path';
import { resolveNativeTypescriptLaunch, type NativeTsDeps } from '../src/lsp/native-typescript';

// A clean machine gets TypeScript 7 from `npm install -g typescript`: the package lives in the global
// node_modules (no workspace copy) and its native binary is NESTED under it. The resolver only looked in
// the workspace's node_modules, so ami fell back to typescript-language-server, which exits on TS 7
// ("provides no tsserver.js"), and the LSP tool answered "No LSP server available".
const G = '/g/lib/node_modules';
const nativeBin = (pkgDir: string): string => path.join(pkgDir, 'node_modules', '@typescript', 'typescript-linux-x64', 'lib', 'tsc');

function deps(files: string[], globalDirs: string[] = [G]): NativeTsDeps {
  const set = new Set(files);
  return { exists: (p) => set.has(p), platform: 'linux', arch: 'x64', globalModuleDirs: () => globalDirs };
}

describe('native TypeScript 7 launch outside the workspace', () => {
  it('finds a native binary nested under the workspace typescript package', () => {
    const ts = '/ws/node_modules/typescript';
    const d = deps([path.join(ts, 'package.json'), nativeBin(ts)]);
    assert.deepEqual(resolveNativeTypescriptLaunch('/ws/src', d), { command: nativeBin(ts), args: ['--lsp', '--stdio'] });
  });

  it('falls back to a global TypeScript 7 when the workspace has none', () => {
    const ts = path.join(G, 'typescript');
    const d = deps([path.join(ts, 'package.json'), nativeBin(ts)]);
    assert.deepEqual(resolveNativeTypescriptLaunch('/ws', d), { command: nativeBin(ts), args: ['--lsp', '--stdio'] });
  });

  it('keeps typescript-language-server for a classic global TypeScript', () => {
    const ts = path.join(G, 'typescript');
    const d = deps([path.join(ts, 'package.json'), path.join(ts, 'lib', 'tsserver.js')]);
    assert.equal(resolveNativeTypescriptLaunch('/ws', d), null);
  });

  it('prefers the workspace over a global install', () => {
    const wsTs = '/ws/node_modules/typescript';
    const gTs = path.join(G, 'typescript');
    const d = deps([path.join(wsTs, 'package.json'), path.join(wsTs, 'lib', 'tsserver.js'), path.join(gTs, 'package.json'), nativeBin(gTs)]);
    assert.equal(resolveNativeTypescriptLaunch('/ws', d), null);
  });

  it('is null with no TypeScript anywhere, or a global one without a native binary', () => {
    assert.equal(resolveNativeTypescriptLaunch('/ws', deps([])), null);
    const ts = path.join(G, 'typescript');
    assert.equal(resolveNativeTypescriptLaunch('/ws', deps([path.join(ts, 'package.json')])), null);
  });
});
