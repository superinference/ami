// Defensive fallbacks that only a filesystem or process race reaches: a link that
// vanishes before readlink, a file whose stat fails after it was read, a `ps`
// that prints nothing, and a non-string directory for the PATH check.
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { createRequire, syncBuiltinESMExports } from 'node:module';
import { mock } from 'node:test';
import { hashPluginTree } from '../src/plugins-hash-plugin-tree';
import { getProcessCommand } from '../src/session-session-diff-tracker';
import { isDirOnPath } from '../src/reference-journal-persist-positive-capability';

const req = createRequire(import.meta.url);
const realFs = req('fs') as typeof fs;
const realCp = req('child_process') as typeof import('node:child_process');

function patch(target: object, name: string, impl: (...a: never[]) => unknown): () => void {
  const m = mock.method(target as never, name as never, impl as never);
  syncBuiltinESMExports();
  return () => { (m as unknown as { mock: { restore(): void } }).mock.restore(); syncBuiltinESMExports(); };
}

const dirs: string[] = [];
after(() => { for (const d of dirs) fs.rmSync(d, { recursive: true, force: true }); });

describe('hashPluginTree race fallbacks', () => {
  it('hashes an unreadable link as empty and an unstat-able file with mode 0', () => {
    const tree = fs.mkdtempSync(path.join(os.tmpdir(), 'core4-hash-'));
    dirs.push(tree);
    for (const n of ['m', 'b', 'x', 'a', 'q', 'c']) fs.writeFileSync(path.join(tree, n), n);
    fs.symlinkSync('target', path.join(tree, 'link'));
    const clean = hashPluginTree(tree);
    const restoreLink = patch(realFs, 'readlinkSync', () => { throw new Error('gone'); });
    const restoreStat = patch(realFs, 'statSync', () => { throw new Error('gone'); });
    let raced: string;
    try {
      raced = hashPluginTree(tree);
    } finally {
      restoreStat();
      restoreLink();
    }
    assert.notEqual(raced, clean);
    assert.equal(hashPluginTree(tree), clean);
  });
});

describe('getProcessCommand', () => {
  it('empty ps output means unknown', () => {
    const restore = patch(realCp, 'execSync', () => '  \n');
    try {
      assert.equal(getProcessCommand(4242), null);
    } finally {
      restore();
    }
  });

  it('asks PowerShell on Windows', () => {
    const seen: string[] = [];
    const restore = patch(realCp, 'execSync', ((cmd: string) => { seen.push(cmd); return 'node app.js\n'; }) as never);
    const desc = Object.getOwnPropertyDescriptor(process, 'platform')!;
    Object.defineProperty(process, 'platform', { value: 'win32' });
    try {
      assert.equal(getProcessCommand(4242), 'node app.js');
    } finally {
      Object.defineProperty(process, 'platform', desc);
      restore();
    }
    assert.match(seen[0]!, /^powershell\.exe .*ProcessId=4242/);
  });
});

describe('isDirOnPath', () => {
  it('a directory path.resolve rejects is compared as given', () => {
    assert.equal(isDirOnPath(42 as unknown as string, { PATH: '/usr/bin' }, 'linux'), false);
  });
});
