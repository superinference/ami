/**
 * file_edit: LSP baseline rejection swallowed, edits without new_string, a
 * replace_all write failure, an unreadable file in edit mode, a /dev refusal,
 * verifyWriteTarget on a symlink loop, the stale re-check of a deleted file and
 * the JSON settings validators.
 */
import { describe, it, beforeEach, afterEach, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { peekLSPClient } from '../src/lsp/client';
import { fileEditTool, lspHooks, fileHistoryHooks } from '../src/tools/file-edit';
import { fileReadTool } from '../src/tools/file-read';
import { verifyWriteTarget } from '../src/tools/file-edit-verify-write-target';
import { recheckStaleBeforeWrite, collectPermissionRuleWarnings, validateAmiSettingsSchema } from '../src/tools/file-edit-edit-modes';
import { getFileCache } from '../src/file-cache';
import type { ToolContext } from '../src/types';

let tmpDir = '';
const ctx = (o: Partial<ToolContext> = {}): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal, ...o });
const savedLsp = { ...lspHooks };
const savedHistory = { ...fileHistoryHooks };
const nonRootPosix = process.platform !== 'win32' && process.getuid?.() !== 0;

beforeEach(() => {
  tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'si-fe-seam-')));
  getFileCache(tmpDir).clear();
});
afterEach(() => {
  Object.assign(lspHooks, savedLsp);
  Object.assign(fileHistoryHooks, savedHistory);
  fs.rmSync(tmpDir, { recursive: true, force: true });
});
after(() => { peekLSPClient()?.shutdown(); });

async function readFirst(p: string, c: ToolContext): Promise<void> {
  await fileReadTool.execute({ file_path: p }, c);
}

describe('file_edit LSP and edit arms', () => {
  it('swallows a rejected LSP pre-edit baseline', async () => {
    let asked = false;
    lspHooks.getClient = () => ({
      diagnostics: { beforeFileEdited: () => { asked = true; return Promise.reject(new Error('lsp down')); } },
      notifyDidChange: async () => {},
      notifyDidSave: async () => {},
    });
    const f = path.join(tmpDir, 'a.ts');
    fs.writeFileSync(f, 'const a = 1;\n');
    const c = ctx({ filesRead: new Set() });
    await readFirst(f, c);
    const r = await fileEditTool.execute({ file_path: f, old_string: 'a = 1', new_string: 'a = 2' }, c);
    assert.equal(r.isError, undefined, r.output);
    assert.equal(asked, true);
    assert.equal(fs.readFileSync(f, 'utf-8'), 'const a = 2;\n');
  });

  it('an edits entry without new_string deletes the match (code and markdown files)', async () => {
    for (const name of ['b.ts', 'b.md']) {
      const f = path.join(tmpDir, name);
      fs.writeFileSync(f, 'keep drop keep\n');
      const c = ctx({ filesRead: new Set(), detachedMode: true });
      await readFirst(f, c);
      const r = await fileEditTool.execute({ file_path: f, edits: [{ old_string: ' drop' }] }, c);
      assert.notEqual(r.isError, true, r.output);
      assert.equal(fs.readFileSync(f, 'utf-8'), 'keep keep\n');
    }
  });

  it('reports a replace_all write failure', async (t) => {
    if (!nonRootPosix) { t.skip('needs non-root posix'); return; }
    const dir = path.join(tmpDir, 'ro');
    fs.mkdirSync(dir);
    const f = path.join(dir, 'c.txt');
    fs.writeFileSync(f, 'x x x\n');
    const c = ctx({ filesRead: new Set(), detachedMode: true });
    await readFirst(f, c);
    fileHistoryHooks.track = async () => { fs.chmodSync(f, 0o400); fs.chmodSync(dir, 0o500); };
    const r = await fileEditTool.execute({ file_path: f, old_string: 'x', new_string: 'y', replace_all: true }, c);
    fs.chmodSync(dir, 0o700);
    assert.equal(r.isError, true);
    assert.match(r.output, /Error writing file/);
    assert.equal(fs.readFileSync(f, 'utf-8'), 'x x x\n');
  });

  it('an unreadable file in edit mode names the errno without a separate location', async (t) => {
    if (!nonRootPosix) { t.skip('needs non-root posix'); return; }
    const f = path.join(tmpDir, 'd.txt');
    fs.writeFileSync(f, 'hello\n');
    const c = ctx({ filesRead: new Set(), detachedMode: true });
    await readFirst(f, c);
    fs.chmodSync(f, 0o000);
    const r = await fileEditTool.execute({ file_path: f, old_string: 'hello', new_string: 'bye' }, c);
    fs.chmodSync(f, 0o600);
    assert.equal(r.isError, true);
    assert.match(r.output, /cannot be read \(EACCES\)/);
    assert.equal(r.output.includes('(at "'), false);
  });

  it('refuses a relative path that resolves to a /dev device before writing', async (t) => {
    if (!nonRootPosix || process.platform !== 'linux') { t.skip('needs non-root linux'); return; }
    const r = await fileEditTool.execute({ file_path: 'tcp/127.0.0.1/9', old_string: 'a', new_string: 'x' }, { cwd: '/dev', abortSignal: new AbortController().signal, detachedMode: true });
    assert.equal(r.isError, true);
    assert.match(r.output, /Cannot edit device or special file/);
  });
});

describe('verifyWriteTarget', () => {
  it('refuses a symlink loop it cannot resolve', (t) => {
    if (process.platform === 'win32') { t.skip('posix symlinks'); return; }
    const a = path.join(tmpDir, 'loop-a');
    const b = path.join(tmpDir, 'loop-b');
    fs.symlinkSync(b, a);
    fs.symlinkSync(a, b);
    const err = verifyWriteTarget(a, tmpDir);
    assert.match(err ?? '', /cannot verify write target/);
  });
});

describe('edit-mode helpers', () => {
  it('recheckStaleBeforeWrite reports a file deleted since it was read', async () => {
    const f = path.join(tmpDir, 'gone.txt');
    fs.writeFileSync(f, 'v1\n');
    const c = ctx({ filesRead: new Set() });
    await readFirst(f, c);
    fs.unlinkSync(f);
    const r = recheckStaleBeforeWrite(f, 'editing', c);
    assert.equal(r?.isError, true);
  });
  it('collectPermissionRuleWarnings ignores non-object shapes', () => {
    assert.deepEqual(collectPermissionRuleWarnings(null), []);
    assert.deepEqual(collectPermissionRuleWarnings([]), []);
    assert.deepEqual(collectPermissionRuleWarnings({ permissions: [] }), []);
  });
  it('validateAmiSettingsSchema lists an unknown key with no close match', () => {
    const p = path.join(tmpDir, '.ami', 'config.json');
    const r = validateAmiSettingsSchema(p, '{}', { qqqqzzzzxxxx: 1 });
    assert.equal(r?.isError, true);
    assert.match(r?.output ?? '', /unknown key "qqqqzzzzxxxx"/);
    assert.equal((r?.output ?? '').includes('did you mean'), false);
  });
});

describe('file_edit batch whose edits cancel out', () => {
  it('reports the batch without a line location when the net change is empty', async () => {
    const f = path.join(tmpDir, 'n.ts');
    fs.writeFileSync(f, 'abc\n');
    const c = ctx({ filesRead: new Set(), detachedMode: true });
    await readFirst(f, c);
    const r = await fileEditTool.execute({ file_path: f, edits: [{ old_string: 'ab', new_string: 'a' }, { old_string: 'c', new_string: 'bc' }] }, c);
    assert.match(r.output, /\[edit: n\.ts, \+0 -0\]/);
    assert.equal(fs.readFileSync(f, 'utf-8'), 'abc\n');
  });
});
