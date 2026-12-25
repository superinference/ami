import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { readFileCapped, READ_CHUNK_SIZE } from '../src/tools/read-edit-context';
import { toRgIgnoreGlob, toAnyDepthGlob, toGrepExcludeGlob, matchesReadIgnore } from '../src/tools/read-ignore';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'read-helpers-'));

describe('readFileCapped', () => {
  it('returns null for a missing file and rethrows other open errors', async () => {
    assert.equal(await readFileCapped(path.join(dir, 'missing'), 10), null);
    const sub = path.join(dir, 'nodir');
    fs.writeFileSync(sub, 'x');
    await assert.rejects(readFileCapped(path.join(sub, 'child'), 10));
  });
  it('reads a file larger than one chunk, and truncates past the cap', async () => {
    const p = path.join(dir, 'big');
    fs.writeFileSync(p, Buffer.alloc(READ_CHUNK_SIZE * 2 + 5, 97));
    const full = await readFileCapped(p, READ_CHUNK_SIZE * 4);
    assert.equal(full?.truncated, false);
    assert.equal(full?.buffer.length, READ_CHUNK_SIZE * 2 + 5);
    const cut = await readFileCapped(p, 100);
    assert.deepEqual({ t: cut?.truncated, n: cut?.buffer.length }, { t: true, n: 0 });
    fs.writeFileSync(path.join(dir, 'empty'), '');
    assert.equal((await readFileCapped(path.join(dir, 'empty'), 0))?.buffer.length, 0);
  });
});

describe('read-ignore globs', () => {
  it('converts and matches patterns', () => {
    assert.equal(toRgIgnoreGlob('*.env'), '!**/*.env');
    assert.equal(toAnyDepthGlob('/root.txt'), '/root.txt');
    assert.equal(toAnyDepthGlob('**/x'), '**/x');
    assert.equal(toGrepExcludeGlob('/a/b/*.key'), '*.key');
    assert.equal(toGrepExcludeGlob('**/secret'), 'secret');
    assert.equal(matchesReadIgnore('src\\conf\\.env', ['**/.env']), true);
    assert.equal(matchesReadIgnore('src/a/b.ts', ['/src/a/*.ts']), true);
    assert.equal(matchesReadIgnore('src/a/b.ts', ['*.md']), false);
  });
});
