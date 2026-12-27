// readFileInRange's streaming path (non-regular file: a FIFO) with a final
// unterminated line over the byte budget and an abort signal, and readFileRange
// on a file whose reported size exceeds its content (short read ends the loop).
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { execFileSync } from 'child_process';
import { readFileInRange, readFileRange } from '../src/tools/read-file-range';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mz3-rfr-'));

/** A FIFO fed in separate writes, so the reader sees one chunk per piece. */
function fifoWith(name: string, pieces: string[]): string {
  const p = path.join(dir, name);
  execFileSync('mkfifo', [p]);
  // Opening the write end blocks until the reader opens, so do it asynchronously.
  const w = fs.createWriteStream(p);
  const next = (i: number): void => {
    if (i === pieces.length - 1) { w.end(pieces[i]); return; }
    w.write(pieces[i], () => setTimeout(() => next(i + 1), 30));
  };
  next(0);
  return p;
}

const hasMkfifo = (() => { try { execFileSync('which', ['mkfifo']); return true; } catch { return false; } })();

describe('readFileInRange streaming path', { skip: !hasMkfifo }, () => {
  it('keeps a final unterminated line split across chunks when it fits', async () => {
    const p = fifoWith('a.fifo', ['abcde\nxx', 'x\r']);
    const ac = new AbortController();
    const r = await readFileInRange(p, 0, undefined, 10, ac.signal, { truncateOnByteLimit: true });
    assert.equal(r.content, 'abcde\nxxx');
    assert.ok(!r.truncatedByBytes);
  });

  it('drops a final unterminated line that does not fit the byte budget', async () => {
    const p = fifoWith('b.fifo', ['abcde\nxxx', 'xxx']);
    const r = await readFileInRange(p, 0, undefined, 10, undefined, { truncateOnByteLimit: true });
    assert.equal(r.content, 'abcde');
    assert.equal(r.truncatedByBytes, true);
  });
});

describe('readFileRange short read', () => {
  const sysFile = '/sys/kernel/mm/transparent_hugepage/enabled';
  it('stops when the file yields fewer bytes than its reported size', { skip: !fs.existsSync(sysFile) }, async () => {
    const r = await readFileRange(sysFile, 0, 1 << 20);
    assert.ok(r);
    assert.ok(r.bytesRead < r.bytesTotal);
    assert.equal(r.content.length > 0, true);
  });
});
