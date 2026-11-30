/** files_with_matches ordering: newest first, names break ties, vanished files sort last. */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { sortFilesWithMatchesByMtime } from '../src/tools/grep-sort-files-with-matches-by-mtime';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'grep-mtime-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));

function file(name: string, seconds: number): string {
  const p = path.join(dir, name);
  fs.writeFileSync(p, name);
  fs.utimesSync(p, seconds, seconds);
  return p;
}

describe('sortFilesWithMatchesByMtime', () => {
  it('orders by modification time, then by name', () => {
    const older = file('a-older', 1_000);
    const tiedB = file('b-tied', 2_000);
    const tiedC = file('c-tied', 2_000);
    const newest = file('d-newest', 3_000);
    const gone = path.join(dir, 'e-gone');
    const input = [gone, tiedC, older, newest, tiedB].join('\n');
    assert.equal(sortFilesWithMatchesByMtime(input, false), [newest, tiedB, tiedC, older, gone].join('\n'));
    assert.equal(sortFilesWithMatchesByMtime(input, true), [older, tiedB, tiedC, newest, gone].join('\n'));
  });
});
