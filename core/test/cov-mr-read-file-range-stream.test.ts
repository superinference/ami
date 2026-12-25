/**
 * The streaming reader (files at or above FAST_PATH_MAX_SIZE) with a final
 * line that has no newline and ends in CR: kept when it fits the byte budget,
 * flagged as truncated when it does not, with and without earlier lines.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { readFileInRange, FAST_PATH_MAX_SIZE } from '../src/tools/read-file-range';

let dir = '';
let file = '';
before(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-rfr-'));
  file = path.join(dir, 'big.txt');
  fs.writeFileSync(file, 'x'.repeat(FAST_PATH_MAX_SIZE) + '\n' + 'tail\r');
});
after(() => fs.rmSync(dir, { recursive: true, force: true }));

describe('streaming read with a trailing partial line', () => {
  it('drops the trailing line when it exceeds the budget', async () => {
    const r = await readFileInRange(file, 1, undefined, 3, undefined, { truncateOnByteLimit: true });
    assert.equal(r.content, '');
    assert.equal(r.truncatedByBytes, true);
  });
  it('keeps the trailing line (CR stripped) when it fits', async () => {
    const r = await readFileInRange(file, 1, undefined, 100, undefined, { truncateOnByteLimit: true });
    assert.equal(r.content, 'tail');
  });
  it('joins the trailing line after earlier selected lines', async () => {
    const r = await readFileInRange(file, 0, undefined, FAST_PATH_MAX_SIZE * 2, undefined, { truncateOnByteLimit: true });
    assert.ok(r.content.endsWith('\ntail'));
    assert.equal(r.lineCount, 2);
  });
});
