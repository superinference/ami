import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spillToolText } from '../src/tools/spill-output.ts';
import { isPathWithinRoots } from '../src/tools/scoped-permissions.ts';
import { projectStateDir } from '../src/reference-journal.ts';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sz-spill-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));

test('spill never splits a surrogate pair at either boundary', () => {
  const text = '\u{1F600}'.repeat(4000);
  for (let limit = 600; limit < 640; limit++) {
    const out = spillToolText(dir, 'sz', text, limit);
    assert.ok(!/[\uD800-\uDBFF](?![\uDC00-\uDFFF])/.test(out), `lone high at ${limit}`);
    assert.ok(!/(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(out), `lone low at ${limit}`);
  }
});

test('spill with read-back opts but no persisted file keeps the compact banner', () => {
  const proj = fs.mkdtempSync(path.join(dir, 'proj-'));
  const target = projectStateDir(proj, 'tool-results');
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.writeFileSync(target, 'not a directory');
  const out = spillToolText(proj, 'sz', 'y'.repeat(5000), 1000, { maxReadLength: 100 });
  assert.match(out, /could not persist|omitted/);
});

test('spill with read-back opts on a persisted file', () => {
  const out = spillToolText(dir, 'sz', 'z'.repeat(50_000), 8000, { formatDescription: 'plain text' });
  assert.match(out, /persisted/);
});

test('relative path without baseDir resolves against process.cwd()', () => {
  assert.equal(isPathWithinRoots('a/b.txt', [process.cwd()]), true);
  assert.equal(isPathWithinRoots('a/b.txt', [path.join(process.cwd(), 'zz')]), false);
});
