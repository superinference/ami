import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { buildMemoryDiagnostics, buildMemoryIndexDiagnostics } from '../src/memory-build-memory-diagnostics';

describe('memory index health', () => {
  let dir: string;
  beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-mem-index-')); });
  afterEach(() => { fs.rmSync(dir, { recursive: true, force: true }); });
  const write = (body: string) => fs.writeFileSync(path.join(dir, 'MEMORY.md'), body);
  const entry = (i: number, len: number) => `- [Entry ${i}](e${i}.md) — ${'x'.repeat(Math.max(0, len - 24))}`;

  it('a short, tidy index raises nothing', () => {
    write(Array.from({ length: 30 }, (_, i) => entry(i, 90)).join('\n'));
    assert.deepEqual(buildMemoryIndexDiagnostics(dir), []);
  });

  it('a missing index raises nothing', () => {
    assert.deepEqual(buildMemoryIndexDiagnostics(dir), []);
  });

  it('warns when most entries are far longer than a one-line pointer (the sent-every-turn cost)', () => {
    // 40 entries × ~230 chars: under the byte cap, but each is a paragraph, not a pointer.
    write(Array.from({ length: 40 }, (_, i) => entry(i, 230)).join('\n'));
    const diags = buildMemoryIndexDiagnostics(dir);
    assert.equal(diags.length, 1);
    assert.match(diags[0].message, /40 of 40 entries in .*MEMORY\.md are longer than ~150 chars \(longest 2\d\d\)/);
    assert.match(diags[0].message, /one short line/);
  });

  it('does not nag about a handful of long entries in an otherwise tidy index', () => {
    write([...Array.from({ length: 40 }, (_, i) => entry(i, 90)), ...Array.from({ length: 3 }, (_, i) => entry(100 + i, 230))].join('\n'));
    assert.deepEqual(buildMemoryIndexDiagnostics(dir), []);
  });

  it('warns when the index nears its byte cap, and says how full it is', () => {
    // ~97 entries × ~226 bytes ≈ 21.9 KB: a real-world index at 88% of the 25,000-byte cap.
    write(Array.from({ length: 97 }, (_, i) => entry(i, 226)).join('\n'));
    const diags = buildMemoryIndexDiagnostics(dir);
    const near = diags.find(d => /of the 25,000-byte cap/.test(d.message));
    assert.ok(near, diags.map(d => d.message).join('\n'));
    assert.match(near!.message, /\(8\d% of the 25,000-byte cap\)/);
    assert.match(near!.message, /entries past the cap are cut/);
  });

  it('warns when the index nears its line cap even if the bytes are small', () => {
    write(Array.from({ length: 170 }, (_, i) => `- [e${i}](e${i}.md) — hook`).join('\n'));
    const diags = buildMemoryIndexDiagnostics(dir);
    assert.equal(diags.length, 1);
    assert.match(diags[0].message, /170 lines \(cap 200\)/);
  });

  it('is part of the /doctor memory diagnostics, stamped like the others', () => {
    write(Array.from({ length: 40 }, (_, i) => entry(i, 230)).join('\n'));
    const all = buildMemoryDiagnostics({ memoryDir: dir, instructionFiles: [], isAutoManagedMemoryFile: () => true });
    assert.equal(all.length, 1);
    assert.equal(all[0].managed, true);
    assert.equal(all[0].file, path.join(dir, 'MEMORY.md'));
  });
});

describe('memory index health: unreadable index', () => {
  it('raises nothing when MEMORY.md is a directory rather than a file', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-mem-index-dir-'));
    try {
      fs.mkdirSync(path.join(dir, 'MEMORY.md'));
      assert.deepEqual(buildMemoryIndexDiagnostics(dir), []);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
  it('raises nothing when the index cannot be stat-ed', () => {
    const boom = (() => { throw new Error('EIO'); }) as unknown as typeof fs.statSync;
    assert.deepEqual(buildMemoryIndexDiagnostics('/nonexistent-dir', boom), []);
  });
});
