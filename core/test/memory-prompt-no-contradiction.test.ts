import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { MemoryManager } from '../src/memory';

// The memory section is sent on every turn. It used to tell the model to save "project
// conventions" in one block and, a block later, never to save conventions; and it said how
// to treat stale memories three times. Each rule must be stated once and must not contradict.
describe('auto-memory prompt section', () => {
  let tmp: string;
  beforeEach(() => { tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-mem-prompt-')); });
  afterEach(() => { fs.rmSync(tmp, { recursive: true, force: true }); });

  const section = (): string => new MemoryManager(tmp).getMemoryContext();

  it('does not tell the model to save project conventions while another rule forbids it', () => {
    const s = section();
    assert.match(s, /What NOT to save[\s\S]*conventions/i, 'the exclusion is present');
    assert.ok(!/###\s*When to save memories/.test(s), 'no second, conflicting "when to save" list');
    assert.ok(!/save[^.\n]*project conventions/i.test(s), 'nothing instructs saving project conventions');
  });

  it('states how to treat an old memory once, not three times', () => {
    const s = section();
    assert.ok(!/###\s*Memory freshness/.test(s), 'the duplicate freshness block is gone');
    assert.equal((s.match(/###\s*Before recommending from memory|## Before recommending from memory/g) ?? []).length, 1);
  });

  it('keeps the per-type save guidance (when_to_save) and the exclusions', () => {
    const s = section();
    assert.match(s, /<when_to_save>/);
    assert.match(s, /Memory types/);
  });
});
