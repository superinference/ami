/** The parent-directory walks must terminate at the filesystem root. */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { MemoryManager } from '../src/memory';

let home = '';
let saved: Record<string, string | undefined> = {};
beforeEach(() => {
  home = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-memroot-'));
  saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = home;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(home, 'data');
});
afterEach(() => {
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(home, { recursive: true, force: true });
});

describe('instruction discovery from the filesystem root', () => {
  it('visits the root once and stops', async () => {
    const memory = new MemoryManager(path.parse(home).root);
    assert.doesNotThrow(() => memory.loadProjectInstructions());
    const diagnosed = memory.buildMemoryDiagnostics().map((d) => `${d.file}:${d.message}`);
    assert.equal(new Set(diagnosed).size, diagnosed.length, 'no directory is reported twice');
    const sources = (await memory.collectInstructionSources()).map((s) => s.path);
    assert.equal(new Set(sources).size, sources.length, 'no directory is visited twice');
  });
});
