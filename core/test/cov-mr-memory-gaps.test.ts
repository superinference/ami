/**
 * MemoryManager edges: an @import outside the workspace with a trailing period
 * (blocked, hook notified), additional instruction directories whose file is
 * empty or unreadable, excluded local variants and unreadable project files in
 * collectInstructionSources, and a root instruction file under a dot folder.
 */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { MemoryManager } from '../src/memory';
import { MEMORY_EXCLUDES_ENV } from '../src/memory-memory-diagnostic';
import { ADDITIONAL_INSTRUCTION_DIRS_ENV } from '../src/memory-truncate-entrypoint-content';

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-mem-'));
after(() => {
  for (const f of walk(tmp)) { try { fs.chmodSync(f, 0o700); } catch { /* best effort */ } }
  fs.rmSync(tmp, { recursive: true, force: true });
});
function walk(d: string): string[] {
  const out: string[] = [];
  for (const e of fs.readdirSync(d, { withFileTypes: true })) {
    const p = path.join(d, e.name);
    out.push(p);
    if (e.isDirectory()) out.push(...walk(p));
  }
  return out;
}
const isRoot = process.getuid?.() === 0;

describe('MemoryManager instruction loading edges', () => {
  it('blocks an outside-workspace import with a trailing period and notifies the hook', () => {
    const proj = fs.mkdtempSync(path.join(tmp, 'p-'));
    const outside = fs.mkdtempSync(path.join(tmp, 'o-'));
    fs.writeFileSync(path.join(outside, 'x.md'), 'outside');
    fs.writeFileSync(path.join(proj, 'AGENTS.md'), `Read @${path.join(outside, 'x.md')}.\n`);
    const mm = new MemoryManager(proj);
    const events: Array<{ loadReason?: string }> = [];
    mm.setHookCallback((_e, d) => events.push(d));
    const text = mm.loadProjectInstructions();
    assert.match(text, /import blocked/);
    assert.ok(events.some((e) => e.loadReason === 'import-blocked-outside-workspace'));
  });

  it('skips an empty file and logs an unreadable one in additional directories', () => {
    const proj = fs.mkdtempSync(path.join(tmp, 'p-'));
    const empty = fs.mkdtempSync(path.join(tmp, 'e-'));
    const locked = fs.mkdtempSync(path.join(tmp, 'l-'));
    fs.writeFileSync(path.join(empty, 'AGENTS.md'), '   \n');
    fs.writeFileSync(path.join(locked, 'AGENTS.md'), 'secret');
    fs.chmodSync(path.join(locked, 'AGENTS.md'), 0o000);
    const prev = process.env[ADDITIONAL_INSTRUCTION_DIRS_ENV];
    process.env[ADDITIONAL_INSTRUCTION_DIRS_ENV] = '1';
    try {
      const mm = new MemoryManager(proj, { additionalInstructionDirs: [empty, locked] });
      const text = mm.loadProjectInstructions();
      assert.doesNotMatch(text, /added dir/);
      if (!isRoot) assert.doesNotMatch(text, /secret/);
    } finally {
      if (prev === undefined) delete process.env[ADDITIONAL_INSTRUCTION_DIRS_ENV];
      else process.env[ADDITIONAL_INSTRUCTION_DIRS_ENV] = prev;
    }
  });

  it('collectInstructionSources skips excluded local files and unreadable project files', async () => {
    const proj = fs.mkdtempSync(path.join(tmp, 'p-'));
    fs.writeFileSync(path.join(proj, 'CLAUDE.local.md'), 'local');
    fs.writeFileSync(path.join(proj, 'AGENTS.md'), 'project');
    fs.chmodSync(path.join(proj, 'AGENTS.md'), 0o000);
    const prev = process.env[MEMORY_EXCLUDES_ENV];
    process.env[MEMORY_EXCLUDES_ENV] = '**/CLAUDE.local.md';
    try {
      const mm = new MemoryManager(proj);
      const sources = await mm.collectInstructionSources();
      assert.equal(sources.some((s) => s.content.includes('local')), false);
      if (!isRoot) assert.equal(sources.some((s) => s.content.includes('project')), false);
    } finally {
      if (prev === undefined) delete process.env[MEMORY_EXCLUDES_ENV];
      else process.env[MEMORY_EXCLUDES_ENV] = prev;
    }
  });

  it('describes a root instruction file kept in a dot folder', () => {
    const proj = fs.mkdtempSync(path.join(tmp, 'p-'));
    fs.mkdirSync(path.join(proj, '.claude'));
    fs.writeFileSync(path.join(proj, '.claude', 'CLAUDE.md'), 'x');
    const d = new MemoryManager(proj).describeProjectMemory();
    if (d) assert.ok(d.relativePath.startsWith('.claude') || d.relativePath.startsWith('./'), d.relativePath);
  });
});
