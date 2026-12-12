/**
 * The auto-memory section of the system prompt (MemoryManager.getMemoryContext /
 * getAutoMemoryPromptSection), locked as one contract:
 *
 * - always present while auto-memory is on, even with nothing stored, naming the
 *   memory directory (created, so "already exists" is true);
 * - loads MEMORY.md (capped at MAX_ENTRYPOINT_LINES with a visible notice), never the
 *   memory bodies, and lists topic files the index does not point to;
 * - shows the team MEMORY.md as an index, never team bodies;
 * - off when AMI_DISABLE_AUTO_MEMORY is set, or when the persisted
 *   `autoMemoryEnabled: false` setting is (the setting used to reach only the engine's
 *   background extraction, so /auto-memory off left memory in the prompt);
 * - saveMemory writes the `metadata.type` frontmatter the guidance shows;
 * - describeAutoMemorySystem (the --introspect `memorySystem` entry) matches the code.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import { MemoryManager, describeAutoMemorySystem, MAX_ENTRYPOINT_LINES, MAX_ENTRYPOINT_BYTES, MAX_MEMORY_FILES, MEMORY_TYPES } from '../src/memory';
import { MEMORY_FRONTMATTER_EXAMPLE } from '../src/memory-taxonomy-guidance';

let cwdDir: string;
let memDir: string;
const saved = { mem: process.env.AMI_MEMORY_DIR, off: process.env.AMI_DISABLE_AUTO_MEMORY };

beforeEach(() => {
  cwdDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-automem-prompt-cwd-'));
  // Not created: building the prompt must create it.
  memDir = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'si-automem-prompt-')), 'memory');
  process.env.AMI_MEMORY_DIR = memDir;
  delete process.env.AMI_DISABLE_AUTO_MEMORY;
});

afterEach(() => {
  fs.rmSync(cwdDir, { recursive: true, force: true });
  fs.rmSync(path.dirname(memDir), { recursive: true, force: true });
  if (saved.mem === undefined) delete process.env.AMI_MEMORY_DIR; else process.env.AMI_MEMORY_DIR = saved.mem;
  if (saved.off === undefined) delete process.env.AMI_DISABLE_AUTO_MEMORY; else process.env.AMI_DISABLE_AUTO_MEMORY = saved.off;
});

function topic(name: string, body: string, rel = `${name}.md`): void {
  const p = path.join(memDir, rel);
  fs.mkdirSync(path.dirname(p), { recursive: true });
  fs.writeFileSync(p, `---\nname: ${name}\ndescription: ${name} summary\nmetadata:\n  type: project\n---\n\n${body}\n`);
}

describe('auto-memory prompt section', () => {
  it('describes an empty memory system and creates its directory', () => {
    const ctx = new MemoryManager(cwdDir).getMemoryContext();
    assert.ok(ctx.startsWith('## Auto Memory\n\nYou have a persistent, file-based memory system at `' + memDir + '`. This directory already exists'));
    assert.ok(fs.statSync(memDir).isDirectory());
    assert.match(ctx, /### Saving a memory/);
    assert.match(ctx, /### How to save a memory \(two steps\)/);
    assert.match(ctx, /### How memories reach you/);
    assert.match(ctx, /### MEMORY\.md\n\nYour MEMORY\.md is currently empty\. When you save new memories, they will appear here\.$/);
  });

  it('loads MEMORY.md verbatim and never the bodies', () => {
    topic('alpha', 'ALPHA-BODY');
    fs.writeFileSync(path.join(memDir, 'MEMORY.md'), '- [Alpha](alpha.md) — alpha summary\n');
    const ctx = new MemoryManager(cwdDir).getMemoryContext();
    assert.match(ctx, /### MEMORY\.md\n\n- \[Alpha\]\(alpha\.md\) — alpha summary$/);
    assert.ok(!ctx.includes('ALPHA-BODY'));
  });

  it('lists topic files MEMORY.md does not point to, including subdirectories', () => {
    topic('alpha', 'a');
    topic('beta', 'b', 'notes/beta.md');
    fs.writeFileSync(path.join(memDir, 'MEMORY.md'), '- [Alpha](alpha.md) — alpha summary\n');
    const ctx = new MemoryManager(cwdDir).getMemoryContext();
    assert.match(ctx, /- \[Alpha\]\(alpha\.md\) — alpha summary\n\nTopic files not yet listed in MEMORY\.md \(add a line for each\):\n- \[beta\]\(notes\/beta\.md\) — beta summary/);
  });

  it(`caps MEMORY.md at ${MAX_ENTRYPOINT_LINES} lines with a visible notice`, () => {
    fs.mkdirSync(memDir, { recursive: true });
    const lines = Array.from({ length: MAX_ENTRYPOINT_LINES + 20 }, (_, i) => `- [m${i}](m${i}.md) — entry ${i}`);
    fs.writeFileSync(path.join(memDir, 'MEMORY.md'), lines.join('\n'));
    const ctx = new MemoryManager(cwdDir).getMemoryContext();
    assert.ok(ctx.includes(`- [m${MAX_ENTRYPOINT_LINES - 1}]`));
    assert.ok(!ctx.includes(`- [m${MAX_ENTRYPOINT_LINES}](`));
    assert.match(ctx, /MEMORY\.md truncated/);
  });

  it('shows the team MEMORY.md as an index, never team bodies', () => {
    const team = path.join(memDir, 'team');
    fs.mkdirSync(team, { recursive: true });
    fs.writeFileSync(path.join(team, 'conventions.md'), '---\nname: conventions\n---\nTEAM-BODY');
    fs.writeFileSync(path.join(team, 'MEMORY.md'), '- [Conventions](conventions.md) — shared conventions\n');
    const ctx = new MemoryManager(cwdDir).getMemoryContext();
    assert.ok(ctx.includes(`### Team MEMORY.md (\`${team}\`)\n\n- [Conventions](conventions.md) — shared conventions`));
    assert.ok(!ctx.includes('TEAM-BODY'));
  });

  it('is removed by AMI_DISABLE_AUTO_MEMORY', () => {
    process.env.AMI_DISABLE_AUTO_MEMORY = '1';
    const mm = new MemoryManager(cwdDir);
    assert.equal(mm.getMemoryContext(), '');
    assert.equal(mm.getAutoMemoryPromptSection(), '');
  });

  it('is removed by the persisted autoMemoryEnabled: false setting (/auto-memory off)', () => {
    fs.mkdirSync(path.join(cwdDir, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(cwdDir, '.ami', 'config.json'), JSON.stringify({ autoMemoryEnabled: false }));
    const mm = new MemoryManager(cwdDir);
    assert.equal(mm.getMemoryContext(), '');
    assert.equal(mm.getAutoMemoryPromptSection(), '');
    // An explicit caller value still wins over the setting.
    assert.match(mm.getMemoryContext({ autoMemoryEnabled: true }), /## Auto Memory/);
  });

  it('getAutoMemoryPromptSection is the same section getMemoryContext ends with', () => {
    fs.writeFileSync(path.join(cwdDir, 'AGENTS.md'), '# Rules');
    const mm = new MemoryManager(cwdDir);
    const section = mm.getAutoMemoryPromptSection();
    assert.ok(section.startsWith('## Auto Memory'));
    assert.ok(mm.getMemoryContext().endsWith(section));
  });
});

describe('memory frontmatter', () => {
  it('saveMemory writes the metadata.type form the guidance shows, and it reads back', () => {
    const mm = new MemoryManager(cwdDir);
    mm.saveMemory('tabs', 'use tabs', 'prefers tabs', 'feedback');
    const raw = fs.readFileSync(path.join(memDir, 'tabs.md'), 'utf-8');
    assert.match(raw, /^---\nname: tabs\ndescription: prefers tabs\nmetadata:\n {2}type: feedback\n {2}modified: \S+\n---\n/);
    assert.match(MEMORY_FRONTMATTER_EXAMPLE, /\nmetadata:\n {2}type: \{\{user, feedback, project, reference\}\}\n/);
    const [entry] = mm.loadMemories();
    assert.equal(entry.memoryType, 'feedback');
    assert.equal(entry.description, 'prefers tabs');
  });

  it('still reads the older top-level type: form', () => {
    fs.mkdirSync(memDir, { recursive: true });
    fs.writeFileSync(path.join(memDir, 'old.md'), '---\nname: old\ndescription: d\ntype: user\n---\nbody');
    assert.equal(new MemoryManager(cwdDir).loadMemories()[0].memoryType, 'user');
  });
});

describe('describeAutoMemorySystem', () => {
  it('matches the constants the code uses', () => {
    const d = describeAutoMemorySystem();
    assert.equal(d.indexFile, 'MEMORY.md');
    assert.equal(d.indexMaxLines, MAX_ENTRYPOINT_LINES);
    assert.equal(d.indexMaxBytes, MAX_ENTRYPOINT_BYTES);
    assert.equal(d.maxTopicFiles, MAX_MEMORY_FILES);
    assert.deepEqual(d.types, [...MEMORY_TYPES]);
    assert.deepEqual(d.tools, ['write_memory', 'read_memory', 'forget_memory']);
    assert.equal(d.disableEnv, 'AMI_DISABLE_AUTO_MEMORY');
    assert.equal(d.dirOverrideEnv, 'AMI_MEMORY_DIR');
    assert.equal(d.setting, 'autoMemoryEnabled');
    assert.ok(!d.dir.startsWith('/'), 'paths are templates, the same on every machine');
  });
});
