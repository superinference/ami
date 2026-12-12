import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { MemoryManager, buildAgentMemoryPrompt } from '../src/memory';

const ENV = ['HOME', 'SUPERINFERENCE_DATA_DIR', 'AMI_MEMORY_EXCLUDES', 'AMI_ENABLE_TEAM_MEMORY'];
let saved: Record<string, string | undefined> = {};
let root = '';
let cwd = '';
const write = (file: string, text: string) => { fs.mkdirSync(path.dirname(file), { recursive: true }); fs.writeFileSync(file, text); };

beforeEach(() => {
  saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]));
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-memory-br-'));
  process.env.HOME = path.join(root, 'home');
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
  delete process.env.AMI_MEMORY_EXCLUDES;
  cwd = path.join(root, 'repo', 'pkg');
  fs.mkdirSync(path.join(root, 'repo', '.git'), { recursive: true });
  fs.mkdirSync(cwd, { recursive: true });
  fs.mkdirSync(process.env.HOME, { recursive: true });
});
afterEach(() => {
  for (const k of ENV) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
  fs.rmSync(root, { recursive: true, force: true });
});

const failingStat = (needle: string) => ((p: fs.PathLike, ...rest: unknown[]) => {
  if (String(p).includes(needle)) throw Object.assign(new Error('stat refused'), { code: 'EIO' });
  return (fs.statSync as (...a: unknown[]) => fs.Stats)(p, ...rest);
}) as unknown as typeof fs.statSync;

describe('memory headers and listings', () => {
  it('skips directories that look like memories and entries that cannot be stat-ed', () => {
    const mm = new MemoryManager(cwd);
    const dir = mm.getMemoryDir();
    write(path.join(dir, 'good.md'), '---\nname: Good\n---\nbody');
    write(path.join(dir, 'flaky.md'), 'x');
    fs.mkdirSync(path.join(dir, 'folder.md'));
    mm._statSync = failingStat('flaky.md');
    assert.deepEqual(mm.scanMemoryHeaders().map((h) => path.basename((h as { filePath?: string; path?: string }).filePath ?? (h as { path?: string }).path ?? '')), ['good.md']);
  });

  it('skips a team memory whose size cannot be checked', () => {
    process.env.AMI_ENABLE_TEAM_MEMORY = '1';
    const mm = new MemoryManager(cwd);
    const team = path.join(mm.getMemoryDir(), 'team');
    write(path.join(team, 'ok.md'), 'shared fact');
    write(path.join(team, 'broken.md'), 'hidden fact');
    mm._statSync = failingStat('broken.md');
    const loaded = mm.loadTeamMemories().join('\n');
    assert.match(loaded, /shared fact/);
    assert.doesNotMatch(loaded, /hidden fact/);
  });

  it('indexes stored memories with only the metadata each one has', () => {
    const mm = new MemoryManager(cwd);
    const dir = mm.getMemoryDir();
    write(path.join(dir, 'typed.md'), '---\nname: Typed\ndescription: has a summary\ntype: feedback\n---\n' + 'a'.repeat(200));
    write(path.join(dir, 'bare.md'), 'b'.repeat(200));
    const context = mm.getMemoryContext();
    assert.match(context, /- \[Typed\]\(typed\.md\) — has a summary/);
    assert.match(context, /- \[bare\]\(bare\.md\)\n|- \[bare\]\(bare\.md\)$/m);
    assert.doesNotMatch(context, /a{200}|b{200}/);
    assert.equal(mm.readMemory('  tYpEd '), 'a'.repeat(200));
    assert.equal(mm.readMemory('missing'), null);
  });
});

describe('deleting memories', () => {
  it('matches by frontmatter name or numbered slug and tolerates undeletable entries', () => {
    const mm = new MemoryManager(cwd);
    const dir = mm.getMemoryDir();
    write(path.join(dir, 'zzz.md'), '---\nname: Build Notes\n---\nx');
    write(path.join(dir, 'build_notes-2.md'), 'no frontmatter');
    fs.mkdirSync(path.join(dir, 'build_notes.md'));
    write(path.join(dir, 'unrelated.md'), 'y');
    const removed = mm.deleteMemory('Build Notes').map((r) => path.basename(r.path)).sort();
    assert.deepEqual(removed, ['build_notes-2.md', 'zzz.md']);
    assert.ok(fs.existsSync(path.join(dir, 'unrelated.md')));
    assert.ok(fs.existsSync(path.join(dir, 'build_notes.md')), 'a directory is left alone');
  });
});

describe('instruction discovery', () => {
  it('honours excludes for local variants and stops at the repository root', () => {
    write(path.join(root, 'AGENTS.md'), 'outside the repository');
    write(path.join(root, 'repo', 'AGENTS.md'), 'repo rules');
    write(path.join(cwd, 'AGENTS.local.md'), 'private local rules');
    write(path.join(cwd, 'CLAUDE.local.md'), 'private local rules');
    write(path.join(process.env.HOME!, '.ami', 'AGENTS.md'), 'user rules');
    process.env.AMI_MEMORY_EXCLUDES = '**/*.local.md';
    const mm = new MemoryManager(cwd);
    const loaded = mm.loadProjectInstructions();
    assert.match(loaded, /repo rules/);
    assert.doesNotMatch(loaded, /private local rules/);
    assert.deepEqual(mm.buildMemoryDiagnostics().filter((d) => d.file.includes('local')), []);
  });

  it('ignores an import that is only a fragment', () => {
    const file = path.join(cwd, 'AGENTS.md');
    write(file, 'see @#section for details');
    const mm = new MemoryManager(cwd);
    assert.equal(mm.resolveAtImports('see @#section for details', file), 'see @#section for details');
  });

  it('describes the project instruction file relative to the workspace', () => {
    write(path.join(cwd, 'AGENTS.md'), 'rules');
    const described = new MemoryManager(cwd).describeProjectMemory();
    assert.equal(described?.relativePath, './AGENTS.md');
  });

  it('builds an agent memory prompt even when its directory cannot be prepared', () => {
    write(path.join(cwd, '.ami'), 'not a directory');
    const prompt = buildAgentMemoryPrompt('reviewer', 'project', cwd, process.env);
    assert.match(prompt, /^# Persistent Agent Memory/);
    assert.match(prompt, /`reviewer` agent/);
  });
});

describe('team memory tool classification', () => {
  it('does not classify a search without a path', () => {
    const mm = new MemoryManager(cwd);
    const env = { AMI_ENABLE_TEAM_MEMORY: '1' } as NodeJS.ProcessEnv;
    assert.equal(mm.classifyTeamMemoryToolUse('grep', { pattern: 'x' }, env), null);
    assert.equal(mm.classifyTeamMemoryToolUse('file_edit', {}, env), null);
  });
});

describe('cancellable header scan', () => {
  it('drops a file whose read is cancelled after it was opened', async () => {
    const mm = new MemoryManager(cwd);
    write(path.join(mm.getMemoryDir(), 'a.md'), 'x');
    let checks = 0;
    const cancelsSecondCheck = {
      throwIfAborted() { if (++checks > 1) throw new Error('cancelled'); },
    } as unknown as AbortSignal;
    assert.deepEqual(await mm.scanMemoryHeadersAsync(cancelsSecondCheck), []);
    assert.equal(checks, 2);
  });
});
