import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  getLargeMemoryFiles, buildMemoryIndexDiagnostics, collectInstructionFilePaths, fileModifiedAgo,
  buildMemoryDiagnostics,
} from '../src/memory-build-memory-diagnostics';
import {
  MAX_MEMORY_CHARACTER_COUNT, MAX_INSTRUCTION_FILE_SIZE, MAX_ENTRYPOINT_LINES,
} from '../src/memory-memory-diagnostic';

const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'memdiag-')));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));
const mkdir = (...p: string[]) => { const d = path.join(tmp, ...p); fs.mkdirSync(d, { recursive: true }); return d; };
const big = 'x'.repeat(MAX_MEMORY_CHARACTER_COUNT + 1);

describe('getLargeMemoryFiles', () => {
  it('returns [] for a missing dir and lists large .md files outside team/', () => {
    assert.deepEqual(getLargeMemoryFiles(path.join(tmp, 'nope')), []);
    const d = mkdir('mem1');
    fs.writeFileSync(path.join(d, 'a.md'), big);
    fs.writeFileSync(path.join(d, 'b.md'), big + 'yy');
    fs.writeFileSync(path.join(d, 'small.md'), 'x');
    fs.writeFileSync(path.join(d, 'c.txt'), big);
    fs.mkdirSync(path.join(d, 'team'));
    fs.writeFileSync(path.join(d, 'team', 't.md'), big);
    fs.mkdirSync(path.join(d, 'dir.md'));
    const r = getLargeMemoryFiles(d);
    assert.deepEqual(r.map((x) => path.basename(x.path)), ['b.md', 'a.md']);
    const throwing = (() => { throw new Error('x'); }) as unknown as typeof fs.statSync;
    assert.deepEqual(getLargeMemoryFiles(d, throwing), []);
  });
});

describe('buildMemoryIndexDiagnostics', () => {
  it('handles missing / non-file index', () => {
    assert.deepEqual(buildMemoryIndexDiagnostics(path.join(tmp, 'nope')), []);
    const d = mkdir('mem2');
    fs.mkdirSync(path.join(d, 'MEMORY.md'));
    assert.deepEqual(buildMemoryIndexDiagnostics(d), []);
  });
  it('warns when crowded and when entries run long', () => {
    const d = mkdir('mem3');
    const lines = Array.from({ length: MAX_ENTRYPOINT_LINES }, (_, i) => `- entry ${i} ${'z'.repeat(150)}`);
    fs.writeFileSync(path.join(d, 'MEMORY.md'), lines.join('\n'));
    const r = buildMemoryIndexDiagnostics(d);
    assert.equal(r.length, 2);
    assert.match(r[0]!.message, /bytes \(\d+% of the/);
    assert.match(r[1]!.message, /entries in .* are longer than/);
  });
  it('quiet for a small, tidy index and skips the crowded warning past the hard cap', () => {
    const d = mkdir('mem4');
    fs.writeFileSync(path.join(d, 'MEMORY.md'), '- short\n- also short\n');
    assert.deepEqual(buildMemoryIndexDiagnostics(d), []);
    const e = mkdir('mem5');
    fs.writeFileSync(path.join(e, 'MEMORY.md'), big);
    assert.deepEqual(buildMemoryIndexDiagnostics(e), []);
  });
});

describe('collectInstructionFilePaths', () => {
  it('walks to the git root, honors excludes, extra dirs and global files', () => {
    const repo = mkdir('repo');
    fs.mkdirSync(path.join(repo, '.git'));
    const deep = mkdir('repo', 'a');
    fs.writeFileSync(path.join(deep, 'CLAUDE.local.md'), 'l');
    fs.writeFileSync(path.join(deep, 'SUPERINFERENCE.local.md'), 'l');
    const extra = mkdir('extra');
    const home = os.homedir();
    const map = new Map<string, string>([
      [deep, path.join(deep, 'AMI.md')],
      [repo, path.join(repo, 'AMI.md')],
      [extra, path.join(extra, 'AMI.md')],
      [path.join(home, '.ami'), path.join(home, '.ami', 'AMI.md')],
    ]);
    const prev = process.env.AMI_ADDITIONAL_DIRECTORIES_CLAUDE_MD;
    process.env.AMI_ADDITIONAL_DIRECTORIES_CLAUDE_MD = '1';
    try {
      const found = collectInstructionFilePaths({
        cwd: deep,
        excludes: [path.join(repo, 'AMI.md'), path.join(deep, 'SUPERINFERENCE.local.md')],
        additionalInstructionDirs: [extra, path.join(tmp, 'noextra')],
        findInstructionFile: (dir) => map.get(dir) ?? null,
      });
      assert.deepEqual(found, [
        path.join(deep, 'AMI.md'), path.join(deep, 'CLAUDE.local.md'), path.join(extra, 'AMI.md'), path.join(home, '.ami', 'AMI.md'),
      ]);
    } finally {
      if (prev === undefined) delete process.env.AMI_ADDITIONAL_DIRECTORIES_CLAUDE_MD;
      else process.env.AMI_ADDITIONAL_DIRECTORIES_CLAUDE_MD = prev;
    }
  });
  it('stops at the depth cap and at the filesystem root', () => {
    const deep = mkdir('nogit', 'a', 'b', 'c', 'd', 'e');
    const seen: string[] = [];
    collectInstructionFilePaths({ cwd: deep, excludes: [], additionalInstructionDirs: ['/x'], findInstructionFile: (d) => { seen.push(d); return null; } });
    assert.ok(seen.includes(path.join(tmp, 'nogit', 'a', 'b')));
    assert.ok(!seen.includes(path.join(tmp, 'nogit', 'a')));
    const rootSeen: string[] = [];
    collectInstructionFilePaths({ cwd: '/', excludes: [], additionalInstructionDirs: [], findInstructionFile: (d) => { rootSeen.push(d); return null; } });
    assert.equal(rootSeen[0], '/');
  });
});

describe('fileModifiedAgo / buildMemoryDiagnostics', () => {
  it('fileModifiedAgo', () => {
    assert.equal(fileModifiedAgo(path.join(tmp, 'missing')), undefined);
    const f = path.join(tmp, 'f.md'); fs.writeFileSync(f, 'x');
    assert.equal(typeof fileModifiedAgo(f), 'string');
  });
  it('reports large, truncated and unreadable instruction files', () => {
    const mem = mkdir('mem6');
    fs.writeFileSync(path.join(mem, 'huge.md'), big);
    fs.writeFileSync(path.join(mem, 'MEMORY.md'), Array.from({ length: MAX_ENTRYPOINT_LINES }, () => '-').join('\n'));
    const inst = mkdir('inst');
    const huge = path.join(inst, 'huge.md'); fs.writeFileSync(huge, big);
    const mid = path.join(inst, 'mid.md'); fs.writeFileSync(mid, 'y'.repeat(MAX_INSTRUCTION_FILE_SIZE + 1));
    const ok = path.join(inst, 'ok.md'); fs.writeFileSync(ok, 'y');
    const dir = mkdir('inst', 'isdir.md');
    const diags = buildMemoryDiagnostics({
      memoryDir: mem,
      instructionFiles: [huge, mid, ok, path.join(inst, 'missing.md'), dir],
      isAutoManagedMemoryFile: (p) => p.startsWith(mem),
    });
    assert.equal(diags.length, 5);
    assert.equal(diags[0]!.managed, true);
    assert.match(diags[2]!.message, /^Large /);
    assert.match(diags[3]!.message, /will be truncated/);
    assert.match(diags[4]!.message, /Cannot read instruction file .* \(EISDIR\)/);
    assert.equal(typeof diags[4]!.modifiedAgo, 'string');
    const noCode = buildMemoryDiagnostics({
      memoryDir: path.join(tmp, 'none'), instructionFiles: [dir], isAutoManagedMemoryFile: () => false,
      statSync: (() => { throw new Error('s'); }) as unknown as typeof fs.statSync,
    });
    assert.equal(noCode[0]!.modifiedAgo, undefined);
  });
});

describe('buildMemoryDiagnostics read error without an errno code', () => {
  it('labels the failure unknown', async () => {
    const { mock } = await import('node:test');
    const nodeFs = (await import('node:fs')).default;
    const { syncBuiltinESMExports } = await import('node:module');
    const target = path.join(tmp, 'weird.md');
    const real = nodeFs.readFileSync;
    const m = mock.method(nodeFs, 'readFileSync', ((p: fs.PathOrFileDescriptor, o?: unknown) => {
      if (p === target) throw new Error('no code');
      return (real as (...a: unknown[]) => unknown)(p, o);
    }) as typeof fs.readFileSync);
    syncBuiltinESMExports();
    try {
      const diags = buildMemoryDiagnostics({
        memoryDir: path.join(tmp, 'none'), instructionFiles: [target], isAutoManagedMemoryFile: () => false,
      });
      assert.match(diags[0]!.message, /\(unknown\)/);
    } finally {
      m.mock.restore();
      syncBuiltinESMExports();
    }
  });
});
