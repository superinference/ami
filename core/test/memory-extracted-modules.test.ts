import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { findInstructionFileInDir } from '../src/memory-find-instruction-file';
import {
  buildMemoryDiagnostics,
  collectInstructionFilePaths,
  getLargeMemoryFiles,
} from '../src/memory-build-memory-diagnostics';
import { selectRelevantMemoriesFromPool } from '../src/memory-select-relevant-memories';
import type { MemoryEntry } from '../src/memory-memory-diagnostic';
import { MAX_MEMORY_CHARACTER_COUNT } from '../src/memory-memory-diagnostic';
import { projectStateDir } from '../src/reference-journal';

let tmpDir: string;

beforeEach(() => {
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-memext-'));
});

afterEach(() => {
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

describe('findInstructionFileInDir', () => {
  it('returns the highest-priority instruction file present', () => {
    fs.writeFileSync(path.join(tmpDir, 'AGENTS.md'), '# agents', 'utf-8');
    fs.writeFileSync(path.join(tmpDir, 'CLAUDE.md'), '# claude', 'utf-8');
    const found = findInstructionFileInDir(tmpDir);
    assert.equal(found, path.join(tmpDir, 'CLAUDE.md'));
  });

  it('returns null when no instruction files exist', () => {
    assert.equal(findInstructionFileInDir(tmpDir), null);
  });
});

describe('getLargeMemoryFiles', () => {
  it('lists .md files over the character cap', () => {
    const memDir = projectStateDir(tmpDir, 'memory');
    fs.mkdirSync(memDir, { recursive: true });
    const small = path.join(memDir, 'small.md');
    const large = path.join(memDir, 'large.md');
    fs.writeFileSync(small, 'x', 'utf-8');
    fs.writeFileSync(large, 'x'.repeat(MAX_MEMORY_CHARACTER_COUNT + 1), 'utf-8');
    const result = getLargeMemoryFiles(memDir);
    assert.equal(result.length, 1);
    assert.equal(result[0].path, large);
  });
});

describe('collectInstructionFilePaths', () => {
  it('includes project instruction file in cwd', () => {
    const claude = path.join(tmpDir, 'CLAUDE.md');
    fs.writeFileSync(claude, '# hi', 'utf-8');
    const paths = collectInstructionFilePaths({
      cwd: tmpDir,
      excludes: [],
      additionalInstructionDirs: [],
      findInstructionFile: (dir) => findInstructionFileInDir(dir),
    });
    assert.ok(paths.includes(claude));
  });
});

describe('buildMemoryDiagnostics', () => {
  it('warns on oversized memory file', () => {
    const memDir = projectStateDir(tmpDir, 'memory');
    fs.mkdirSync(memDir, { recursive: true });
    const big = path.join(memDir, 'huge.md');
    fs.writeFileSync(big, 'a'.repeat(MAX_MEMORY_CHARACTER_COUNT + 10), 'utf-8');
    const diags = buildMemoryDiagnostics({
      memoryDir: memDir,
      instructionFiles: [],
      isAutoManagedMemoryFile: () => true,
    });
    assert.equal(diags.length, 1);
    assert.match(diags[0].message, /will impact performance/);
    assert.equal(diags[0].managed, true);
  });
});

describe('selectRelevantMemoriesFromPool', () => {
  const sample: MemoryEntry[] = [
    {
      path: '/a.md',
      type: 'memory',
      name: 'jwt-auth',
      description: 'JWT authentication',
      content: 'Use JWT tokens for login',
      memoryType: 'feedback',
      mtimeMs: Date.now(),
      ageDays: 0,
      freshness: 'today',
    },
    {
      path: '/b.md',
      type: 'memory',
      name: 'css',
      description: 'styling',
      content: 'Tailwind utility classes',
      memoryType: 'project',
      mtimeMs: Date.now(),
      ageDays: 0,
      freshness: 'today',
    },
  ];

  it('ranks JWT-related memory higher for auth query', () => {
    const picked = selectRelevantMemoriesFromPool(sample, 'implement JWT login', 1);
    assert.equal(picked.length, 1);
    assert.equal(picked[0].name, 'jwt-auth');
  });

  it('returns full pool when under maxResults', () => {
    assert.equal(selectRelevantMemoriesFromPool(sample, 'x', 5).length, 2);
  });
});