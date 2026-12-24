import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { classifyToolSessionFileType } from '../src/memory-file-detection';
import { recordConsolidation } from '../src/memory-consolidation-build-consolidation-prompt';

const dirs = { memoryDir: '/mz/mem', transcriptDir: '/mz/tx' };

describe('classifyToolSessionFileType glob/grep arms', () => {
  it('glob: a path that is a session file wins', () => {
    assert.equal(classifyToolSessionFileType('glob', { path: '/mz/mem/session-1.md' }, dirs), 'session_memory');
  });
  it('glob: a non-session path falls through to the pattern', () => {
    assert.equal(classifyToolSessionFileType('glob', { path: '/elsewhere', pattern: '**/*.jsonl' }, dirs), 'session_transcript');
  });
  it('glob: no pattern gives null', () => {
    assert.equal(classifyToolSessionFileType('glob', { path: '/elsewhere' }, dirs), null);
  });
  it('grep: a session path wins over the glob', () => {
    assert.equal(classifyToolSessionFileType('grep', { path: '/mz/tx/a.jsonl', glob: '*.ts' }, dirs), 'session_transcript');
  });
  it('grep: include is used when glob is empty', () => {
    assert.equal(classifyToolSessionFileType('grep', { glob: '', include: 'session-*' }, dirs), 'session_memory');
  });
  it('grep: no filter gives null', () => {
    assert.equal(classifyToolSessionFileType('grep', { pattern: 'session-' }, dirs), null);
  });
});

describe('recordConsolidation default logger', () => {
  it('does not throw when the lock dir cannot be created', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-cons-'));
    try {
      const blocker = path.join(tmp, 'file');
      fs.writeFileSync(blocker, 'x');
      assert.doesNotThrow(() => recordConsolidation(path.join(blocker, 'sub')));
      assert.equal(fs.readFileSync(blocker, 'utf8'), 'x');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

describe('frontmatter and tree edge arms', () => {
  it('keeps an unterminated flow sequence literal without a source path', async () => {
    const { parseFrontmatter } = await import('../src/memory-parse-frontmatter');
    const r = parseFrontmatter('---\npaths: [a, b\n---\nbody') as { meta?: Record<string, string>; frontmatter?: Record<string, string> };
    const fm = (r.meta ?? r.frontmatter ?? r) as Record<string, unknown>;
    assert.ok(JSON.stringify(fm).includes('[a, b'));
  });
  it('a reference memory with no name/description is matched by content', async () => {
    const { isSuppressedToolReference } = await import('../src/memory-parse-frontmatter');
    const mem = { path: '/m.md', content: 'how to call bash flags', type: 'memory' as const, memoryType: 'reference' as const };
    assert.equal(isSuppressedToolReference(mem, ['bash']), true);
  });
  it('formats an outside-cwd import home-abbreviated', async () => {
    const { formatImportTree } = await import('../src/memory-strip-surrounding-quotes');
    const rows = formatImportTree([
      { path: '/mz-cwd/A.md', parent: null, depth: 0 },
      { path: '/mz-elsewhere/B.md', parent: '/mz-cwd/A.md', depth: 1 },
    ], '/mz-cwd');
    assert.deepEqual(rows, ['./A.md', 'L /mz-elsewhere/B.md']);
  });
});

describe('memory fs helpers', () => {
  it('createFileIfAbsent rethrows a non-EEXIST error', async () => {
    const { createFileIfAbsent } = await import('../src/memory-truncate-entrypoint-content');
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-cfa-'));
    try {
      assert.throws(() => createFileIfAbsent(path.join(tmp, 'missing', 'f.md')), /ENOENT/);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
  it('worktreeMainRootFromPointer returns null for an unreadable .git file', async (t) => {
    if (process.getuid?.() === 0) return t.skip('root can read any file');
    const { worktreeMainRootFromPointer } = await import('../src/memory-truncate-entrypoint-content');
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mz-wt-'));
    const git = path.join(tmp, '.git');
    try {
      fs.writeFileSync(git, 'gitdir: /x/.git/worktrees/a\n');
      fs.chmodSync(git, 0o000);
      assert.equal(worktreeMainRootFromPointer(tmp), null);
    } finally {
      fs.chmodSync(git, 0o600);
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
  it('realpathDeepest re-joins a missing tail onto the real ancestor', async () => {
    const { realpathDeepest } = await import('../src/memory-truncate-entrypoint-content');
    const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'mz-rd-')));
    try {
      assert.equal(realpathDeepest(path.join(tmp, 'a', 'b')), path.join(tmp, 'a', 'b'));
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
