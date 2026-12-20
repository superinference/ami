import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { classifyToolGroupKind, isGitOpBashCommand } from '../src/tool-group-counts';

describe('tool-group-counts: classifyToolGroupKind', () => {
  it('classifies read / search / list tools', () => {
    assert.equal(classifyToolGroupKind('file_read', { file_path: '/a' }), 'read');
    assert.equal(classifyToolGroupKind('grep', { pattern: 'x' }), 'search');
    assert.equal(classifyToolGroupKind('glob', { glob: '**/*.ts' }), 'search');
    assert.equal(classifyToolGroupKind('search_symbols', {}), 'search');
    assert.equal(classifyToolGroupKind('find_references', {}), 'search');
    assert.equal(classifyToolGroupKind('scout', {}), 'search');
    assert.equal(classifyToolGroupKind('list_dir', { path: '/a' }), 'list');
  });

  it('classifies memory tools by name', () => {
    assert.equal(classifyToolGroupKind('read_memory', {}), 'memoryRead');
    assert.equal(classifyToolGroupKind('write_memory', {}), 'memoryWrite');
  });

  it('treats a search over a memory path as a memory search when the predicate matches', () => {
    const opts = { isMemoryPath: (p: string) => p.includes('/memory/') };
    assert.equal(classifyToolGroupKind('grep', { path: '/proj/.ami/memory/notes' }, opts), 'memorySearch');
    assert.equal(classifyToolGroupKind('grep', { path: '/proj/src' }, opts), 'search');
    // No predicate -> always a generic search.
    assert.equal(classifyToolGroupKind('grep', { path: '/proj/.ami/memory/notes' }), 'search');
  });

  it('absorbs tool_search silently', () => {
    assert.equal(classifyToolGroupKind('tool_search', {}), 'absorbed');
  });

  it('classifies MCP tools and ignores malformed mcp-like names', () => {
    assert.equal(classifyToolGroupKind('mcp__slack__post', {}), 'mcpCall');
    // `mcp__` with an empty server is not a valid MCP tool name -> none.
    assert.equal(classifyToolGroupKind('mcp__', {}), 'none');
  });

  it('separates git-op bash from generic bash', () => {
    assert.equal(classifyToolGroupKind('bash', { command: 'git commit -m x' }), 'gitOpBash');
    assert.equal(classifyToolGroupKind('bash', { command: 'ls -la' }), 'bash');
    assert.equal(classifyToolGroupKind('bash', {}), 'bash');
  });

  it('returns none for tools outside the collapse group', () => {
    assert.equal(classifyToolGroupKind('task', {}), 'none');
    assert.equal(classifyToolGroupKind('file_edit', { file_path: '/a' }), 'none');
  });
});

describe('tool-group-counts: isGitOpBashCommand', () => {
  it('detects commit / push / branch / switch -c / checkout -b / gh pr create', () => {
    assert.equal(isGitOpBashCommand('git commit -m "x"'), true);
    assert.equal(isGitOpBashCommand('git push origin main'), true);
    assert.equal(isGitOpBashCommand('git branch feature'), true);
    assert.equal(isGitOpBashCommand('git switch -c feature'), true);
    assert.equal(isGitOpBashCommand('git checkout -b feature'), true);
    assert.equal(isGitOpBashCommand('gh pr create --fill'), true);
    assert.equal(isGitOpBashCommand('git -C /repo push'), true);
  });
  it('is false for non-git-op commands and bad input', () => {
    assert.equal(isGitOpBashCommand('git status'), false);
    assert.equal(isGitOpBashCommand('git switch main'), false);
    assert.equal(isGitOpBashCommand('ls'), false);
    assert.equal(isGitOpBashCommand(''), false);
    assert.equal(isGitOpBashCommand(undefined as unknown as string), false);
  });

  // U030 w69 — parity: the reference's gitOperationTracking subcommand set
  // (GIT_CHERRY_PICK/MERGE/REBASE_RE + GH_PR_ACTIONS + glab mr).
  it('detects cherry-pick / merge / rebase git operations', () => {
    assert.equal(isGitOpBashCommand('git cherry-pick abc123'), true);
    assert.equal(isGitOpBashCommand('git merge feature'), true);
    assert.equal(isGitOpBashCommand('git merge'), true);
    assert.equal(isGitOpBashCommand('git rebase main'), true);
    assert.equal(isGitOpBashCommand('git -c user.name=x cherry-pick HEAD~1'), true);
    assert.equal(isGitOpBashCommand('git -C /repo rebase origin/main'), true);
  });
  it('excludes hyphenated non-op subcommands (merge-base/tree)', () => {
    // Token equality is the counterpart of Claude's `merge` `(?!-)` lookahead.
    assert.equal(isGitOpBashCommand('git merge-base main feature'), false);
    assert.equal(isGitOpBashCommand('git merge-tree a b c'), false);
  });
  it('detects all gh pr actions + glab mr actions', () => {
    for (const a of ['create', 'edit', 'merge', 'comment', 'close', 'ready']) {
      assert.equal(isGitOpBashCommand(`gh pr ${a} 42`), true, `gh pr ${a}`);
      assert.equal(isGitOpBashCommand(`glab mr ${a} 42`), true, `glab mr ${a}`);
    }
    assert.equal(isGitOpBashCommand('gh pr create --fill --base main'), true);
  });
  it('is false for non-PR gh/glab subcommands', () => {
    assert.equal(isGitOpBashCommand('gh pr view 42'), false);
    assert.equal(isGitOpBashCommand('gh issue create'), false);
    assert.equal(isGitOpBashCommand('glab mr view 42'), false);
    assert.equal(isGitOpBashCommand('glab ci view'), false);
  });
  it('counts a gh pr merge inside a compound command as a gitOpBash', () => {
    assert.equal(
      classifyToolGroupKind('bash', { command: 'git fetch && gh pr merge 7 --squash' }),
      'gitOpBash',
    );
  });
});

