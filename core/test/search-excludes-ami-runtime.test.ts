// The search tools never return AMI's own runtime state. Found in a recorded demo: after renaming a function, the agent's
// check `grep compute_total` came back with three hits, all in `.ami/file-history/*.bak` pre-edit snapshots, so the old
// name looked still present; `glob **/*` listed `.ami/relationship.json` beside the code. A worktree's code copy under
// `.ami/worktrees/` would duplicate every match the same way. User config under `.ami/` (skills, settings) stays searchable.
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { EventEmitter } from 'node:events';
import { grepTool, grepHooks, searchFilesForPattern, dropAmiRuntimeLines } from '../src/tools/grep';
import { globTool } from '../src/tools/glob';
import { AMI_RUNTIME_DIRS, amiRuntimeExcludeGlobs } from '../src/tools/tool-utils';
import type { ToolContext } from '../src/types';

let dir: string;
const ctx = (): ToolContext => ({ cwd: dir, abortSignal: new AbortController().signal }) as ToolContext;
const write = (rel: string, text: string): void => {
  fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
  fs.writeFileSync(path.join(dir, rel), text);
};
beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-search-runtime-'));
  write('models.py', 'def sum_items(items):\n    return 1\n');
  write('.ami/file-history/models.py.1797926906544.bak', 'def compute_total(items):\n    return 1\n');
  write('.ami/worktrees/feature/models.py', 'def compute_total(items):\n    return 1\n');
  write('.ami/profiler/run.json', '{"compute_total": 1}\n');
  write('.ami/skills/totals/SKILL.md', '---\nname: totals\n---\nUse compute_total carefully.\n');
  write('cache/notes.txt', 'compute_total is gone\n');
});
afterEach(() => { mock.restoreAll(); fs.rmSync(dir, { recursive: true, force: true }); });

describe('the search tools and AMI runtime state', () => {
  it('names the runtime directories, at any depth', () => {
    assert.deepEqual(amiRuntimeExcludeGlobs(), AMI_RUNTIME_DIRS.map((d) => `**/.ami/${d}/**`));
    assert.ok(AMI_RUNTIME_DIRS.includes('file-history') && AMI_RUNTIME_DIRS.includes('worktrees'));
  });

  it('grep finds the live code, the user config and an ordinary cache/ dir, never a snapshot or a worktree copy', async () => {
    const r = await grepTool.execute!({ pattern: 'compute_total', output_mode: 'files_with_matches' }, ctx());
    assert.doesNotMatch(r.output, /file-history|worktrees|profiler/, r.output);
    assert.match(r.output, /\.ami\/skills\/totals\/SKILL\.md/, 'user config under .ami stays searchable');
    assert.match(r.output, /cache\/notes\.txt/, 'a project dir that happens to be called cache is searched');
  });

  it('passes the exclusions to ripgrep', async () => {
    let captured: string[] = [];
    mock.method(grepHooks, 'spawn', (_cmd: string, args: string[]) => {
      captured = args;
      const child = Object.assign(new EventEmitter(), { stdout: new EventEmitter(), stderr: new EventEmitter(), kill: () => true });
      setImmediate(() => child.emit('close', 1, null));
      return child as never;
    });
    await grepTool.execute!({ pattern: 'TOKEN' }, ctx());
    const globs = captured.map((a, i) => (a === '--glob' ? captured[i + 1] : null)).filter(Boolean);
    for (const g of amiRuntimeExcludeGlobs()) assert.ok(globs.includes(`!${g}`), `missing !${g} in ${JSON.stringify(globs)}`);
  });

  it('the in-process walker skips them too, and only directly under .ami', () => {
    const out = searchFilesForPattern(dir, 'compute_total', {});
    assert.doesNotMatch(out, /file-history|worktrees|profiler/, out);
    assert.match(out, /SKILL\.md/);
    assert.match(out, /cache\/notes\.txt/);
  });

  it('the grep(1) output filter reads only the path of each line', () => {
    const out = [
      '/p/.ami/file-history/a.py.1.bak:3:def old():',
      '/p/src/a.py:3:SNAP = "/p/.ami/file-history/a.py.1.bak"',
      '/p/.ami/worktrees/f/a.py',
      '/p/.ami/skills/s/SKILL.md:1:name: s',
      '/p/cache/x.txt:2:cache me',
      '.ami/profiler/run.json:1',
    ].join('\n');
    assert.deepEqual(dropAmiRuntimeLines(out).split('\n').filter(Boolean), [
      '/p/src/a.py:3:SNAP = "/p/.ami/file-history/a.py.1.bak"',
      '/p/.ami/skills/s/SKILL.md:1:name: s',
      '/p/cache/x.txt:2:cache me',
    ]);
  });

  it('glob lists no runtime file unless the pattern names that directory', async () => {
    const all = await globTool.execute!({ pattern: '**/*' }, ctx());
    assert.doesNotMatch(all.output, /file-history|worktrees|profiler/, all.output);
    assert.match(all.output, /models\.py/);
    assert.match(all.output, /SKILL\.md/);
    const asked = await globTool.execute!({ pattern: '.ami/file-history/*.bak' }, ctx());
    assert.match(asked.output, /models\.py\.1797926906544\.bak/, 'an explicit pattern still reaches the snapshots');
  });
});
