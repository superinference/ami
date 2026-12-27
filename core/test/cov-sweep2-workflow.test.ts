import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { workflowTool } from '../src/tools/workflow.ts';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sweep2-wf-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const meta = `export const meta = { name: 'w', description: 'd' }\n`;

test('an isolated agent without a process manager runs in its own worktree', async () => {
  const repo = fs.mkdtempSync(path.join(root, 'repo-'));
  const git = (...a: string[]) => execFileSync('git', a, { cwd: repo, stdio: 'pipe' });
  git('init', '-q');
  git('-c', 'user.email=t@t', '-c', 'user.name=t', 'commit', '-q', '--allow-empty', '-m', 'i');
  const cwds: string[] = [];
  const r = await workflowTool.execute!(
    { script: meta + `return await agent('p', { isolation: 'worktree' })`, run_in_background: false },
    {
      cwd: repo, abortSignal: new AbortController().signal, _providerConfig: { provider: 'test' },
      _engineFactory: (cfg: any) => { cwds.push(cfg.cwd); return { async *submit() { yield { type: 'text_delta', text: 'ok' }; }, shutdown() {} }; },
    } as any,
  );
  assert.equal(r.isError, false, r.output);
  assert.equal(cwds.length, 1);
  assert.notEqual(cwds[0], repo);
});
