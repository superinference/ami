/**
 * workflow tool: an isolated agent registered with a process manager gets its
 * worktree named after its task and wires per-agent retry/skip controls.
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { workflowTool } from '../src/tools/workflow.ts';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sweep4-wf-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const meta = `export const meta = { name: 'w', description: 'd' }\n`;

test('an isolated agent with a process manager runs in a worktree named for its task', async () => {
  const repo = fs.mkdtempSync(path.join(root, 'repo-'));
  const git = (...a: string[]) => execFileSync('git', a, { cwd: repo, stdio: 'pipe' });
  git('init', '-q');
  git('-c', 'user.email=t@t', '-c', 'user.name=t', 'commit', '-q', '--allow-empty', '-m', 'i');
  const registered: Array<{ id: string; entry: Record<string, unknown> }> = [];
  let runningAsked = 0;
  const pm = {
    flowManager: { createFlow: () => 'f1', addAgent: () => true },
    registerAgent(id: string, entry: Record<string, unknown>) { registered.push({ id, entry }); },
    updateEntry() {}, emitCompletion() {},
    runningAgentCount: () => { runningAsked++; return 0; },
  };
  const cwds: string[] = [];
  const r = await workflowTool.execute!(
    { script: meta + `return await agent('p', { isolation: 'worktree' })`, run_in_background: false },
    {
      cwd: repo, abortSignal: new AbortController().signal, _providerConfig: { provider: 'test' }, processManager: pm,
      _engineFactory: (cfg: any) => { cwds.push(cfg.cwd); return { async *submit() { yield { type: 'text_delta', text: 'ok' }; }, shutdown() {} }; },
    } as any,
  );
  assert.equal(r.isError, false, r.output);
  assert.equal(registered.length, 1);
  assert.equal(typeof registered[0].entry.retryFn, 'function');
  assert.equal(typeof registered[0].entry.skipFn, 'function');
  assert.notEqual(cwds[0], repo);
  assert.ok(cwds[0].includes(registered[0].id), `${cwds[0]} names ${registered[0].id}`);
  assert.ok(runningAsked >= 1);
});
