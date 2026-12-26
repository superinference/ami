import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as child_process from 'child_process';

import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext } from '../src/types';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitFor(cond: () => boolean, ms = 15000): Promise<void> {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > end) throw new Error('condition not met in time');
    await sleep(20);
  }
}

function makeRepo(): { repo: string; remote: string } {
  const repo = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch-task-'));
  const remote = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch-task-remote-'));
  const g = (args: string, cwd = repo) => child_process.execSync(`git ${args}`, { cwd, stdio: 'pipe' });
  g('init -q -b main');
  g('config user.email t@t.t');
  g('config user.name t');
  fs.writeFileSync(path.join(repo, 'a.txt'), 'hi\n');
  g('add -A');
  g('commit -qm init');
  g('init -q --bare', remote);
  g(`remote add origin "${remote}"`);
  g('push -q origin main');
  return { repo, remote };
}

describe('task — background agent in a worktree', () => {
  it('a background agent that leaves changes keeps its worktree and names it in the output footer', async () => {
    resetAgentRegistry();
    const { repo, remote } = makeRepo();
    const pm = new ProcessManager(repo);
    try {
      let runCwd = '';
      const r = await taskTool.execute(
        { prompt: 'make a change', description: 'bg dirty', isolation: 'worktree', run_in_background: true },
        {
          cwd: repo,
          abortSignal: new AbortController().signal,
          processManager: pm,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          _engineFactory: (cfg: { cwd: string }) => {
            runCwd = cfg.cwd;
            return {
              submit: async function* () {
                fs.writeFileSync(path.join(cfg.cwd, 'new-file.txt'), 'agent work\n');
                yield { type: 'text_delta' as const, text: 'done' };
              },
            };
          },
        } as unknown as ToolContext,
      );
      assert.ok(!r.isError, r.output);
      const agent = () => pm.list().find((t) => t.command.startsWith('[agent]'));
      await waitFor(() => !!agent() && agent()!.status !== 'running');
      const outPath = agent()!.outputPath!;
      await waitFor(() => /on branch /.test(fs.readFileSync(outPath, 'utf8')));
      const out = fs.readFileSync(outPath, 'utf8');
      assert.ok(out.includes(runCwd), `footer must name the retained worktree, got: ${out}`);
      assert.ok(!out.includes('cleaned up'));
      assert.ok(fs.existsSync(runCwd));
    } finally {
      fs.rmSync(repo, { recursive: true, force: true });
      fs.rmSync(remote, { recursive: true, force: true });
    }
  });
});

describe('task — killing a background agent', () => {
  it('ProcessManager.kill aborts the running sub-agent through its abortFn', async () => {
    resetAgentRegistry();
    const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch-task-kill-'));
    const pm = new ProcessManager(cwd);
    const seen: { ctrl?: AbortController } = {};
    try {
      const r = await taskTool.execute(
        { prompt: 'long work', description: 'bg kill', run_in_background: true },
        {
          cwd,
          abortSignal: new AbortController().signal,
          processManager: pm,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          _engineFactory: (cfg: { abortController?: AbortController }) => ({
            ...(seen.ctrl = cfg.abortController, {}),
            submit: async function* () {
              yield { type: 'text_delta' as const, text: 'working' };
              await new Promise<void>((resolve) => {
                setTimeout(resolve, 300);
              });
            },
          }),
        } as unknown as ToolContext,
      );
      assert.ok(!r.isError, r.output);
      const agent = () => pm.list().find((t) => t.command.startsWith('[agent]'));
      await waitFor(() => agent()?.status === 'running');
      assert.equal(pm.kill(agent()!.taskId), true);
      assert.equal(agent()!.status, 'killed');
      // The kill reached the sub-agent's own abort controller through abortFn.
      await waitFor(() => seen.ctrl?.signal.aborted === true);
    } finally {
      fs.rmSync(cwd, { recursive: true, force: true });
    }
  });
});
