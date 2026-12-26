import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as child_process from 'child_process';

import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { ProcessManager } from '../src/process-manager';
import { createWorktreeSession } from '../src/worktree-manager';
import type { ToolContext } from '../src/types';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitFor(cond: () => boolean, ms = 15000): Promise<void> {
  const end = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > end) throw new Error('condition not met in time');
    await sleep(20);
  }
}

/** The descriptor number this process holds open on `file`, via /proc. */
function fdFor(file: string): number | undefined {
  const real = fs.realpathSync(file);
  for (const n of fs.readdirSync('/proc/self/fd')) {
    try {
      if (fs.readlinkSync(`/proc/self/fd/${n}`) === real) return Number(n);
    } catch { /* fd went away while listing */ }
  }
  return undefined;
}

function ctxFor(dir: string, pm: ProcessManager, factory: unknown): ToolContext {
  return {
    cwd: dir,
    abortSignal: new AbortController().signal,
    processManager: pm,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
    _engineFactory: factory,
  } as unknown as ToolContext;
}

const dirs: string[] = [];
afterEach(() => {
  delete process.env.AMI_AUTO_BACKGROUND_TASKS;
  delete process.env.AMI_AUTO_BACKGROUND_MS;
  for (const d of dirs.splice(0)) fs.rmSync(d, { recursive: true, force: true });
});

describe('task — background drain survives an unwritable output file', () => {
  it('finishes and reports completion when its output descriptor and files become unwritable', { skip: process.platform !== 'linux' }, async () => {
    resetAgentRegistry();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch2-drain-'));
    dirs.push(dir);
    const pm = new ProcessManager(dir);
    let outPath = '';
    const r = await taskTool.execute(
      { prompt: 'work', description: 'bg broken output', run_in_background: true },
      ctxFor(dir, pm, () => ({
        submit: async function* () {
          // Wait for the drain to open its output file, then pull it out from under it.
          await waitFor(() => pm.list().some((t) => t.command.startsWith('[agent]')));
          outPath = pm.list().find((t) => t.command.startsWith('[agent]'))!.outputPath!;
          await waitFor(() => fdFor(outPath) !== undefined);
          fs.closeSync(fdFor(outPath)!);
          fs.rmSync(outPath);
          fs.mkdirSync(outPath);
          fs.mkdirSync(outPath.replace(/\.output$/, '.result'));
          yield { type: 'thinking_delta' as const, text: 'pondering' };
          yield { type: 'turn_complete' as const, content: 'final answer' };
        },
      })),
    );
    assert.ok(!r.isError, r.output);
    const agent = () => pm.list().find((t) => t.command.startsWith('[agent]'));
    await waitFor(() => !!agent() && agent()!.status !== 'running');
    assert.equal(agent()!.status, 'completed');
    // The output path is still the directory the agent left: nothing was written over it.
    assert.ok(fs.statSync(outPath).isDirectory());
    assert.ok(fs.statSync(outPath.replace(/\.output$/, '.result')).isDirectory());
  });
});

describe('task — stopping an auto-backgrounded agent', () => {
  it('ProcessManager.kill aborts a foreground agent after it was promoted to the background', async () => {
    resetAgentRegistry();
    process.env.AMI_AUTO_BACKGROUND_TASKS = '1';
    process.env.AMI_AUTO_BACKGROUND_MS = '50';
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch2-autobg-'));
    dirs.push(dir);
    const pm = new ProcessManager(dir);
    let aborted = false;
    const r = await taskTool.execute(
      { prompt: 'long work', description: 'auto bg' },
      ctxFor(dir, pm, (cfg: { abortController?: AbortController }) => ({
        submit: async function* () {
          yield { type: 'text_delta' as const, text: 'started ' };
          // Keep working until stopped.
          await new Promise<void>((res) => {
            const sig = cfg.abortController?.signal;
            if (sig?.aborted) return res();
            sig?.addEventListener('abort', () => res(), { once: true });
            setTimeout(res, 10000).unref();
          });
          aborted = !!cfg.abortController?.signal.aborted;
          yield { type: 'error' as const, error: 'aborted' };
        },
      })),
    );
    assert.match(r.output, /auto-backgrounded/);
    const agent = () => pm.list().find((t) => t.command.startsWith('[agent]'));
    await waitFor(() => !!agent());
    assert.equal(agent()!.status, 'running');
    assert.equal(pm.kill(agent()!.taskId), true);
    await waitFor(() => aborted);
    await waitFor(() => agent()!.status !== 'running');
    assert.notEqual(agent()!.status, 'completed');
  });
});

describe('worktree-manager — failed worktree creation', () => {
  it('throws and leaves no worktree directory when git cannot add the worktree', () => {
    const repo = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch2-wt-'));
    dirs.push(repo);
    // A repository with no commit: `worktree add … HEAD` has nothing to check out.
    child_process.execSync('git init -q -b main', { cwd: repo, stdio: 'pipe' });
    assert.throws(() => createWorktreeSession(repo, 'nohead'));
    assert.equal(fs.existsSync(path.join(repo, '.ami', 'worktrees', 'nohead')), false);
  });
});

describe('task — lifecycle hooks that reject', () => {
  it('a background agent still completes when its SubagentStart and SubagentStop hooks reject', async () => {
    resetAgentRegistry();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch2-hooks-'));
    dirs.push(dir);
    const pm = new ProcessManager(dir);
    const calls: string[] = [];
    let askedAgent = '';
    const ctx = {
      ...ctxFor(dir, pm, () => ({
        submit: async function* () { yield { type: 'text_delta' as const, text: 'ok' }; },
      })),
      // No agent is named "general", so the subagent_type is read as the built-in mode.
      _skillManager: { getAgent: (name: string) => { askedAgent = name; return undefined; } },
      _hookManager: {
        executePreToolUse: async () => ({ action: 'allow' }),
        executeSubagentStart: async () => { calls.push('start'); throw new Error('start hook down'); },
        executeSubagentStop: async () => { calls.push('stop'); throw new Error('stop hook down'); },
      },
    } as unknown as ToolContext;
    const r = await taskTool.execute(
      { prompt: 'work', description: 'bg hooks', subagent_type: 'general', run_in_background: true },
      ctx,
    );
    assert.ok(!r.isError, r.output);
    assert.equal(askedAgent, 'general');
    const agent = () => pm.list().find((t) => t.command.startsWith('[agent]'));
    await waitFor(() => !!agent() && agent()!.status !== 'running');
    assert.equal(agent()!.status, 'completed');
    await waitFor(() => calls.includes('stop'));
    assert.deepEqual(calls, ['start', 'stop']);
  });
});

describe('task — graceful shutdown of a background agent', () => {
  it('stops after the current turn once a shutdown is requested', async () => {
    resetAgentRegistry();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch2-shutdown-'));
    dirs.push(dir);
    const pm = new ProcessManager(dir);
    let reachedSecondTurn = false;
    const r = await taskTool.execute(
      { prompt: 'work', description: 'bg shutdown', run_in_background: true },
      ctxFor(dir, pm, () => ({
        submit: async function* () {
          await waitFor(() => pm.list().some((t) => t.command.startsWith('[agent]')));
          assert.equal(pm.requestShutdown(pm.list().find((t) => t.command.startsWith('[agent]'))!.taskId), true);
          yield { type: 'turn_complete' as const, content: 'first turn' };
          reachedSecondTurn = true;
          yield { type: 'turn_complete' as const, content: 'second turn' };
        },
      })),
    );
    assert.ok(!r.isError, r.output);
    const agent = () => pm.list().find((t) => t.command.startsWith('[agent]'));
    await waitFor(() => !!agent() && agent()!.status !== 'running');
    assert.equal(reachedSecondTurn, false);
    await waitFor(() => /Agent stats/.test(fs.readFileSync(agent()!.outputPath!, 'utf8')));
    assert.match(fs.readFileSync(agent()!.outputPath!, 'utf8'), /graceful shutdown requested/);
  });
});
