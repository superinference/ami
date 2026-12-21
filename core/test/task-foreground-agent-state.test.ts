// A foreground subagent is visible to the process manager for its whole life: running with live activity, then a
// finished record. Without it the team orchestration (digest, tester, watchdogs) saw no worker while a teammate ran in
// the foreground, and send_message queued mail for a finished one that nobody would ever read.
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext } from '../src/types';

let tmpDir: string;
let pm: ProcessManager;
beforeEach(() => {
  resetAgentRegistry();
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-fg-state-'));
  pm = new ProcessManager(tmpDir);
});
afterEach(() => {
  pm.cleanup();
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function ctxFor(engineFactory: (cfg: any) => unknown, onStart?: (id: string) => void): ToolContext {
  const agentDef = { name: 'reviewer', systemPrompt: 'review', tools: ['file_read'] };
  return {
    cwd: tmpDir,
    abortSignal: new AbortController().signal,
    processManager: pm,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
    _skillManager: { getAgent: () => agentDef, listAgents: () => [agentDef] },
    _engineFactory: engineFactory,
    _emitChild: (ev: any) => { if (ev.type === 'subagent_start') onStart?.(ev.nodeId); },
  } as unknown as ToolContext;
}

describe('a foreground agent as the process manager sees it', () => {
  it('is running with live activity while it works, and finished once it is done', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    let taskId = '';
    const engineFactory = () => ({
      submit: async function* () {
        yield { type: 'text_delta', text: 'one' };
        await sleep(40);
        yield { type: 'tool_use_start', toolName: 'file_read', input: {} };
        await gate;
        yield { type: 'text_delta', text: 'done' };
      },
    });
    const run = taskTool.execute({ prompt: 'review it', subagent_type: 'reviewer', description: 'Review flatten' }, ctxFor(engineFactory, (id) => { taskId = id; }));
    try {
      for (let i = 0; i < 200 && !pm.listAgents().length; i++) await sleep(10);
      const [running] = pm.listAgents();
      assert.ok(running, 'registered while it runs');
      assert.equal(running!.id, taskId);
      assert.equal(running!.status, 'running');
      assert.equal(running!.mode, 'foreground');
      assert.equal(running!.label, 'Review flatten');
      const first = running!.lastActivity;
      for (let i = 0; i < 200 && pm.getAgent(taskId)!.lastActivity === first; i++) await sleep(10);
      assert.ok(pm.getAgent(taskId)!.lastActivity > first, 'its events count as activity');
    } finally {
      release();
    }
    await run;
    assert.equal(pm.getAgent(taskId)?.status, 'completed');
    assert.equal(pm.hasForegroundAbort(taskId), false);
  });

  it('an agent promoted to the background is a tracked agent, not a second foreground record', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    const engineFactory = () => ({
      submit: async function* () {
        yield { type: 'text_delta', text: 'one' };
        await gate;
      },
    });
    const run = taskTool.execute({ prompt: 'long job', subagent_type: 'reviewer', run_in_background: true }, ctxFor(engineFactory));
    const out = await run;
    assert.match(String(out.output), /Agent started in the background/);
    assert.deepEqual(pm.listAgents().filter((a) => a.mode === 'foreground'), []);
    assert.ok(pm.listAgents().some((a) => a.mode === 'background'));
    release();
  });
});
