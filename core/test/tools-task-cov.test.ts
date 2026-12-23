import { aliasTarget } from '../src/model-registry-model-env-toggles';
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as child_process from 'child_process';

import {
  taskTool,
  getAgentByName,
  getAgentNameById,
  resetAgentRegistry,
  checkAgentCaps,
  shouldAllowNestedTask,
  getSubagentDepthContext,
  filterToolsForAgent,
  DEFAULT_MAX_AGENTS_PER_SESSION,
  DEFAULT_MAX_CONCURRENT_AGENTS,
  SUBAGENT_SYSTEM_PROMPT,
  SUBAGENT_RETURN_DIRECTIVE,
} from '../src/tools/task';
import { scoutTool } from '../src/tools/scout';
import { projectStateDir } from '../src/reference-journal';
import {
  teamCreateTool,
  teamDeleteTool,
  getCurrentTeam,
  resetTeam,
} from '../src/tools/team';
import { taskListTool } from '../src/tools/task-list';
import { createDefaultTools } from '../src/tools/index';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext } from '../src/types';

function ctx(overrides?: Partial<ToolContext>): ToolContext {
  return {
    cwd: process.cwd(),
    abortSignal: new AbortController().signal,
    ...overrides,
  };
}

function gen(events: any[]) {
  return async function* (_p: string) {
    for (const e of events) yield e;
  };
}

const sleep = (ms: number) => new Promise(r => setTimeout(r, ms));

// ===========================================================================
// task.ts — pure helpers
// ===========================================================================

describe('task.ts pure helpers', () => {
  beforeEach(() => resetAgentRegistry());

  it('shouldAllowNestedTask compares depth to max', () => {
    assert.equal(shouldAllowNestedTask(0, 5), true);
    assert.equal(shouldAllowNestedTask(5, 5), false);
    assert.equal(shouldAllowNestedTask(6, 5), false);
  });

  it('getSubagentDepthContext increments depth and carries max', () => {
    assert.deepEqual(getSubagentDepthContext(2, 7), { _agentDepth: 3, _maxAgentDepth: 7 });
  });

  it('filterToolsForAgent — explore keeps only read-only tools (incl. read-only bash)', () => {
    const all = createDefaultTools(process.cwd()).getAll();
    const explore = filterToolsForAgent(all, 'explore');
    const names = explore.map(t => t.name);
    assert.ok(names.includes('file_read'));
    assert.ok(!names.includes('file_edit'));
    // Explore now RETAINS bash for read-only shell ops (git status/log/diff, ls,
    // cat, head, tail, find, grep) — parity with the reference's Explore agent — but the
    // bash it keeps is the read-only-guarded variant (isReadOnly pinned true).
    assert.ok(names.includes('bash'));
    const bash = explore.find(t => t.name === 'bash')!;
    assert.equal(bash.isReadOnly, true);
  });

  it('filterToolsForAgent — general at shallow depth keeps task tool', () => {
    const all = createDefaultTools(process.cwd()).getAll();
    const names = filterToolsForAgent(all, 'general', 0, 5).map(t => t.name);
    assert.ok(names.includes('task'));
  });

  it('filterToolsForAgent — general at/over max depth strips task tool', () => {
    const all = createDefaultTools(process.cwd()).getAll();
    const names = filterToolsForAgent(all, 'general', 5, 5).map(t => t.name);
    assert.ok(!names.includes('task'));
    assert.ok(names.includes('file_read'));
  });

  it('filterToolsForAgent — defaults maxDepth when omitted', () => {
    const all = createDefaultTools(process.cwd()).getAll();
    // depth undefined -> 0, maxDepth undefined -> DEFAULT (5); nesting allowed.
    const names = filterToolsForAgent(all, 'general').map(t => t.name);
    assert.ok(names.includes('task'));
  });

  it('checkAgentCaps — allows under caps', () => {
    assert.equal(checkAgentCaps({}), null);
    assert.equal(checkAgentCaps({ _agentSpawnCount: { value: 0 } }), null);
  });

  it('checkAgentCaps — blocks at session cap', () => {
    const err = checkAgentCaps({ _agentSpawnCount: { value: DEFAULT_MAX_AGENTS_PER_SESSION } });
    assert.ok(err && err.includes('session cap reached'));
  });

  it('checkAgentCaps — blocks at concurrent cap', () => {
    const fakePm = { runningAgentCount: () => DEFAULT_MAX_CONCURRENT_AGENTS } as any;
    const err = checkAgentCaps({ processManager: fakePm });
    assert.ok(err && err.includes('Concurrent agent cap reached'));
  });

  it('checkAgentCaps — allows when concurrent count is below cap', () => {
    const fakePm = { runningAgentCount: () => 0 } as any;
    assert.equal(checkAgentCaps({ processManager: fakePm, _maxConcurrentAgents: 3 }), null);
  });

  it('getAgentByName / getAgentNameById resolve a registered foreground agent', async () => {
    resetAgentRegistry();
    assert.equal(getAgentByName('scout1'), undefined);
    await taskTool.execute(
      { prompt: 'do work', mode: 'explore', name: 'scout1' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
      }),
    );
    const id = getAgentByName('scout1');
    assert.ok(id && id.startsWith('agent-'), 'name should map to an agent id');
    assert.equal(getAgentNameById(id!), 'scout1', 'reverse lookup by id returns the name');
    assert.equal(getAgentNameById('agent-does-not-exist'), undefined, 'unknown id returns undefined');
  });
});

// ===========================================================================
// task.ts — run_in_background coercion + sub-agent return directive
// ===========================================================================

describe('taskTool — run_in_background string coercion', () => {
  beforeEach(() => resetAgentRegistry());

  it('treats the STRING "true" as background (providers serialize bools as strings)', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-coerce-'));
    const pm = new ProcessManager(tmp);
    const r = await taskTool.execute(
      { prompt: 'do work', run_in_background: 'true' as any },
      ctx({
        cwd: tmp,
        processManager: pm,
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
      }),
    );
    fs.rmSync(tmp, { recursive: true, force: true });
    assert.ok(r.output.includes('Agent started in the background'), `expected background path, got: ${r.output}`);
  });

  it('a real boolean true still backgrounds', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-bool-'));
    const pm = new ProcessManager(tmp);
    const r = await taskTool.execute(
      { prompt: 'do work', run_in_background: true },
      ctx({
        cwd: tmp,
        processManager: pm,
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
      }),
    );
    fs.rmSync(tmp, { recursive: true, force: true });
    assert.ok(r.output.includes('Agent started in the background'));
  });

  it('a non-true value stays foreground', async () => {
    let submitted = '';
    await taskTool.execute(
      { prompt: 'fg work', run_in_background: 'false' as any },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: (p: string) => { submitted = p; return gen([{ type: 'text_delta', text: 'ok' }])(p); } }),
      }),
    );
    // foreground path ran (it submitted the prompt inline rather than returning a task id)
    assert.ok(submitted.includes('fg work'));
  });
});

describe('taskTool — agent return-and-stop directive', () => {
  beforeEach(() => resetAgentRegistry());

  it('uses the lean system prompt (not a stapled directive) for a mode-only agent (ui#13)', async () => {
    let submitted = '';
    let sysPrompt: string | undefined;
    await taskTool.execute(
      { prompt: 'Reply with one word: red' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: (cfg: any) => { sysPrompt = cfg.systemPrompt; return { submit: (p: string) => { submitted = p; return gen([{ type: 'text_delta', text: 'red' }])(p); } }; },
      }),
    );
    // The return-and-STOP framing now lives in the dedicated lean SYSTEM prompt, which
    // replaces the full coding stance — so the task prompt reaches the sub-agent verbatim
    // and the old user-message directive is no longer stapled.
    assert.equal(sysPrompt, SUBAGENT_SYSTEM_PROMPT);
    assert.match(sysPrompt!, /STOP/);
    assert.equal(submitted, 'Reply with one word: red');
    assert.ok(!submitted.includes(SUBAGENT_RETURN_DIRECTIVE), 'no stapled user-message directive for mode-only tasks');
  });

  it('does NOT prepend the directive for a named subagent_type (own identity)', async () => {
    let submitted = '';
    await taskTool.execute(
      { prompt: 'verify the fix', subagent_type: 'verifier' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _skillManager: {
          getAgent: () => ({ name: 'verifier', systemPrompt: 'You are a verifier.' }),
          listAgents: () => [],
        } as any,
        _engineFactory: () => ({ submit: (p: string) => { submitted = p; return gen([{ type: 'text_delta', text: 'ok' }])(p); } }),
      }),
    );
    assert.equal(submitted, 'verify the fix', 'subagent_type task prompt is passed verbatim');
  });
});

// ===========================================================================
// task.ts — resume path
// ===========================================================================

describe('taskTool — resume', () => {
  beforeEach(() => resetAgentRegistry());

  it('resumes a registered name by reusing its prior session id', async () => {
    const seen: string[] = [];
    const context = ctx({
      _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
      _engineFactory: (cfg: any) => { seen.push(cfg.sessionId); return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
    });
    await taskTool.execute({ prompt: 'first', mode: 'explore', name: 'resumable' }, context);
    // The name resolves to the agent id, whose stored session is reused.
    assert.ok(getAgentByName('resumable'), 'name registered after spawn');
    const r = await taskTool.execute({ prompt: 'follow up', resume: 'resumable' }, context);
    assert.ok(!r.isError, r.output);
    assert.equal(seen.length, 2);
    assert.equal(seen[1], seen[0], 'resume continues on the original session');
  });

  it('errors when resuming an unregistered id (no prior session)', async () => {
    const r = await taskTool.execute({ prompt: 'follow up', resume: 'agent-raw-id' }, ctx());
    assert.ok(r.isError);
    assert.match(r.output, /no resumable agent found for "agent-raw-id"/);
  });
});

// ===========================================================================
// task.ts — caps & limiter gating in execute
// ===========================================================================

describe('taskTool — spawn gating', () => {
  beforeEach(() => resetAgentRegistry());

  it('blocks spawn when the session cap is already reached', async () => {
    const r = await taskTool.execute(
      { prompt: 'blocked', mode: 'explore' },
      ctx({ _agentSpawnCount: { value: DEFAULT_MAX_AGENTS_PER_SESSION } }),
    );
    assert.ok(r.isError);
    assert.ok(r.output.includes('session cap reached'));
  });

  it('blocks spawn when the lifetime agent budget is exhausted', async () => {
    const r = await taskTool.execute(
      { prompt: 'blocked', mode: 'explore' },
      ctx({
        subagentLimiter: {
          isLifetimeBudgetExhausted: () => true,
          maxLifetime: 7,
          recordSpawn: () => {},
        } as any,
      }),
    );
    assert.ok(r.isError);
    assert.ok(r.output.includes('Session agent limit reached (7)'));
  });

  it('records a spawn on the limiter for a normal foreground run', async () => {
    let recorded = 0;
    await taskTool.execute(
      { prompt: 'go', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        subagentLimiter: {
          isLifetimeBudgetExhausted: () => false,
          maxLifetime: 50,
          recordSpawn: () => { recorded++; },
        } as any,
        _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
      }),
    );
    assert.equal(recorded, 1);
  });
});

// ===========================================================================
// task.ts — SUPERINFERENCE_SUBAGENT_MODEL env override
// ===========================================================================

describe('taskTool — env agent model', () => {
  const ORIG = process.env.SUPERINFERENCE_SUBAGENT_MODEL;
  beforeEach(() => resetAgentRegistry());
  afterEach(() => {
    if (ORIG === undefined) delete process.env.SUPERINFERENCE_SUBAGENT_MODEL;
    else process.env.SUPERINFERENCE_SUBAGENT_MODEL = ORIG;
  });

  it('applies the env model (alias-resolved) when no model/agentModel is set', async () => {
    process.env.SUPERINFERENCE_SUBAGENT_MODEL = 'haiku';
    let cfg: any = null;
    await taskTool.execute(
      { prompt: 'go', mode: 'general' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: (c: any) => { cfg = c; return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
      }),
    );
    assert.equal(cfg.provider.model, aliasTarget('haiku'));
  });

  it('passes a non-alias env model through verbatim', async () => {
    process.env.SUPERINFERENCE_SUBAGENT_MODEL = 'my-custom-model';
    let cfg: any = null;
    await taskTool.execute(
      { prompt: 'go', mode: 'general' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: (c: any) => { cfg = c; return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
      }),
    );
    assert.equal(cfg.provider.model, 'my-custom-model');
  });
});

// ===========================================================================
// task.ts — foreground extras: name registration + output budget spill
// ===========================================================================

describe('taskTool — foreground extras', () => {
  beforeEach(() => resetAgentRegistry());

  it('registers a name for a foreground agent', async () => {
    await taskTool.execute(
      { prompt: 'named run', mode: 'explore', name: 'fg-named' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
      }),
    );
    assert.ok(getAgentByName('fg-named'));
  });

  it('caps the agent transcript to outputBudget.taskMaxChars (spills overflow)', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-spill-'));
    try {
      const big = 'X'.repeat(5000);
      const r = await taskTool.execute(
        { prompt: 'chatty', mode: 'explore' },
        ctx({
          cwd: tmp,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          outputBudget: { taskMaxChars: 200 },
          _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: big }]) }),
        }),
      );
      assert.ok(!r.isError);
      // The full 5000-char body must not survive verbatim once capped at 200.
      assert.ok(!r.output.includes(big), 'oversized transcript must be spilled, not inlined');
      assert.ok(r.output.length < big.length);
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// task.ts — git worktree isolation
// ===========================================================================

describe('taskTool — worktree isolation', () => {
  beforeEach(() => resetAgentRegistry());

  it('fails cleanly when a worktree cannot be created (non-git cwd)', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-nogit-'));
    try {
      const r = await taskTool.execute(
        { prompt: 'isolated', mode: 'explore', isolation: 'worktree' },
        ctx({
          cwd: tmp,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
        }),
      );
      assert.ok(r.isError);
      assert.ok(r.output.includes('Failed to create worktree'));
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('runs in an isolated worktree and cleans it up when no changes remain', async () => {
    const repo = fs.mkdtempSync(path.join(os.tmpdir(), 'si-wt-'));
    const remote = fs.mkdtempSync(path.join(os.tmpdir(), 'si-wt-remote-'));
    const g = (args: string, cwd = repo) =>
      child_process.execSync(`git ${args}`, { cwd, encoding: 'utf-8', stdio: 'pipe' });
    try {
      child_process.execSync('git init -q -b main', { cwd: repo });
      g('config user.email t@t.t');
      g('config user.name t');
      fs.writeFileSync(path.join(repo, 'a.txt'), 'hi\n');
      g('add -A');
      g('commit -qm init');
      child_process.execSync('git init -q --bare', { cwd: remote });
      g(`remote add origin "${remote}"`);
      g('push -q origin main');

      let runCwd = '';
      const r = await taskTool.execute(
        { prompt: 'isolated clean run', mode: 'explore', isolation: 'worktree' },
        ctx({
          cwd: repo,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          _engineFactory: (cfg: any) => {
            runCwd = cfg.cwd;
            return { submit: gen([{ type: 'text_delta', text: 'done' }]) };
          },
        }),
      );
      assert.ok(!r.isError, r.output);
      assert.ok(runCwd.includes(path.join('.ami', 'worktrees')),
        'agent must run inside the worktree path');
      assert.ok(r.output.includes('worktree cleaned up'),
        'a change-free worktree must be cleaned up');
      assert.ok(!fs.existsSync(runCwd), 'the worktree directory must be removed');
    } finally {
      fs.rmSync(repo, { recursive: true, force: true });
      fs.rmSync(remote, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// task.ts — background: stall timeout + abort function
// ===========================================================================

describe('taskTool — background lifecycle', () => {
  const ORIG = process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS;
  beforeEach(() => resetAgentRegistry());
  afterEach(() => {
    if (ORIG === undefined) delete process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS;
    else process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS = ORIG;
  });

  it('terminates and marks killed when a background agent stalls', async () => {
    process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS = '40';
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-stall-'));
    const pm = new ProcessManager(tmp);
    let shutdownCalled = false;
    try {
      async function* stallingSubmit(): AsyncGenerator<any> {
        yield { type: 'text_delta', text: 'begin' };
        await sleep(220);
        yield { type: 'text_delta', text: 'late' };
      }
      const res = await taskTool.execute(
        { prompt: 'bg stall', run_in_background: true },
        ctx({
          cwd: tmp,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          processManager: pm,
          _engineFactory: () => ({ submit: stallingSubmit, shutdown: () => { shutdownCalled = true; } }),
        }),
      );
      const taskId = res.output.match(/agent-[a-f0-9]+/)![0];
      await sleep(400);
      const outputPath = path.join(projectStateDir(tmp, 'tasks'), `${taskId}.output`);
      const content = fs.readFileSync(outputPath, 'utf-8');
      assert.ok(content.includes('stalled'), `stall notice must be written, got: "${content}"`);
      assert.ok(shutdownCalled, 'stalled agent engine must be shut down');
      const entry = (pm as any).processes.get(taskId);
      // A stall-termination is a KILL, not a crash — distinct from a genuine error.
      assert.equal(entry.status, 'killed');
    } finally {
      pm.cleanup();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('registers an abort function that aborts the agent when killed', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-abort-'));
    const pm = new ProcessManager(tmp);
    let resolveHold!: () => void;
    const hold = new Promise<void>(r => { resolveHold = r; });
    try {
      async function* holdingSubmit(): AsyncGenerator<any> {
        yield { type: 'text_delta', text: 'running' };
        await hold;
      }
      const res = await taskTool.execute(
        { prompt: 'bg abort', run_in_background: true },
        ctx({
          cwd: tmp,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          processManager: pm,
          _engineFactory: () => ({ submit: holdingSubmit, shutdown: () => {} }),
        }),
      );
      const taskId = res.output.match(/agent-[a-f0-9]+/)![0];
      await sleep(40);
      const entry = (pm as any).processes.get(taskId);
      assert.ok(entry, 'agent must be registered');
      // Invoking the registered kill routes through the abortFn -> subAbort.abort()
      assert.doesNotThrow(() => entry.proc.kill());
      resolveHold();
      await sleep(60);
    } finally {
      pm.cleanup();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// task.ts — subagent_type nested-task stripping at max depth
// ===========================================================================

describe('taskTool — subagent_type at max nesting depth', () => {
  beforeEach(() => resetAgentRegistry());

  it('strips the task tool from an agent-def allow-list when depth >= maxDepth', async () => {
    let cfg: any = null;
    await taskTool.execute(
      { prompt: 'deep', subagent_type: 'deep-tools' },
      ctx({
        _agentDepth: 5,
        _maxAgentDepth: 5,
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _skillManager: {
          getAgent: () => ({ name: 'deep-tools', tools: ['file_read', 'grep', 'task'] }),
          listAgents: () => [],
        } as any,
        _engineFactory: (c: any) => { cfg = c; return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
      }),
    );
    const names = cfg.tools.map((t: any) => t.name);
    assert.ok(names.includes('file_read'));
    assert.ok(!names.includes('task'), 'task must be stripped at/over max depth even if allow-listed');
  });

  it('strips the task tool from an agent-def deny-list run when depth >= maxDepth', async () => {
    let cfg: any = null;
    await taskTool.execute(
      { prompt: 'deep', subagent_type: 'deep-deny' },
      ctx({
        _agentDepth: 6,
        _maxAgentDepth: 5,
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _skillManager: {
          getAgent: () => ({ name: 'deep-deny', disallowedTools: ['bash'] }),
          listAgents: () => [],
        } as any,
        _engineFactory: (c: any) => { cfg = c; return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
      }),
    );
    const names = cfg.tools.map((t: any) => t.name);
    assert.ok(!names.includes('bash'), 'deny-listed bash excluded');
    assert.ok(!names.includes('task'), 'task stripped past max depth');
    assert.ok(names.includes('file_read'));
  });

  it('never passes plan_mode to an agent engine (default general mode)', async () => {
    // plan_mode is interactive-only: a subagent entering it hangs forever
    // "awaiting user approval" and corrupts the parent's module-global plan state.
    let cfg: any = null;
    await taskTool.execute(
      { prompt: 'review something' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: (c: any) => { cfg = c; return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
      }),
    );
    const names = cfg.tools.map((t: any) => t.name);
    assert.ok(!names.includes('plan_mode'), 'plan_mode must never reach an agent');
    assert.ok(names.includes('file_read'), 'other tools still present');
  });

  it('strips plan_mode even when an agent-def explicitly allow-lists it', async () => {
    let cfg: any = null;
    await taskTool.execute(
      { prompt: 'planful', subagent_type: 'planner' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _skillManager: {
          getAgent: () => ({ name: 'planner', tools: ['file_read', 'plan_mode', 'task'] }),
          listAgents: () => [],
        } as any,
        _engineFactory: (c: any) => { cfg = c; return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
      }),
    );
    const names = cfg.tools.map((t: any) => t.name);
    assert.ok(!names.includes('plan_mode'), 'the universal guard removes an allow-listed plan_mode');
    assert.ok(names.includes('file_read'));
  });
});

// ===========================================================================
// task.ts — abort forwarding + hook promise rejection handling
// ===========================================================================

describe('taskTool — abort & hook rejection handling', () => {
  beforeEach(() => resetAgentRegistry());

  it('forwards a parent abort to the agent controller', async () => {
    const parent = new AbortController();
    let sawSecond = false;
    async function* submit(): AsyncGenerator<any> {
      yield { type: 'text_delta', text: 'a' };
      parent.abort(); // fires the once-listener -> forwardAbort -> subAbort.abort()
      yield { type: 'text_delta', text: 'b' };
      sawSecond = true;
    }
    const r = await taskTool.execute(
      { prompt: 'abortable', mode: 'explore' },
      ctx({
        abortSignal: parent.signal,
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit }),
      }),
    );
    assert.ok(sawSecond, 'generator drains past the abort');
    assert.ok(r.output.includes('a'));
  });

  it('swallows rejected subagent-start/stop hooks on the success path', async () => {
    const r = await taskTool.execute(
      { prompt: 'hooks reject', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _hookManager: {
          executeSubagentStart: () => Promise.reject(new Error('start boom')),
          executeSubagentStop: () => Promise.reject(new Error('stop boom')),
        } as any,
        _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
      }),
    );
    assert.ok(!r.isError, 'rejected hook promises must not fail the task');
    assert.ok(r.output.includes('ok'));
  });

  it('swallows a rejected subagent-stop hook on the error path', async () => {
    async function* boom(): AsyncGenerator<any> {
      yield { type: 'text_delta', text: 'partial' };
      throw new Error('stream failure');
    }
    const r = await taskTool.execute(
      { prompt: 'hooks reject on error', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _hookManager: {
          executeSubagentStart: async () => {},
          executeSubagentStop: () => Promise.reject(new Error('stop boom')),
        } as any,
        _engineFactory: () => ({ submit: boom }),
      }),
    );
    assert.ok(r.isError);
    assert.ok(r.output.includes('stream failure'));
  });

  it('swallows a background IIFE failure when its output file cannot be opened', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-iife-'));
    try {
      const r = await taskTool.execute(
        { prompt: 'bg iife throw', run_in_background: true },
        ctx({
          cwd: tmp,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          _engineFactory: () => {
            // Remove the tasks dir created synchronously by execute, so the
            // background IIFE's fs.openSync throws ENOENT and the IIFE rejects
            // into its trailing .catch(() => {}).
            fs.rmSync(projectStateDir(tmp, 'tasks'), { recursive: true, force: true });
            return { submit: gen([{ type: 'text_delta', text: 'never written' }]) };
          },
        }),
      );
      assert.ok(r.output.includes('Agent started in the background'), 'sync part still succeeds');
      await sleep(60); // let the rejected IIFE settle without crashing the process
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// task.ts — background event rendering + no-output + limiter/name
// ===========================================================================

describe('taskTool — background event streaming', () => {
  beforeEach(() => resetAgentRegistry());

  it('renders every background event type to the output file', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-events-'));
    const pm = new ProcessManager(tmp);
    let recorded = 0;
    const bigOutput = Array.from({ length: 25 }, (_, i) => `line ${i}`).join('\n');
    try {
      const events = [
        { type: 'thinking_delta', text: '[thinking] ' },
        { type: 'text_delta', text: 'answer body ' },
        { type: 'tool_use_start', toolName: 'bash', input: { command: 'ls -la' } },
        { type: 'tool_use_start', toolName: 'file_read', input: { file_path: '/etc/hosts' } },
        { type: 'tool_use_start', toolName: 'glob', input: { pattern: '**/*' } },
        { type: 'tool_use_progress', data: 'progress chunk' },
        { type: 'tool_use_progress' }, // data undefined -> `|| ''`
        { type: 'tool_use_result', output: bigOutput },
        { type: 'tool_use_result', output: 'short out' },
        { type: 'usage_update', stats: { totalTokens: 123 } },
      ];
      const res = await taskTool.execute(
        { prompt: 'rich bg', run_in_background: true, name: 'bg-rich', description: 'rich label' },
        ctx({
          cwd: tmp,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          processManager: pm,
          subagentLimiter: {
            isLifetimeBudgetExhausted: () => false, maxLifetime: 99, recordSpawn: () => { recorded++; },
          } as any,
          _engineFactory: () => ({ submit: gen(events) }),
        }),
      );
      const taskId = res.output.match(/agent-[a-f0-9]+/)![0];
      assert.equal(getAgentByName('bg-rich'), taskId, 'bg agent name registered');
      assert.equal(recorded, 1, 'limiter.recordSpawn called on bg path');
      await sleep(120);
      const content = fs.readFileSync(path.join(projectStateDir(tmp, 'tasks'), `${taskId}.output`), 'utf-8');
      assert.ok(content.includes('[thinking] '), 'thinking_delta written');
      assert.ok(content.includes('answer body'), 'text_delta written');
      assert.ok(content.includes('ls -la'), 'tool_use_start command summary');
      assert.ok(content.includes('/etc/hosts'), 'tool_use_start file_path summary');
      assert.ok(content.includes('glob'), 'tool_use_start JSON-fallback summary');
      assert.ok(content.includes('progress chunk'), 'tool_use_progress written');
      assert.ok(content.includes('more lines)'), 'tool_use_result truncation suffix for >20 lines');
      assert.ok(content.includes('short out'), 'small tool_use_result written verbatim');
      const entry = (pm as any).processes.get(taskId);
      assert.equal(entry.tokenCount, 123, 'usage_update updates token count');
      assert.equal(entry.status, 'completed');
    } finally {
      pm.cleanup();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('writes a streamed tool output once: its result adds only what the stream did not say', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-stream-'));
    const pm = new ProcessManager(tmp);
    const forty = Array.from({ length: 40 }, (_, i) => `streamed line ${i + 1}`).join('\n');
    try {
      const events = [
        { type: 'tool_use_start', toolName: 'bash', toolCallId: 'c1', input: { command: 'print forty lines' } },
        { type: 'tool_use_progress', toolCallId: 'c1', data: `${forty.slice(0, 200)}` },
        { type: 'tool_use_progress', toolCallId: 'c1', data: `${forty.slice(200)}\n` },
        { type: 'tool_use_result', toolCallId: 'c1', toolName: 'bash', output: `${forty}\nExit code: 3`, isError: true },
        // A result that does not repeat its stream (reformatted) is still written whole.
        { type: 'tool_use_start', toolName: 'bash', toolCallId: 'c2', input: { command: 'other' } },
        { type: 'tool_use_progress', toolCallId: 'c2', data: 'raw progress' },
        { type: 'tool_use_result', toolCallId: 'c2', toolName: 'bash', output: 'formatted result', isError: false },
        // A stream the result repeats exactly adds nothing, and the next line starts on its own row.
        { type: 'tool_use_start', toolName: 'bash', toolCallId: 'c3', input: { command: 'echo same' } },
        { type: 'tool_use_progress', toolCallId: 'c3', data: 'same' },
        { type: 'tool_use_result', toolCallId: 'c3', toolName: 'bash', output: 'same', isError: false },
        { type: 'text_delta', text: 'after' },
      ];
      const res = await taskTool.execute(
        { prompt: 'stream bg', run_in_background: true, name: 'bg-stream', description: 'stream label' },
        ctx({ cwd: tmp, _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' }, processManager: pm, _engineFactory: () => ({ submit: gen(events) }) }),
      );
      const taskId = res.output.match(/agent-[a-f0-9]+/)![0];
      await sleep(120);
      const content = fs.readFileSync(path.join(projectStateDir(tmp, 'tasks'), `${taskId}.output`), 'utf-8');
      for (const n of [1, 20, 21, 40]) {
        assert.equal(content.split(`streamed line ${n}\n`).length - 1, 1, `line ${n} is written once:\n${content}`);
      }
      assert.match(content, /streamed line 40\nExit code: 3\n/, 'the exit code the stream did not carry follows it');
      assert.match(content, /raw progress\nformatted result\n/, 'a result that differs from its stream is written');
      assert.match(content, /\nsame\n\nafter|\nsame\nafter/, 'a repeated result adds nothing');
      assert.equal(content.split('same').length - 1, 2, `"same" appears in the command and the stream only:\n${content}`);
    } finally {
      pm.cleanup();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('writes a placeholder when a background agent produces no output', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-empty-'));
    try {
      const res = await taskTool.execute(
        { prompt: 'silent bg', run_in_background: true },
        ctx({
          cwd: tmp,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          _engineFactory: () => ({ submit: gen([{ type: 'turn_complete', content: null, toolCalls: [] }]) }),
        }),
      );
      const taskId = res.output.match(/agent-[a-f0-9]+/)![0];
      await sleep(80);
      const content = fs.readFileSync(path.join(projectStateDir(tmp, 'tasks'), `${taskId}.output`), 'utf-8');
      assert.ok(content.includes('agent produced no output'));
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// task.ts — foreground event handling: effort, stall-break, activity cap, usage
// ===========================================================================

describe('taskTool — foreground event handling', () => {
  const ORIG = process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS;
  beforeEach(() => resetAgentRegistry());
  afterEach(() => {
    if (ORIG === undefined) delete process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS;
    else process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS = ORIG;
  });

  it('passes an explicit effort override into the agent thinking config', async () => {
    let cfg: any = null;
    await taskTool.execute(
      { prompt: 'think hard', mode: 'explore', effort: 'high' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _parentThinking: { enabled: false, level: 'low' } as any,
        _engineFactory: (c: any) => { cfg = c; return { submit: gen([{ type: 'text_delta', text: 'ok' }]) }; },
      }),
    );
    assert.deepEqual(cfg.thinking, { enabled: true, level: 'high' });
  });

  it('breaks the foreground loop once a stall is detected mid-stream', async () => {
    process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS = '40';
    async function* reyield(): AsyncGenerator<any> {
      yield { type: 'text_delta', text: 'early' };
      await sleep(220);           // exceed stall timeout -> stalled = true
      yield { type: 'text_delta', text: 'late' };   // re-entry hits `if (stalled) break`
    }
    const r = await taskTool.execute(
      { prompt: 'fg stall break', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: reyield }),
      }),
    );
    assert.ok(r.output.includes('timed out'), 'foreground stall message appended');
    assert.ok(!r.output.includes('late'), 'post-stall event is not consumed (loop broke)');
  });

  it('caps the recent-activity ring buffer past five tool calls and tolerates usage without totals', async () => {
    const events: any[] = [];
    for (let i = 0; i < 7; i++) events.push({ type: 'tool_use_start', toolName: `tool${i}` });
    events.push({ type: 'usage_update', stats: {} }); // totalTokens undefined -> `?? totalTokens`
    events.push({ type: 'text_delta', text: 'done after many tools' });
    const r = await taskTool.execute(
      { prompt: 'many tools', mode: 'general' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: gen(events) }),
      }),
    );
    assert.ok(!r.isError);
    assert.ok(r.output.includes('7 tool calls'), 'tool call count reflected in stats');
    assert.ok(r.output.includes('0 tokens'), 'missing usage totals default to 0');
  });
});

// ===========================================================================
// task.ts — subagent_type not-found with no available agents
// ===========================================================================

describe('taskTool — subagent_type not found (no agents)', () => {
  beforeEach(() => resetAgentRegistry());
  it('lists "(none)" when no agent definitions are registered', async () => {
    const r = await taskTool.execute(
      { prompt: 'x', subagent_type: 'ghost' },
      ctx({
        _skillManager: { getAgent: () => null, listAgents: () => [] } as any,
      }),
    );
    assert.ok(r.isError);
    assert.ok(r.output.includes('(none)'));
  });
});

// ===========================================================================
// task.ts — worktree cleanup swallows git failures
// ===========================================================================

describe('taskTool — worktree cleanup error handling', () => {
  beforeEach(() => resetAgentRegistry());

  it('swallows git errors when inspecting the worktree for cleanup', async () => {
    const repo = fs.mkdtempSync(path.join(os.tmpdir(), 'si-wtc-'));
    const g = (args: string) => child_process.execSync(`git ${args}`, { cwd: repo, stdio: 'pipe' });
    try {
      child_process.execSync('git init -q -b main', { cwd: repo });
      g('config user.email t@t.t');
      g('config user.name t');
      fs.writeFileSync(path.join(repo, 'a.txt'), 'hi\n');
      g('add -A');
      g('commit -qm init');

      const r = await taskTool.execute(
        { prompt: 'self-destruct worktree', mode: 'explore', isolation: 'worktree' },
        ctx({
          cwd: repo,
          _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
          _engineFactory: (cfg: any) => ({
            submit: async function* () {
              yield { type: 'text_delta', text: 'bye' };
              // Remove the worktree out from under the cleanup step so its
              // `git status` execSync throws and the catch {} swallows it.
              fs.rmSync(cfg.cwd, { recursive: true, force: true });
            },
          }),
        }),
      );
      assert.ok(!r.isError, r.output);
      assert.ok(!r.output.includes('cleaned up'), 'cleanup aborted by the swallowed git error');
    } finally {
      fs.rmSync(repo, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// scout.ts
// ===========================================================================

describe('scoutTool', () => {
  it('definition is read-only and named scout', () => {
    assert.equal(scoutTool.name, 'scout');
    assert.equal(scoutTool.isReadOnly, true);
    assert.ok(scoutTool.inputSchema.required?.includes('repo'));
  });

  it('clones an absolute-path repo, surfaces README + a query match', async () => {
    const src = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-src-'));
    const work = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-work-'));
    try {
      child_process.execSync('git init -q', { cwd: src });
      child_process.execSync('git config user.email t@t.t', { cwd: src });
      child_process.execSync('git config user.name t', { cwd: src });
      fs.writeFileSync(path.join(src, 'README.md'), '# Demo\nNEEDLE_TOKEN in readme\n');
      fs.writeFileSync(path.join(src, 'code.ts'), 'const NEEDLE_TOKEN = 1;\n');
      child_process.execSync('git add -A', { cwd: src });
      child_process.execSync('git commit -qm init', { cwd: src });

      const r = await scoutTool.execute({ repo: src, query: 'NEEDLE_TOKEN' }, ctx({ cwd: work }));
      assert.ok(!r.isError, r.output);
      assert.ok(r.output.includes('# Demo'), 'README content surfaced');
      assert.ok(r.output.includes('code.ts'), 'file listing surfaced');
      assert.ok(r.output.includes('Search results for "NEEDLE_TOKEN"'), 'query header present');
      assert.ok(r.output.includes('NEEDLE_TOKEN'), 'grep match surfaced');

      // Second call: cache hit (no re-clone, path already present).
      const cached = await scoutTool.execute({ repo: src }, ctx({ cwd: work }));
      assert.ok(!cached.isError);
      assert.ok(cached.output.includes('code.ts'));

      // Query with no match: grep returns non-zero -> caught, empty results.
      const noMatch = await scoutTool.execute({ repo: src, query: 'ZZ_NOT_PRESENT_ZZ' }, ctx({ cwd: work }));
      assert.ok(!noMatch.isError);
      assert.ok(!noMatch.output.includes('Search results for'), 'no results header when nothing matched');
    } finally {
      fs.rmSync(src, { recursive: true, force: true });
      fs.rmSync(work, { recursive: true, force: true });
    }
  });

  it('handles file:// URLs and a repo with no README (cache-hit path, no query)', async () => {
    const work = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-nordme-'));
    try {
      // Pre-seed the cache so no clone happens; repoName derives from the raw repo string.
      const repoStr = 'file:///seeded/repo';
      const repoName = repoStr.replace(/[^a-zA-Z0-9_-]/g, '_');
      const cached = path.join(projectStateDir(work, 'scout-cache'), repoName);
      fs.mkdirSync(cached, { recursive: true });
      // A cache hit is trusted only when its origin remote matches the request, so
      // seed a real git repo whose origin is the requested URL.
      child_process.execSync('git init -q', { cwd: cached });
      child_process.execSync(`git remote add origin ${repoStr}`, { cwd: cached });
      fs.writeFileSync(path.join(cached, 'main.go'), 'package main\n');

      const r = await scoutTool.execute({ repo: repoStr }, ctx({ cwd: work }));
      assert.ok(!r.isError, r.output);
      assert.ok(r.output.includes('main.go'));
      assert.ok(r.output.includes('### README:\n\n'), 'README section empty when none found');
    } finally {
      fs.rmSync(work, { recursive: true, force: true });
    }
  });

  it('expands owner/repo shorthand (else branch) via a seeded cache', async () => {
    const work = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-short-'));
    try {
      const repoStr = 'octo/widget';
      const repoName = repoStr.replace(/[^a-zA-Z0-9_-]/g, '_');
      const cached = path.join(projectStateDir(work, 'scout-cache'), repoName);
      fs.mkdirSync(cached, { recursive: true });
      // owner/repo shorthand expands to the GitHub https URL, which the cache's
      // origin must match for the hit to be trusted.
      child_process.execSync('git init -q', { cwd: cached });
      child_process.execSync('git remote add origin https://github.com/octo/widget', { cwd: cached });
      fs.writeFileSync(path.join(cached, 'readme.md'), 'lowercase readme body\n');
      const r = await scoutTool.execute({ repo: repoStr }, ctx({ cwd: work }));
      assert.ok(!r.isError);
      assert.ok(r.output.includes('lowercase readme body'), 'finds lowercase readme.md variant');
    } finally {
      fs.rmSync(work, { recursive: true, force: true });
    }
  });

  it('handles "." relative-path branch via a seeded cache', async () => {
    const work = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-rel-'));
    try {
      const repoStr = './local-thing';
      const repoName = repoStr.replace(/[^a-zA-Z0-9_-]/g, '_');
      const cached = path.join(projectStateDir(work, 'scout-cache'), repoName);
      fs.mkdirSync(cached, { recursive: true });
      // A relative repo path is used verbatim as the origin URL.
      child_process.execSync('git init -q', { cwd: cached });
      child_process.execSync(`git remote add origin ${repoStr}`, { cwd: cached });
      fs.writeFileSync(path.join(cached, 'x.py'), 'print(1)\n');
      const r = await scoutTool.execute({ repo: repoStr }, ctx({ cwd: work }));
      assert.ok(!r.isError);
      assert.ok(r.output.includes('x.py'));
    } finally {
      fs.rmSync(work, { recursive: true, force: true });
    }
  });

  it('returns an error when cloning a non-existent repo fails', async () => {
    const work = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-fail-'));
    try {
      const r = await scoutTool.execute(
        { repo: '/nonexistent/path/to/repo-xyz' },
        ctx({ cwd: work }),
      );
      assert.ok(r.isError);
      assert.ok(r.output.includes('Error scouting'));
    } finally {
      fs.rmSync(work, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// team.ts
// ===========================================================================

describe('teamCreateTool / teamDeleteTool', () => {
  let tmp: string;
  beforeEach(() => {
    resetTeam();
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-team-cov-'));
  });
  afterEach(() => {
    resetTeam();
    fs.rmSync(tmp, { recursive: true, force: true });
  });

  it('creates a team with a description and persists team.json', async () => {
    const r = await teamCreateTool.execute(
      { team_name: 'alpha', description: 'research squad' },
      ctx({ cwd: tmp }),
    );
    assert.ok(!r.isError);
    const team = getCurrentTeam();
    assert.equal(team?.name, 'alpha');
    assert.equal(team?.description, 'research squad');
    const saved = JSON.parse(
      fs.readFileSync(path.join(tmp, '.ami', 'teams', 'alpha', 'team.json'), 'utf-8'),
    );
    assert.equal(saved.name, 'alpha');
    assert.ok(fs.existsSync(path.join(tmp, '.ami', 'teams', 'alpha', 'memory')));
  });

  it('refuses to create a second team while one exists', async () => {
    await teamCreateTool.execute({ team_name: 'alpha' }, ctx({ cwd: tmp }));
    const r = await teamCreateTool.execute({ team_name: 'beta' }, ctx({ cwd: tmp }));
    assert.ok(r.isError);
    assert.ok(r.output.includes('already exists'));
  });

  it('rejects a team name that normalizes to empty', async () => {
    // U038: names are normalized to a filesystem-safe slug rather than rejected;
    // only a name that normalizes to EMPTY (all-unsafe chars) is still rejected.
    const r = await teamCreateTool.execute({ team_name: '...' }, ctx({ cwd: tmp }));
    assert.ok(r.isError);
    assert.ok(r.output.includes('alphanumeric'));
  });

  it('normalizes an unsafe team name to a filesystem-safe slug (U038)', async () => {
    const r = await teamCreateTool.execute({ team_name: 'bad/name' }, ctx({ cwd: tmp }));
    assert.ok(!r.isError, r.output);
    assert.ok(r.output.includes('bad-name'), r.output);
  });

  it('delete is a graceful no-op when there is no active team', async () => {
    const r = await teamDeleteTool.execute({}, ctx({ cwd: tmp }));
    // Parity: the reference returns a non-error "nothing to clean up" result.
    assert.ok(!r.isError);
    assert.ok(r.output.includes('nothing to clean up'));
  });

  it('deletes the active team and removes its directory', async () => {
    await teamCreateTool.execute({ team_name: 'gamma' }, ctx({ cwd: tmp }));
    const teamDir = path.join(tmp, '.ami', 'teams', 'gamma');
    assert.ok(fs.existsSync(teamDir));
    const r = await teamDeleteTool.execute({}, ctx({ cwd: tmp }));
    assert.ok(!r.isError);
    assert.ok(r.output.includes('deleted'));
    assert.equal(getCurrentTeam(), null);
    assert.ok(!fs.existsSync(teamDir));
  });

  it('swallows rmSync failures during delete (catch branch) but still clears the team', async () => {
    // Create the team in a writable dir so currentTeam is set.
    await teamCreateTool.execute({ team_name: 'delta' }, ctx({ cwd: tmp }));
    // Build a second cwd where the computed teamDir cannot be removed:
    // make the parent `teams` directory read-only so unlink fails with EACCES.
    const roRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'si-team-ro-'));
    const teamsDir = path.join(roRoot, '.ami', 'teams');
    const victimDir = path.join(teamsDir, 'delta');
    fs.mkdirSync(victimDir, { recursive: true });
    fs.writeFileSync(path.join(victimDir, 'f'), 'x');
    fs.chmodSync(teamsDir, 0o555);
    try {
      const r = await teamDeleteTool.execute({}, ctx({ cwd: roRoot }));
      // rmSync throws EACCES, is caught; team is still cleared and success returned.
      assert.ok(!r.isError);
      assert.ok(r.output.includes('deleted'));
      assert.equal(getCurrentTeam(), null);
      assert.ok(fs.existsSync(victimDir), 'the un-removable dir should remain (rm failed, was swallowed)');
    } finally {
      fs.chmodSync(teamsDir, 0o755);
      fs.rmSync(roRoot, { recursive: true, force: true });
    }
  });
});

// ===========================================================================
// task-list.ts
// ===========================================================================

describe('taskListTool', () => {
  it('definition is read-only', () => {
    assert.equal(taskListTool.name, 'task_list');
    assert.equal(taskListTool.isReadOnly, true);
  });

  it('errors when the process manager is unavailable', async () => {
    const r = await taskListTool.execute({}, ctx());
    assert.ok(r.isError);
    assert.ok(r.output.includes('not available'));
  });

  it('reports no tasks when the list is empty', async () => {
    const r = await taskListTool.execute({}, ctx({ processManager: { list: () => [] } as any }));
    assert.equal(r.isError, false);
    assert.ok(r.output.includes('No background tasks'));
  });

  it('renders every status and elapsed-time formatting branch', async () => {
    const now = Date.now();
    const tasks = [
      { taskId: 't-run', pid: 11, status: 'running', exitCode: null, startTime: now - 10, description: 'live job' },
      { taskId: 't-done', pid: 12, status: 'completed', exitCode: 0, startTime: now - 5000, description: 'done job' },
      { taskId: 't-kill', pid: 13, status: 'killed', exitCode: null, startTime: now - 120000, description: 'killed job' },
      { taskId: 't-fail', pid: 14, status: 'failed', exitCode: 2, startTime: now - 90000, description: 'failed job' },
    ];
    const r = await taskListTool.execute({}, ctx({ processManager: { list: () => tasks } as any }));
    assert.equal(r.isError, false);
    assert.ok(r.output.includes('Background tasks (4)'));
    // status arms
    assert.ok(r.output.includes('▶ running'));
    assert.ok(r.output.includes('✓ completed (exit 0)'));
    assert.ok(r.output.includes('✗ killed'));
    assert.ok(r.output.includes('✗ failed (exit 2)'));
    // elapsed-time arms: ms (<1s), s (<60s), m (>=60s)
    assert.ok(/\dms/.test(r.output), 'sub-second elapsed shown in ms');
    assert.ok(/\ds\b/.test(r.output), 'seconds elapsed shown in s');
    assert.ok(/\d\.\dm\b/.test(r.output), 'minutes elapsed shown in m');
  });
});

// ===========================================================================
// task.ts — foreground subagent event relay via _emitChild
// ===========================================================================

describe('taskTool — agent event relay', () => {
  beforeEach(() => resetAgentRegistry());

  it('emits subagent_start, progress, and a success result on the child events', async () => {
    const emitted: any[] = [];
    await taskTool.execute(
      { prompt: 'do it', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'sub-model' },
        _emitChild: (e: any) => emitted.push(e),
        _engineFactory: () => ({ submit: gen([
          { type: 'text_delta', text: 'working on it' },
          { type: 'tool_use_start', toolName: 'grep', toolCallId: 'c1', input: {} },
          { type: 'usage_update', stats: { totalTokens: 55 } },
        ]) }),
      }),
    );
    const types = emitted.map(e => e.type);
    assert.ok(types.includes('subagent_start'), `got: ${types.join(',')}`);
    assert.ok(types.includes('subagent_progress'));
    const start = emitted.find(e => e.type === 'subagent_start');
    assert.equal(start.model, 'sub-model');
    assert.equal(start.depth, 1);
    const res = emitted.find(e => e.type === 'subagent_result');
    assert.ok(res);
    assert.equal(res.success, true);
    assert.equal(res.tokens, 55);
    // start must precede result, same nodeId
    assert.equal(res.nodeId, start.nodeId);
  });

  it('emits a failed subagent_result when the sub-engine throws', async () => {
    const emitted: any[] = [];
    await taskTool.execute(
      { prompt: 'do it', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _emitChild: (e: any) => emitted.push(e),
        _engineFactory: () => ({ submit: async function* () { throw new Error('boom failure'); } }),
      }),
    );
    const res = emitted.find(e => e.type === 'subagent_result');
    assert.ok(res, 'a result must be emitted even on error');
    assert.equal(res.success, false);
    assert.match(res.summary, /boom failure/);
  });

  it('is a no-op (no throw) when _emitChild is absent (back-compat)', async () => {
    const r = await taskTool.execute(
      { prompt: 'do it', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: () => ({ submit: gen([{ type: 'text_delta', text: 'ok' }]) }),
      }),
    );
    assert.equal(r.isError, undefined);
  });
});
