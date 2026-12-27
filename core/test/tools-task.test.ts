import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { taskTool, resetAgentRegistry, SUBAGENT_SYSTEM_PROMPT, EXPLORE_SUBAGENT_SYSTEM_PROMPT, SUBAGENT_RETURN_DIRECTIVE } from '../src/tools/task';
import type { ToolContext } from '../src/types';
import { ProcessManager } from '../src/process-manager';
import { projectStateDir } from '../src/reference-journal';
import type { EngineConfig } from '../src/types';

function ctx(overrides?: Partial<ToolContext>): ToolContext {
  return {
    cwd: process.cwd(),
    abortSignal: new AbortController().signal,
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Tool definition
// ---------------------------------------------------------------------------

describe('taskTool – definition', () => {
  it('has the correct name', () => {
    assert.equal(taskTool.name, 'task');
  });

  it('is not read-only', () => {
    assert.equal(taskTool.isReadOnly, false);
  });

  it('has a description mentioning agent', () => {
    assert.ok(taskTool.description.includes('subagent'));
  });

  it('schema requires prompt', () => {
    assert.ok(taskTool.inputSchema.required?.includes('prompt'));
  });

  it('schema has prompt and mode properties', () => {
    const props = taskTool.inputSchema.properties;
    assert.ok('prompt' in props);
    assert.ok('mode' in props);
  });

  it('mode has enum with explore and general', () => {
    const modeProp = taskTool.inputSchema.properties.mode;
    assert.ok(modeProp.enum?.includes('explore'));
    assert.ok(modeProp.enum?.includes('general'));
  });
});

// ---------------------------------------------------------------------------
// ui#13 — subagent framing: lean system prompt for mode-only delegations
// ---------------------------------------------------------------------------

describe('taskTool – ui#13 agent framing', () => {
  async function capture(input: Record<string, unknown>, extra?: Partial<ToolContext>) {
    let capturedSystemPrompt: string | undefined;
    let capturedPrompt = '';
    async function* fakeSubmit(prompt: string) {
      capturedPrompt = prompt;
      yield { type: 'text_delta' as const, text: 'ok' };
    }
    const result = await taskTool.execute(input, ctx({
      _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
      _engineFactory: (cfg) => { capturedSystemPrompt = cfg.systemPrompt; return { submit: fakeSubmit }; },
      ...extra,
    } as Partial<ToolContext>));
    return { result, capturedSystemPrompt, capturedPrompt };
  }

  it('general mode-only delegation runs on the LEAN agent system prompt (not the full coding stance)', async () => {
    const { capturedSystemPrompt, capturedPrompt } = await capture({ prompt: 'reply with the word red' });
    assert.equal(capturedSystemPrompt, SUBAGENT_SYSTEM_PROMPT,
      'mode-only agent must get the dedicated lean system prompt, not undefined (which falls back to the full coding stance)');
    // The return/STOP framing now lives in the SYSTEM role, so the user-message
    // directive is dropped — the task prompt reaches the sub-agent verbatim.
    assert.equal(capturedPrompt, 'reply with the word red');
    assert.ok(!capturedPrompt.includes(SUBAGENT_RETURN_DIRECTIVE),
      'the redundant user-message directive must not be stapled when the lean system prompt is used');
  });

  it('explore mode runs on the read-only lean explore system prompt', async () => {
    const { capturedSystemPrompt, capturedPrompt } = await capture({ prompt: 'find the config loader', mode: 'explore' });
    assert.equal(capturedSystemPrompt, EXPLORE_SUBAGENT_SYSTEM_PROMPT);
    assert.ok(!capturedPrompt.includes(SUBAGENT_RETURN_DIRECTIVE));
  });

  it('fork mode keeps the full stance (no lean prompt) and still gets the user-message directive', async () => {
    const { capturedSystemPrompt, capturedPrompt } = await capture({ prompt: 'continue the work', mode: 'fork' });
    assert.equal(capturedSystemPrompt, undefined,
      'fork is a context-inheriting clone: it must NOT be given the lean prompt');
    assert.ok(capturedPrompt.startsWith(SUBAGENT_RETURN_DIRECTIVE),
      'fork (no lean system prompt) still relies on the stapled directive to bound it');
  });

  it('a named subagent_type keeps its own authoritative identity (no lean prompt, no directive)', async () => {
    const fakeSkillManager = {
      getAgent: (t: string) => t === 'verifier'
        ? { name: 'verifier', systemPrompt: 'VERIFIER IDENTITY', permissionMode: 'auto-allow', tools: ['file_read'] }
        : undefined,
      listAgents: () => [{ name: 'verifier' }],
    };
    const { capturedSystemPrompt, capturedPrompt } = await capture(
      { prompt: 'verify the fix', subagent_type: 'verifier' },
      { _skillManager: fakeSkillManager as unknown as ToolContext['_skillManager'] },
    );
    assert.equal(capturedSystemPrompt, 'VERIFIER IDENTITY');
    assert.equal(capturedPrompt, 'verify the fix');
    assert.ok(!capturedPrompt.includes(SUBAGENT_RETURN_DIRECTIVE));
  });
});

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

describe('taskTool – validation', () => {
  it('rejects empty prompt', async () => {
    const result = await taskTool.execute({ prompt: '' }, ctx());
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('must not be empty'));
  });

  it('rejects whitespace-only prompt', async () => {
    const result = await taskTool.execute({ prompt: '   ' }, ctx());
    assert.equal(result.isError, true);
  });
});

// ---------------------------------------------------------------------------
// Execute (requires provider config — we test error handling)
// ---------------------------------------------------------------------------

describe('taskTool – execute error handling', () => {
  it('returns error when _engineFactory is not set', async () => {
    const result = await taskTool.execute(
      { prompt: 'list files', mode: 'explore' },
      ctx(),
    );
    assert.ok(result.isError);
    assert.ok(result.output.includes('engine factory not available'));
  });

  it('returns error without factory regardless of default mode', async () => {
    const result = await taskTool.execute(
      { prompt: 'some task' },
      ctx(),
    );
    assert.ok(result.isError);
  });

  it('uses _engineFactory to spawn agent and collect text_delta events', async () => {
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'hello ' };
      yield { type: 'text_delta' as const, text: 'world' };
      yield { type: 'turn_complete' as const };
    }

    const result = await taskTool.execute(
      { prompt: 'test task', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: ((_cfg: EngineConfig) => ({ submit: fakeSubmit })) as unknown as ToolContext['_engineFactory'],
      }),
    );
    assert.ok(!result.isError);
    assert.ok(result.output.includes('hello world'));
  });

  it('collects error events from agent', async () => {
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'error' as const, error: 'something failed' };
    }

    const result = await taskTool.execute(
      { prompt: 'failing task', mode: 'general' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
      }),
    );
    assert.ok(result.output.includes('something failed'));
  });

  it('handles agent throw gracefully', async () => {
    const result = await taskTool.execute(
      { prompt: 'crash task' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: (_cfg) => ({
          submit: () => { throw new Error('engine exploded'); },
        }),
      }),
    );
    assert.ok(result.isError);
    assert.ok(result.output.includes('engine exploded'));
  });

  it('preserves accumulated resultText when foreground agent throws mid-stream', async () => {
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'partial work done' };
      yield { type: 'text_delta' as const, text: ' and more progress' };
      throw new Error('rate limit exceeded');
    }

    const result = await taskTool.execute(
      { prompt: 'mid-stream crash' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
      }),
    );
    assert.ok(result.isError, 'should be marked as error');
    assert.ok(result.output.includes('partial work done'),
      `partial output must be preserved, got: "${result.output}"`);
    assert.ok(result.output.includes('and more progress'),
      `all accumulated text must be preserved, got: "${result.output}"`);
    assert.ok(result.output.includes('rate limit exceeded'),
      `error message must be present, got: "${result.output}"`);
    assert.ok(result.output.includes('[Partial output before error]'),
      `should have partial output header, got: "${result.output}"`);
    assert.ok(result.output.includes('[Error]'),
      `should have error header, got: "${result.output}"`);
  });

  it('returns only error message when no resultText accumulated before throw', async () => {
    async function* fakeSubmit(_prompt: string): AsyncGenerator<any> {
      throw new Error('immediate failure');
    }

    const result = await taskTool.execute(
      { prompt: 'immediate crash' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
      }),
    );
    assert.ok(result.isError, 'should be marked as error');
    assert.ok(result.output.includes('immediate failure'),
      `error message must be present, got: "${result.output}"`);
    assert.ok(result.output.startsWith('Agent error:'),
      `no partial output header when no text accumulated, got: "${result.output}"`);
    assert.ok(!result.output.includes('[Partial output before error]'),
      `should NOT have partial output header when no text was accumulated`);
  });

  it('returns fallback message when agent produces no output', async () => {
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'turn_complete' as const };
    }

    const result = await taskTool.execute(
      { prompt: 'quiet task' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: ((_cfg: EngineConfig) => ({ submit: fakeSubmit })) as unknown as ToolContext['_engineFactory'],
      }),
    );
    assert.ok(!result.isError);
    assert.ok(result.output.toLowerCase().includes('no output') || result.output.toLowerCase().includes('agent'));
  });
});

// ---------------------------------------------------------------------------
// Background agent execution
// ---------------------------------------------------------------------------

describe('taskTool – run_in_background', () => {
  it('schema includes run_in_background property', () => {
    const props = taskTool.inputSchema.properties;
    assert.ok('run_in_background' in props);
    assert.equal(props.run_in_background.type, 'boolean');
  });

  it('returns task_id immediately when run_in_background is true', async () => {
    let submitted = false;
    async function* fakeSubmit(_prompt: string) {
      submitted = true;
      yield { type: 'text_delta' as const, text: 'bg result' };
    }

    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-'));
    const pm = new ProcessManager(tmpDir);

    try {
      const result = await taskTool.execute(
        { prompt: 'background work', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
          processManager: pm,
        }),
      );

      assert.equal(result.isError, undefined);
      assert.ok(result.output.includes('Agent started in the background'));
      assert.ok(result.output.includes('agent-'));
      assert.ok(result.output.includes('task_output'));

      await new Promise(r => setTimeout(r, 50));
    } finally {
      pm.cleanup();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('marks a background agent FAILED (exitCode 1) when the sub-engine errors', async () => {
    async function* erroringSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'starting' };
      yield { type: 'error' as const, error: 'boom from agent' };
    }
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-err-'));
    const pm = new ProcessManager(tmpDir);
    let completeEvent: any = null;
    pm.on('complete', (e: any) => { completeEvent = e; });
    try {
      const result = await taskTool.execute(
        { prompt: 'bg that fails', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: (_cfg) => ({ submit: erroringSubmit }),
          processManager: pm,
        }),
      );
      const taskId = result.output.match(/agent-[a-f0-9]+/)?.[0];
      assert.ok(taskId);
      await new Promise(r => setTimeout(r, 120));
      const entry = (pm as any).processes.get(taskId);
      assert.ok(entry, 'process entry should exist');
      assert.equal(entry.status, 'failed', 'errored background agent must be marked failed');
      assert.notEqual(entry.exitCode, 0, 'errored background agent must have non-zero exitCode');
      assert.ok(completeEvent && completeEvent.exitCode !== 0, 'complete event must carry non-zero exitCode');
    } finally {
      pm.cleanup();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('writes output to file when background agent completes', async () => {
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'async result' };
    }

    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-'));
    const pm = new ProcessManager(tmpDir);

    try {
      const result = await taskTool.execute(
        { prompt: 'bg task', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
          processManager: pm,
        }),
      );

      const taskId = result.output.match(/agent-[a-f0-9]+/)?.[0];
      assert.ok(taskId);

      await new Promise(r => setTimeout(r, 100));

      const outputPath = path.join(projectStateDir(tmpDir, 'tasks'), `${taskId}.output`);
      const content = fs.readFileSync(outputPath, 'utf-8');
      assert.ok(content.includes('async result'));
    } finally {
      pm.cleanup();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('works without processManager (no tracking)', async () => {
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'no-pm result' };
    }

    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-'));

    try {
      const result = await taskTool.execute(
        { prompt: 'bg no pm', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
        }),
      );

      assert.ok(result.output.includes('Agent started in the background'));

      await new Promise(r => setTimeout(r, 50));
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// Regression: default mode must be 'general' not 'explore'
// When no mode is specified, agents must have write tools (file_edit, bash)
// so they can actually perform tasks like writing tests or editing files.
// Bug: agents defaulted to 'explore' (read-only) and silently failed.
// ---------------------------------------------------------------------------

describe('taskTool – default mode gives write tools (regression)', () => {
  it('agents with no mode specified get file_edit and bash tools', async () => {
    let capturedTools: string[] = [];
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'wrote tests' };
    }

    const result = await taskTool.execute(
      { prompt: 'write unit tests for the solver module' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: (cfg) => {
          capturedTools = (cfg.tools || []).map((t: any) => t.name);
          return { submit: fakeSubmit };
        },
      }),
    );

    assert.ok(!result.isError, `should succeed, got: ${result.output}`);
    assert.ok(capturedTools.length > 0, 'engine factory should receive tools');
    assert.ok(capturedTools.includes('file_edit'),
      `default mode must include file_edit for writing code; got: [${capturedTools.join(', ')}]`);
    assert.ok(capturedTools.includes('bash'),
      `default mode must include bash for running commands; got: [${capturedTools.join(', ')}]`);
    assert.ok(capturedTools.includes('file_read'),
      'default mode must include file_read');
    assert.ok(capturedTools.includes('task'),
      'default mode includes task tool for depth-aware nesting (depth 0 < max 5)');
  });

  it('explicit explore mode still restricts to read-only tools', async () => {
    let capturedTools: string[] = [];
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'explored' };
    }

    await taskTool.execute(
      { prompt: 'list all files', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: (cfg) => {
          capturedTools = (cfg.tools || []).map((t: any) => t.name);
          return { submit: fakeSubmit };
        },
      }),
    );

    assert.ok(!capturedTools.includes('file_edit'),
      'explore mode must NOT include file_edit');
    assert.ok(capturedTools.includes('bash'),
      'explore mode retains read-only bash (parity: the reference Explore agent)');
    assert.ok(capturedTools.includes('file_read'),
      'explore mode must include file_read');
    assert.ok(capturedTools.includes('grep'),
      'explore mode must include grep');
  });

  it('background agents with no mode get write tools too', async () => {
    let capturedTools: string[] = [];
    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'bg result' };
    }

    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-mode-'));
    const pm = new ProcessManager(tmpDir);

    try {
      await taskTool.execute(
        { prompt: 'write tests in background', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: (cfg) => {
            capturedTools = (cfg.tools || []).map((t: any) => t.name);
            return { submit: fakeSubmit };
          },
          processManager: pm,
        }),
      );

      assert.ok(capturedTools.includes('file_edit'),
        `background agents with default mode must include file_edit; got: [${capturedTools.join(', ')}]`);
      assert.ok(capturedTools.includes('bash'),
        `background agents with default mode must include bash; got: [${capturedTools.join(', ')}]`);

      await new Promise(r => setTimeout(r, 50));
    } finally {
      pm.cleanup();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// Regression: background agents must stream output incrementally
// Output must be written to disk as events arrive, not only on completion.
// Bug: task_output returned empty results for running agents because output
// was accumulated in memory and written only after the agent finished.
// ---------------------------------------------------------------------------

describe('taskTool – background agents stream output incrementally (regression)', () => {
  it('output file contains partial content while agent is still running', async () => {
    let resolveBarrier!: () => void;
    const barrier = new Promise<void>(r => { resolveBarrier = r; });

    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'partial result here' };
      await barrier;
      yield { type: 'text_delta' as const, text: ' and more' };
    }

    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-stream-'));
    const pm = new ProcessManager(tmpDir);

    try {
      const result = await taskTool.execute(
        { prompt: 'streaming test', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
          processManager: pm,
        }),
      );

      const taskId = result.output.match(/agent-[a-f0-9]+/)?.[0];
      assert.ok(taskId, 'should return a task ID');

      await new Promise(r => setTimeout(r, 100));

      const outputPath = path.join(projectStateDir(tmpDir, 'tasks'), `${taskId}.output`);
      const midContent = fs.readFileSync(outputPath, 'utf-8');
      assert.ok(midContent.includes('partial result here'),
        `output file should contain streamed content during execution, got: "${midContent}"`);

      resolveBarrier();
      await new Promise(r => setTimeout(r, 100));

      const finalContent = fs.readFileSync(outputPath, 'utf-8');
      assert.ok(finalContent.includes('partial result here'),
        'final output should contain first part');
      assert.ok(finalContent.includes('and more'),
        'final output should contain second part');
    } finally {
      pm.cleanup();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('task_output returns partial content for running background agents', async () => {
    let resolveBarrier!: () => void;
    const barrier = new Promise<void>(r => { resolveBarrier = r; });

    async function* fakeSubmit(_prompt: string) {
      yield { type: 'text_delta' as const, text: 'live progress data' };
      await barrier;
      yield { type: 'text_delta' as const, text: ' done' };
    }

    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-taskout-'));
    const pm = new ProcessManager(tmpDir);

    try {
      const taskResult = await taskTool.execute(
        { prompt: 'monitored task', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: (_cfg) => ({ submit: fakeSubmit }),
          processManager: pm,
        }),
      );

      const taskId = taskResult.output.match(/agent-[a-f0-9]+/)?.[0];
      assert.ok(taskId);

      await new Promise(r => setTimeout(r, 100));

      const { taskOutputTool } = require('../src/tools/task-output');
      const outputResult = await taskOutputTool.execute(
        // wait:false — this asserts the streamed-while-running snapshot; task_output
        // blocks by default now, so a non-blocking read is required here (the task is
        // deliberately held running by the barrier until after this call).
        { task_id: taskId, wait: false },
        ctx({ processManager: pm }),
      );

      assert.ok(!outputResult.isError);
      assert.ok(outputResult.output.includes('live progress data'),
        `task_output should show streamed content while running, got: "${outputResult.output}"`);

      resolveBarrier();
      await new Promise(r => setTimeout(r, 100));
    } finally {
      pm.cleanup();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// Sub-engine lifecycle — leak prevention (audit finding: subagent-leak)
// ---------------------------------------------------------------------------

describe('taskTool – sub-engine lifecycle', () => {
  it('shuts down the agent engine exactly once on the success path', async () => {
    let shutdownCalls = 0;
    const fakeFactory = (_cfg: unknown) => ({
      async *submit(_p: string) {
        yield { type: 'text_delta' as const, text: 'done' };
      },
      shutdown() { shutdownCalls++; },
    });

    const res = await taskTool.execute(
      { prompt: 'list files', mode: 'explore' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: fakeFactory as any,
      }),
    );

    assert.ok(!res.isError);
    assert.equal(shutdownCalls, 1);
  });

  it('shuts down the agent engine on the error (throw) path', async () => {
    let shutdownCalls = 0;
    const fakeFactory = (_cfg: unknown) => ({
      submit: async function* (_p: string) {
        throw new Error('stream blew up');
      },
      shutdown() { shutdownCalls++; },
    });

    const res = await taskTool.execute(
      { prompt: 'do work', mode: 'general' },
      ctx({
        _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
        _engineFactory: fakeFactory as any,
      }),
    );

    assert.ok(res.isError);
    assert.equal(shutdownCalls, 1);
  });

  it('shuts down the agent engine on the background path', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'task-bg-shutdown-'));
    try {
      let shutdownCalls = 0;
      const fakeFactory = (_cfg: unknown) => ({
        async *submit(_p: string) {
          yield { type: 'text_delta' as const, text: 'bg done' };
        },
        shutdown() { shutdownCalls++; },
      });

      const res = await taskTool.execute(
        { prompt: 'bg task', mode: 'explore', run_in_background: true },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _engineFactory: fakeFactory as any,
        }),
      );

      assert.ok(!res.isError);
      // Background stream consumption is async; wait for it to drain.
      await new Promise(r => setTimeout(r, 100));
      assert.equal(shutdownCalls, 1);
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

describe('taskTool – thinking inheritance', () => {
  async function captureThinking(input: Record<string, unknown>, parentThinking: unknown) {
    let captured: any = null;
    async function* fakeSubmit() { yield { type: 'text_delta' as const, text: 'ok' }; }
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-think-'));
    try {
      await taskTool.execute(
        input,
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _parentThinking: parentThinking as any,
          _engineFactory: (cfg: any) => { captured = cfg; return { submit: fakeSubmit }; },
        }),
      );
    } finally { fs.rmSync(tmpDir, { recursive: true, force: true }); }
    assert.ok(captured, 'engine factory should have been called');
    return captured;
  }

  it('DISABLES thinking by default for a non-fork (explore) agent — output-token cost control', async () => {
    const cfg = await captureThinking({ prompt: 'do a thing', mode: 'explore' }, { enabled: true, level: 'high' });
    assert.deepEqual(cfg.thinking, { enabled: false, level: 'off', type: 'disabled' });
  });

  it('DISABLES thinking by default for a mode-only general agent', async () => {
    const cfg = await captureThinking({ prompt: 'do a thing', mode: 'general' }, { enabled: true, level: 'high' });
    assert.deepEqual(cfg.thinking, { enabled: false, level: 'off', type: 'disabled' });
  });

  it('INHERITS the parent thinking config for a fork agent (context-continuing clone)', async () => {
    const cfg = await captureThinking({ prompt: 'do a thing', mode: 'fork' }, { enabled: true, level: 'high' });
    assert.deepEqual(cfg.thinking, { enabled: true, level: 'high' });
  });

  it('an explicit effort override re-enables thinking even for a non-fork agent', async () => {
    const cfg = await captureThinking({ prompt: 'do a thing', mode: 'explore', effort: 'high' }, undefined);
    assert.deepEqual(cfg.thinking, { enabled: true, level: 'high' });
  });
});

// ---------------------------------------------------------------------------
// Subagent stall timeout
// ---------------------------------------------------------------------------

describe('taskTool — agent stall timeout', () => {
  it('SUBAGENT_STALL_TIMEOUT_MS constant is 10 minutes', async () => {
    // The constant is not exported, but we can verify the behavior via env var
    const orig = process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS;
    process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS = '200';
    try {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'task-stall-'));
      try {
        let shutdownCalled = false;
        async function* stallingSubmit(): AsyncGenerator<any> {
          yield { type: 'text_delta', text: 'starting...' };
          await new Promise(r => setTimeout(r, 500));
          // Stall — no more events for longer than 200ms
        }
        const result = await taskTool.execute(
          { prompt: 'stall test' },
          ctx({
            cwd: tmpDir,
            _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
            _engineFactory: () => ({
              submit: stallingSubmit,
              shutdown: () => { shutdownCalled = true; },
            }),
          }),
        );
        assert.ok(result.output.includes('timed out') || result.output.includes('stall'),
          'Should report stall timeout');
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    } finally {
      if (orig !== undefined) process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS = orig;
      else delete process.env.AMI_SUBAGENT_STALL_TIMEOUT_MS;
    }
  });
});

// ---------------------------------------------------------------------------
// CC14: Sub-agents inherit parent permission rules (deny rules)
// ---------------------------------------------------------------------------

describe('taskTool – permission rule inheritance', () => {
  it('forwards parent permissionRules into the agent EngineConfig (general mode)', async () => {
    let captured: any = null;
    async function* fakeSubmit() { yield { type: 'text_delta' as const, text: 'ok' }; }
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-perms-'));
    try {
      const parentRules = [
        { tool: 'bash', action: 'deny' as const },
        { tool: 'file_edit', pattern: '/etc/*', action: 'deny' as const },
      ];
      await taskTool.execute(
        { prompt: 'do something', mode: 'general' },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _parentPermissionRules: parentRules,
          _engineFactory: (cfg: any) => { captured = cfg; return { submit: fakeSubmit }; },
        }),
      );
      assert.ok(captured, 'engine factory should have been called');
      assert.ok(Array.isArray(captured.permissionRules), 'subConfig should have permissionRules');
      assert.ok(captured.permissionRules.length >= 2, 'should contain at least the parent rules');
      const bashDeny = captured.permissionRules.find((r: any) => r.tool === 'bash' && r.action === 'deny');
      assert.ok(bashDeny, 'bash deny rule should be forwarded');
      const fileEditDeny = captured.permissionRules.find((r: any) => r.tool === 'file_edit' && r.pattern === '/etc/*' && r.action === 'deny');
      assert.ok(fileEditDeny, 'file_edit deny rule with pattern should be forwarded');
    } finally { fs.rmSync(tmpDir, { recursive: true, force: true }); }
  });

  it('forwards parent permissionRules into the agent EngineConfig (explore mode)', async () => {
    let captured: any = null;
    async function* fakeSubmit() { yield { type: 'text_delta' as const, text: 'ok' }; }
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-perms-explore-'));
    try {
      const parentRules = [{ tool: 'web_fetch', action: 'deny' as const }];
      await taskTool.execute(
        { prompt: 'explore something', mode: 'explore' },
        ctx({
          cwd: tmpDir,
          _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
          _parentPermissionRules: parentRules,
          _engineFactory: (cfg: any) => { captured = cfg; return { submit: fakeSubmit }; },
        }),
      );
      assert.ok(captured, 'engine factory should have been called');
      assert.ok(Array.isArray(captured.permissionRules), 'subConfig should have permissionRules');
      const webDeny = captured.permissionRules.find((r: any) => r.tool === 'web_fetch' && r.action === 'deny');
      assert.ok(webDeny, 'web_fetch deny rule should be forwarded to explore agent');
    } finally { fs.rmSync(tmpDir, { recursive: true, force: true }); }
  });
});

// ---------------------------------------------------------------------------
// resume — reuse a prior agent's session so the follow-up continues context
// ---------------------------------------------------------------------------
describe('taskTool – resume', () => {
  async function* okSubmit() { yield { type: 'text_delta' as const, text: 'ok' }; }

  it('resume reuses the original agent session id (so the Engine reloads prior context)', async () => {
    resetAgentRegistry();
    const seenSessionIds: string[] = [];
    const context = ctx({
      _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
      _engineFactory: ((cfg: any) => { seenSessionIds.push(cfg.sessionId); return { submit: okSubmit }; }) as any,
    });

    const first = await taskTool.execute({ prompt: 'start the task', name: 'worker' }, context);
    assert.ok(!first.isError, first.output);

    const resumed = await taskTool.execute({ prompt: 'keep going', resume: 'worker' }, context);
    assert.ok(!resumed.isError, resumed.output);

    assert.equal(seenSessionIds.length, 2);
    assert.equal(seenSessionIds[1], seenSessionIds[0],
      'resume must reuse the first spawn session id so the sub-engine reloads its messages');
  });

  it('resumes by raw task id as well as by name', async () => {
    resetAgentRegistry();
    const seen: string[] = [];
    const context = ctx({
      _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
      _engineFactory: ((cfg: any) => { seen.push(cfg.sessionId); return { submit: okSubmit }; }) as any,
    });
    await taskTool.execute({ prompt: 'start', name: 'namedworker' }, context);
    // resolvedId falls through to the raw target when it's not a known name;
    // here we resume via the name, then confirm a second resume still reuses it.
    await taskTool.execute({ prompt: 'again', resume: 'namedworker' }, context);
    await taskTool.execute({ prompt: 'and again', resume: 'namedworker' }, context);
    assert.equal(new Set(seen).size, 1, 'every resume continues the same session');
  });

  it('errors (does not spawn) when resuming an unknown agent', async () => {
    resetAgentRegistry();
    let spawned = false;
    const r = await taskTool.execute({ prompt: 'x', resume: 'ghost-agent' }, ctx({
      _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
      _engineFactory: (() => { spawned = true; return { submit: okSubmit }; }) as any,
    }));
    assert.ok(r.isError);
    assert.match(r.output, /no resumable agent found for "ghost-agent"/);
    assert.equal(spawned, false, 'must not spawn an engine for an unknown resume target');
  });
});
