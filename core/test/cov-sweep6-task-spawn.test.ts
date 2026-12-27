import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

let tmpDir: string;
beforeEach(() => { resetAgentRegistry(); tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'task-spawn-')); });
afterEach(() => { fs.rmSync(tmpDir, { recursive: true, force: true }); });

function ctx(captured: { config?: Record<string, unknown> }, extra: Record<string, unknown> = {}): ToolContext {
  return {
    cwd: tmpDir,
    abortSignal: new AbortController().signal,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
    _engineFactory: (config: Record<string, unknown>) => {
      captured.config = config;
      return { submit: async function* () { yield { type: 'text_delta', text: 'ok' }; } };
    },
    ...extra,
  } as unknown as ToolContext;
}

describe('task resume of an unknown agent', () => {
  it('says no agent ran in this session when the registry is empty', async () => {
    const res = await taskTool.execute({ prompt: 'go on', resume: 'agent-missing' }, ctx({}));
    assert.equal(res.isError, true);
    assert.match(res.output, /no resumable agent found for "agent-missing"/);
    assert.match(res.output, /\(none in this session\)/);
  });

  it('lists the known agent ids once one has run', async () => {
    const cap: { config?: Record<string, unknown> } = {};
    const first = await taskTool.execute({ prompt: 'work', name: 'helper' }, ctx(cap));
    assert.notEqual(first.isError, true);
    const res = await taskTool.execute({ prompt: 'go on', resume: 'agent-missing' }, ctx({}));
    assert.equal(res.isError, true);
    assert.doesNotMatch(res.output, /none in this session/);
  });
});

describe('task auto_approve_tools without inherited parent rules', () => {
  it('passes only the auto-approve rules to the sub-engine', async () => {
    const cap: { config?: Record<string, unknown> } = {};
    const res = await taskTool.execute({ prompt: 'read it', auto_approve_tools: ['file_read'] }, ctx(cap));
    assert.notEqual(res.isError, true);
    const rules = cap.config!.permissionRules as Array<{ tool: string; action: string }>;
    assert.ok(Array.isArray(rules) && rules.length > 0);
    assert.ok(rules.every((r) => r.action === 'allow'));
  });
});

function scripted(events: Array<Record<string, unknown>>, captured: { config?: Record<string, unknown> }, extra: Record<string, unknown> = {}): ToolContext {
  return ctx(captured, {
    _engineFactory: (config: Record<string, unknown>) => {
      captured.config = config;
      return { submit: async function* () { for (const e of events) yield e; } };
    },
    ...extra,
  });
}

describe('task foreground finish paths', () => {
  it('a run stopped at the turn limit with no agent limit says so without a number', async () => {
    const res = await taskTool.execute({ prompt: 'work' },
      scripted([{ type: 'text_delta', text: 'partial' }, { type: 'done', exitReason: 'max_turns' }], {}));
    assert.match(res.output, /reached max turns limit\]/);
  });

  it('an empty deliverable is relayed to the parent as "done"', async () => {
    const relayed: Array<Record<string, unknown>> = [];
    const res = await taskTool.execute({ prompt: 'work' },
      scripted([{ type: 'done', exitReason: 'completed' }], {}, { _emitChild: (e: Record<string, unknown>) => relayed.push(e) }));
    assert.match(res.output, /returned no output/);
    const result = relayed.find((e) => e.type === 'subagent_result');
    assert.equal(result?.summary, 'done');
  });

  it('usage updates without a process manager still count tokens', async () => {
    const res = await taskTool.execute({ prompt: 'work' },
      scripted([{ type: 'usage_update', stats: { totalTokens: 42 } }, { type: 'text_delta', text: 'ok' }], {}));
    assert.notEqual(res.isError, true);
  });
});
