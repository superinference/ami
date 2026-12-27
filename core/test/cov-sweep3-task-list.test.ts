/**
 * task_list rendering edges: progress deltas of more than one tool, a running
 * task whose attention state is plain "working", and a team carried only by a
 * workflow task (no per-kind summary before the team count).
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { taskListTool } from '../src/tools/task-list';
import type { ToolContext } from '../src/types';
import type { BackgroundProcess } from '../src/process-manager';

let seq = 0;
function task(over: Partial<BackgroundProcess>): BackgroundProcess {
  seq++;
  return {
    taskId: `bg-sweep3-${seq}`,
    pid: process.pid,
    command: '[agent] worker',
    description: 'Background agent: worker',
    status: 'running',
    kind: 'agent',
    exitCode: null,
    outputPath: '/nonexistent/out',
    startTime: Date.now(),
    ...over,
  } as BackgroundProcess;
}

function ctx(tasks: BackgroundProcess[], delta?: (id: string) => unknown): ToolContext {
  return {
    cwd: '/nonexistent',
    abortSignal: new AbortController().signal,
    processManager: { list: () => tasks, ...(delta ? { reportProgressDelta: delta } : {}) } as any,
  } as ToolContext;
}

describe('task_list sweep3', () => {
  it('pluralises a multi-tool progress delta', async () => {
    const r = await taskListTool.execute({}, ctx([task({})], () => ({ firstReport: false, toolCountDelta: 3, tokenCountDelta: 0 })));
    assert.match(r.output, /\(\+3 tools since last check\)/);
  });

  it('uses the singular for a one-tool delta and badges a ready plan', async () => {
    const r = await taskListTool.execute({}, ctx([task({ attentionState: 'plan_ready' })], () => ({ firstReport: false, toolCountDelta: 1, tokenCountDelta: 0 })));
    assert.match(r.output, /\(\+1 tool since last check\)/);
    assert.ok(r.output.includes('[plan ready]'), r.output);
  });

  it('shows no attention badge for a running task that is just working', async () => {
    const r = await taskListTool.execute({}, ctx([task({ attentionState: 'working' })]));
    assert.ok(!r.output.includes('[needs input]') && !r.output.includes('[plan ready]'), r.output);
  });

  it('counts a team carried by a workflow task without a leading separator', async () => {
    const r = await taskListTool.execute({}, ctx([task({ kind: 'workflow', command: 'workflow run', description: 'wf', teamName: 'blue' })]));
    assert.match(r.output, /: 1 team\b/);
    assert.ok(!r.output.includes(', 1 team'), r.output);
  });
});
