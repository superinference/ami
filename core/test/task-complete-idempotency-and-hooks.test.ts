import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { taskCompleteTool, resetCompletedTasks } from '../src/tools/task-complete';
import type { ToolContext } from '../src/types';

function ctx(extra: Record<string, unknown> = {}): ToolContext {
  return { cwd: '/tmp', abortSignal: new AbortController().signal, sessionId: 's1', ...extra } as unknown as ToolContext;
}

describe('task_complete idempotency and TaskCompleted hooks', () => {
  beforeEach(() => resetCompletedTasks());

  it('a second completion of the same task reports it as already complete', async () => {
    const first = await taskCompleteTool.execute({ summary: 'done', taskId: 't-1' }, ctx());
    assert.equal(first.isError, false);
    const second = await taskCompleteTool.execute({ summary: 'done again', taskId: 't-1' }, ctx());
    assert.equal(second.isError, false);
    assert.match(second.output, /already marked complete \(taskId: t-1\)/);
    assert.equal((second.metadata as Record<string, unknown>).alreadyComplete, true);
    assert.equal((second.metadata as Record<string, unknown>).taskId, 't-1');
  });

  it('distinct task ids each complete once', async () => {
    await taskCompleteTool.execute({ summary: 'a', taskId: 'a' }, ctx());
    const other = await taskCompleteTool.execute({ summary: 'b', taskId: 'b' }, ctx());
    assert.equal((other.metadata as Record<string, unknown>).alreadyComplete, undefined);
  });

  it('a blocking TaskCompleted hook keeps the task open and reports why', async () => {
    const hook = { executeTaskCompleted: async () => ({ blockingErrors: ['tests are red', 42] }) };
    const res = await taskCompleteTool.execute({ summary: 'done', taskId: 't-2' }, ctx({ _hookManager: hook }));
    assert.equal(res.isError, true);
    assert.match(res.output, /BLOCKED by a TaskCompleted hook: tests are red/);
    const meta = res.metadata as Record<string, unknown>;
    assert.equal(meta.completionBlocked, true);
    assert.deepEqual(meta.blockingErrors, ['tests are red']);
    // blocked completion is not recorded, so the agent can complete again after fixing it
    const retry = await taskCompleteTool.execute({ summary: 'done', taskId: 't-2' }, ctx({ _hookManager: { executeTaskCompleted: async () => ({}) } }));
    assert.equal(retry.isError, false);
  });

  it('a throwing hook never blocks completion', async () => {
    const hook = { executeTaskCompleted: async () => { throw new Error('boom'); } };
    const res = await taskCompleteTool.execute({ summary: 'done', taskId: 't-3' }, ctx({ _hookManager: hook }));
    assert.equal(res.isError, false);
  });

  it('hooks only run for a successful completion', async () => {
    let called = false;
    const hook = { executeTaskCompleted: async () => { called = true; return { blockingErrors: ['x'] }; } };
    const res = await taskCompleteTool.execute({ summary: 'gave up', status: 'failed', taskId: 't-4' }, ctx({ _hookManager: hook }));
    assert.equal(called, false);
    assert.doesNotMatch(res.output, /BLOCKED/);
  });
});
