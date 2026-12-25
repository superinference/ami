import { describe, it, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import { taskCompleteTool, resetCompletedTasks } from '../src/tools/task-complete';
import type { ToolContext } from '../src/types';

function ctx(extra: Record<string, unknown> = {}): ToolContext {
  return { cwd: '/tmp', abortSignal: new AbortController().signal, ...extra } as unknown as ToolContext;
}

describe('task_complete — identity fallbacks', () => {
  beforeEach(() => resetCompletedTasks());

  it('a repeat completion without a taskId is still deduplicated per session', async () => {
    const c = ctx({ sessionId: 's-plain' });
    await taskCompleteTool.execute({ summary: 'done' }, c);
    const again = await taskCompleteTool.execute({ summary: 'done' }, c);
    assert.match(again.output, /^Task already marked complete\. /);
    assert.equal((again.metadata as Record<string, unknown>).taskId, undefined);
  });

  it('separate agents in one session complete independently', async () => {
    await taskCompleteTool.execute({ summary: 'a' }, ctx({ sessionId: 's', agentId: 'a1' }));
    const other = await taskCompleteTool.execute({ summary: 'b' }, ctx({ sessionId: 's', agentId: 'a2' }));
    assert.equal((other.metadata as Record<string, unknown>).alreadyComplete, undefined);
  });

  it('passes the most specific identity to the completion hook', async () => {
    const seen: string[] = [];
    const hook = { executeTaskCompleted: async (e: { taskId: string }) => { seen.push(e.taskId); return { blockingErrors: ['no'] }; } };
    const r1 = await taskCompleteTool.execute({ summary: 'x' }, ctx({ sessionId: 's', agentId: 'ag', _hookManager: hook }));
    await taskCompleteTool.execute({ summary: 'x' }, ctx({ sessionId: 's', _hookManager: hook }));
    await taskCompleteTool.execute({ summary: 'x' }, ctx({ _hookManager: hook }));
    assert.deepEqual(seen, ['ag', 's', 'task']);
    assert.equal(r1.isError, true);
    assert.equal((r1.metadata as Record<string, unknown>).taskId, undefined);
    assert.deepEqual((r1.metadata as Record<string, unknown>).blockingErrors, ['no']);
  });
});
