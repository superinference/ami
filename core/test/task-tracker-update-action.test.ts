import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { taskTrackerTool, resetTaskState } from '../src/tools/task-tracker';
import type { ToolContext, EngineEvent } from '../src/types';

// A `task_updated` event reports a status, and a freshly created task and a released one are both 'pending', so a
// consumer (the team's task.created / task.completed events, ui#93) could not tell them apart. The event now names the
// action that produced it.
const ctx = (sink: EngineEvent[]): ToolContext =>
  ({ cwd: process.cwd(), abortSignal: new AbortController().signal, _emitChild: (e: EngineEvent) => sink.push(e) }) as ToolContext;
const actions = (sink: EngineEvent[]) =>
  sink.filter((e): e is Extract<EngineEvent, { type: 'task_updated' }> => e.type === 'task_updated').map((e) => e.action);

describe('task_updated names the action that produced it', () => {
  beforeEach(() => resetTaskState());
  afterEach(() => resetTaskState());

  it('create, update, claim, release and delete each carry their own action', async () => {
    const sink: EngineEvent[] = [];
    const run = (input: Record<string, unknown>) => taskTrackerTool.execute(input, ctx(sink));
    await run({ action: 'create', subject: 'ship it' });
    await run({ action: 'claim', task_id: '1', owner: 'alice' });
    await run({ action: 'release', task_id: '1' });
    await run({ action: 'update', task_id: '1', status: 'in_progress' });
    await run({ action: 'delete', task_id: '1' });
    assert.deepEqual(actions(sink), ['created', 'claimed', 'released', 'updated', 'deleted']);
  });
});
