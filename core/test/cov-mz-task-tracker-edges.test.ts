import { describe, it, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { taskTrackerTool, resetTaskState, getTaskState } from '../src/tools/task-tracker';
import { capOutput, MAX_RESULT_SIZE_CHARS } from '../src/tools/task-tracker-emit-task-updated';
import type { ToolContext } from '../src/types';

const ctx: ToolContext = { cwd: process.cwd() } as ToolContext;
const run = (input: Record<string, unknown>) => taskTrackerTool.execute(input, ctx);

beforeEach(() => resetTaskState());

describe('task_tracker edge paths', () => {
  it('update merges metadata and a null value deletes the key', async () => {
    await run({ action: 'create', subject: 'one' });
    let r = await run({ action: 'update', task_id: '1', metadata: { a: 1, b: 2 } });
    assert.ok(!r.isError, r.output);
    r = await run({ action: 'update', task_id: '1', metadata: { a: null } });
    assert.ok(!r.isError, r.output);
    assert.deepEqual(getTaskState().get(1)?.metadata, { b: 2 });
  });

  it('deleting a task (update status=deleted or delete action) unlinks it from the others', async () => {
    await run({ action: 'create', subject: 'a' });
    await run({ action: 'create', subject: 'b' });
    await run({ action: 'create', subject: 'c' });
    await run({ action: 'update', task_id: '2', addBlockedBy: ['1'] });
    await run({ action: 'update', task_id: '3', addBlockedBy: ['2'] });
    assert.deepEqual(getTaskState().get(2)?.blockedBy, [1]);
    let r = await run({ action: 'update', task_id: '1', status: 'deleted' });
    assert.ok(!r.isError, r.output);
    assert.deepEqual(getTaskState().get(2)?.blockedBy, []);
    r = await run({ action: 'delete', task_id: '2' });
    assert.ok(!r.isError, r.output);
    assert.deepEqual(getTaskState().get(3)?.blockedBy, []);
  });

  it('claiming a completed task reports already_resolved', async () => {
    await run({ action: 'create', subject: 'done' });
    await run({ action: 'update', task_id: '1', status: 'completed' });
    const r = await run({ action: 'claim', task_id: '1', owner: 'w1' });
    assert.equal(r.isError, true);
    assert.match(r.output, /already_resolved/);
  });

  it('capOutput truncates oversized output', () => {
    const out = capOutput('x'.repeat(MAX_RESULT_SIZE_CHARS + 10));
    assert.match(out, /output truncated/);
    assert.equal(capOutput('short'), 'short');
  });
});
