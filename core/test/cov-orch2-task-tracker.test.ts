import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import {
  taskTrackerTool, resetTaskState, getTaskState, setTaskPersistPath, reconcileExternalTaskChanges,
} from '../src/tools/task-tracker';
import { projectStateDir } from '../src/reference-journal';
import type { ToolContext } from '../src/types';

let cwd = '';
let savedData: string | undefined;
beforeEach(() => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch2-tracker-'));
  savedData = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(cwd, 'data');
  resetTaskState();
});
afterEach(() => {
  resetTaskState();
  if (savedData === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = savedData;
  fs.rmSync(cwd, { recursive: true, force: true });
});

const ctx = (): ToolContext => ({ cwd, abortSignal: new AbortController().signal } as ToolContext);
const run = (input: Record<string, unknown>) => taskTrackerTool.execute(input, ctx());
const rec = (id: number, subject: string, status = 'pending') => ({ id, subject, description: '', status, blocks: [], blockedBy: [] });
const listFile = () => path.join(projectStateDir(cwd), 'tasks.json');

describe('task tracker — external edits', () => {
  it('reports several external changes in task-id order', () => {
    fs.mkdirSync(path.dirname(listFile()), { recursive: true });
    fs.writeFileSync(listFile(), JSON.stringify({ tasks: [rec(1, 'a'), rec(2, 'b'), rec(3, 'c')] }));
    setTaskPersistPath(cwd);
    assert.equal(getTaskState().size, 3);
    // Another process edits #3 and #1 and removes #2, writing them out of order.
    fs.writeFileSync(listFile(), JSON.stringify({ tasks: [rec(3, 'c', 'completed'), rec(1, 'a2')] }));
    assert.deepEqual(reconcileExternalTaskChanges().map((c) => [c.taskId, c.status]), [
      [1, 'pending'], [2, 'deleted'], [3, 'completed'],
    ]);
  });
});

describe('task tracker — in-memory list', () => {
  it('works without a persist path and lists every task a completion unblocks', async () => {
    await run({ action: 'create', subject: 'base' });
    await run({ action: 'create', subject: 'dep one' });
    await run({ action: 'create', subject: 'dep two' });
    await run({ action: 'update', task_id: '3', addBlockedBy: ['1'] });
    await run({ action: 'update', task_id: '2', addBlockedBy: ['1'] });
    const done = await run({ action: 'update', task_id: '1', status: 'completed' });
    assert.match(done.output, /Now unblocked: #2, #3\./);
  });

  it('refuses to claim an unowned in-progress task', async () => {
    await run({ action: 'create', subject: 'busy' });
    await run({ action: 'update', task_id: '1', status: 'in_progress' });
    const r = await run({ action: 'claim', task_id: '1', owner: 'w2' });
    assert.equal(r.isError, true);
    assert.match(r.output, /already in_progress\. \[reason: already_claimed\]/);
  });
});
