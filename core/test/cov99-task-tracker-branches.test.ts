import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  taskTrackerTool, resetTaskState, getTaskState, setTaskPersistPath, reconcileExternalTaskChanges, watchTaskList,
  unassignTeammateTasks, _taskTrackerHooks,
} from '../src/tools/task-tracker';
import { projectStateDir } from '../src/reference-journal';
import type { ToolContext } from '../src/types';

let cwd = '';
let savedData: string | undefined;
let savedList: string | undefined;
beforeEach(() => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-tasks-br-'));
  savedData = process.env.SUPERINFERENCE_DATA_DIR;
  savedList = process.env.AMI_TASK_LIST_ID;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(cwd, 'data');
  delete process.env.AMI_TASK_LIST_ID;
  resetTaskState();
});
afterEach(() => {
  mock.restoreAll();
  resetTaskState();
  if (savedData === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = savedData;
  if (savedList !== undefined) process.env.AMI_TASK_LIST_ID = savedList;
  fs.rmSync(cwd, { recursive: true, force: true });
});

const good = { id: 1, subject: 's', description: 'd', status: 'pending', blocks: [], blockedBy: [] };
const listFile = () => path.join(projectStateDir(cwd), 'tasks.json');
const persist = (tasks: unknown) => { fs.mkdirSync(path.dirname(listFile()), { recursive: true }); fs.writeFileSync(listFile(), JSON.stringify({ tasks })); };

const MALFORMED: unknown[] = [
  null, 7,
  { ...good, id: 'x' }, { ...good, id: 2, subject: 1 }, { ...good, id: 3, description: 1 }, { ...good, id: 4, status: 'lost' },
  { ...good, id: 5, blocks: 'no' }, { ...good, id: 6, blocks: ['a'] }, { ...good, id: 7, blockedBy: {} }, { ...good, id: 8, blockedBy: ['a'] },
  { ...good, id: 9, activeForm: 3 }, { ...good, id: 10, owner: 3 }, { ...good, id: 11, metadata: 'm' },
  { ...good, id: 12, metadata: null }, { ...good, id: 13, metadata: [] },
];

describe('persisted task records', () => {
  it('drops each malformed record without losing the valid one', () => {
    persist([...MALFORMED, { ...good, id: 20, activeForm: 'doing', owner: 'w', metadata: {} }]);
    setTaskPersistPath(cwd);
    assert.deepEqual([...getTaskState().keys()], [20]);
    assert.deepEqual(reconcileExternalTaskChanges(), []);
  });

  it('treats a non-array task field as an empty list', () => {
    persist('corrupt');
    setTaskPersistPath(cwd);
    assert.equal(getTaskState().size, 0);
    assert.deepEqual(reconcileExternalTaskChanges(), []);
  });
});

describe('task list watching', () => {
  function capture() {
    let listener: ((e: string, f: string | null) => void) | undefined;
    mock.method(_taskTrackerHooks, 'watch', ((_dir: string, cb: typeof listener) => { listener = cb; return { close() {}, unref() {} }; }) as never);
    return (file: string | null) => listener!('change', file);
  }

  it('ignores events before a list is bound and for other files', async () => {
    const emit = capture();
    const seen: unknown[] = [];
    const watcher = watchTaskList(cwd, (c) => seen.push(c), { debounceMs: 1 });
    emit('tasks.json');
    setTaskPersistPath(cwd);
    persist([good]);
    emit('other.json');
    assert.deepEqual(seen, []);
    const done = new Promise<void>((resolve) => {
      const poll = () => (seen.length ? resolve() : void setImmediate(poll));
      poll();
    });
    emit(null);
    emit('tasks.json');
    await done;
    assert.equal(seen.length, 1);
    watcher.close();
    watcher.close();
    emit('tasks.json');
  });

  it('cancels a pending reconcile when closed', () => {
    const emit = capture();
    setTaskPersistPath(cwd);
    persist([good]);
    let calls = 0;
    const watcher = watchTaskList(cwd, () => { calls++; }, { debounceMs: 60_000 });
    emit('tasks.json');
    watcher.close();
    assert.equal(calls, 0);
  });
});

describe('ownership', () => {
  const ctx = () => ({ cwd, abortSignal: new AbortController().signal }) as unknown as ToolContext;
  const run = (input: Record<string, unknown>) => taskTrackerTool.execute(input, ctx());

  it('releases nothing when no owner identity is usable', async () => {
    await run({ action: 'create', subject: 'a', description: 'd' });
    const result = await unassignTeammateTasks(['', '  '], 'nobody', 'shutdown');
    assert.deepEqual(result.unassignedTasks, []);
    assert.equal(result.notificationMessage, 'nobody has shut down.');
  });

  it('reports an owner with only finished work as idle without task numbers', async () => {
    await run({ action: 'create', subject: 'a', description: 'd' });
    await run({ action: 'update', task_id: '1', owner: 'w' });
    await run({ action: 'update', task_id: '1', status: 'completed' });
    const status = await run({ action: 'status' });
    assert.equal(status.output, 'w: idle');
  });

  it('suggests verification once every visible task is complete', async () => {
    for (const subject of ['a', 'b', 'c']) await run({ action: 'create', subject, description: 'd' });
    let last = '';
    for (const id of ['1', '2', '3']) last = (await run({ action: 'update', task_id: id, status: 'completed' })).output;
    assert.match(last, /none covers verification/);
  });
});
