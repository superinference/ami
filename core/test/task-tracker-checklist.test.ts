// task_tracker is the one checklist: what the frontends draw (checklistView), when they are told it changed
// (todo_update), and which list a session works on (its own, a team's, or an override).
import { describe, it, beforeEach, afterEach, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  taskTrackerTool,
  resetTaskState,
  setTaskPersistPath,
  checklistView,
  followSessionChecklist,
  getTaskState,
} from '../src/tools/task-tracker';
import { createDefaultTools } from '../src/tools/index';
import type { ToolContext } from '../src/types';

const dirs: string[] = [];
function tmp(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'tt-checklist-'));
  dirs.push(d);
  return d;
}
after(() => { for (const d of dirs) fs.rmSync(d, { recursive: true, force: true }); });

/** A tool context that records what the tool emits to the frontends. */
function recording(): { ctx: ToolContext; events: Array<{ type: string; todos?: unknown }> } {
  const events: Array<{ type: string; todos?: unknown }> = [];
  // Only the checklist events: the tool also emits a task_updated event per task it changes.
  const emit = (e: { type: string }) => { if (e.type === 'todo_update') events.push(e); };
  return { ctx: { cwd: '/w', _emitChild: emit } as unknown as ToolContext, events };
}
const run = (input: Record<string, unknown>, ctx: ToolContext) => taskTrackerTool.execute(input, ctx);

const savedEnv = { ami: process.env.AMI_TASK_LIST_ID, compat: process.env.CLAUDE_CODE_TASK_LIST_ID };
beforeEach(() => {
  resetTaskState();
  delete process.env.AMI_TASK_LIST_ID;
  delete process.env.CLAUDE_CODE_TASK_LIST_ID;
});
afterEach(() => {
  for (const [k, v] of [['AMI_TASK_LIST_ID', savedEnv.ami], ['CLAUDE_CODE_TASK_LIST_ID', savedEnv.compat]] as const) {
    if (v === undefined) delete process.env[k]; else process.env[k] = v;
  }
});

describe('task_tracker is the only checklist tool', () => {
  it('is registered whatever the old task-mode knobs say, and todo_write / todo_read are gone', () => {
    const saved = { a: process.env.CLAUDE_CODE_ENABLE_TASKS, b: process.env.AMI_TASK_TRACKER };
    process.env.CLAUDE_CODE_ENABLE_TASKS = '0';
    process.env.AMI_TASK_TRACKER = '0';
    try {
      const registry = createDefaultTools(os.tmpdir());
      assert.ok(registry.get('task_tracker'), 'task_tracker stays: it is the only checklist');
      assert.equal(registry.get('todo_write'), undefined);
      assert.equal(registry.get('todo_read'), undefined);
      assert.equal(taskTrackerTool.isEnabled, undefined, 'no enablement gate');
    } finally {
      if (saved.a === undefined) delete process.env.CLAUDE_CODE_ENABLE_TASKS; else process.env.CLAUDE_CODE_ENABLE_TASKS = saved.a;
      if (saved.b === undefined) delete process.env.AMI_TASK_TRACKER; else process.env.AMI_TASK_TRACKER = saved.b;
    }
  });
});

describe('checklistView: what the status-line panel, /todos and the resume recap draw', () => {
  it('lists the visible tasks in id order as id / content / status / activeForm', async () => {
    const { ctx } = recording();
    await run({ action: 'create', subject: 'Write the parser', activeForm: 'Writing the parser' }, ctx);
    await run({ action: 'create', subject: 'Bookkeeping', metadata: { _internal: true } }, ctx);
    await run({ action: 'create', subject: 'Run the tests' }, ctx);
    await run({ action: 'update', task_id: '1', status: 'in_progress' }, ctx);
    assert.deepEqual(checklistView(), [
      { id: '1', content: 'Write the parser', status: 'in_progress', activeForm: 'Writing the parser' },
      { id: '3', content: 'Run the tests', status: 'pending' },
    ]);
  });
});

describe('checklistView carries what a task waits on', () => {
  it('lists the ids in blockedBy, so the panel can say "blocked by #1"', async () => {
    const { ctx } = recording();
    await run({ action: 'create', subject: 'Design' }, ctx);
    await run({ action: 'create', subject: 'Build' }, ctx);
    await run({ action: 'update', task_id: '2', addBlockedBy: ['1'] }, ctx);
    assert.deepEqual(checklistView(), [
      { id: '1', content: 'Design', status: 'pending' },
      { id: '2', content: 'Build', status: 'pending', blockedBy: ['1'] },
    ]);
  });
});

describe('todo_update: the frontends hear about a change, and only about a change', () => {
  it('emits the new checklist after create and update, and nothing after list, get or a no-op update', async () => {
    const { ctx, events } = recording();
    await run({ action: 'create', subject: 'One' }, ctx);
    assert.deepEqual(events, [{ type: 'todo_update', todos: [{ id: '1', content: 'One', status: 'pending' }] }]);
    await run({ action: 'list' }, ctx);
    await run({ action: 'get', task_id: '1' }, ctx);
    await run({ action: 'update', task_id: '1', description: 'more detail' }, ctx);
    assert.equal(events.length, 1, 'reads and changes the panel does not draw emit nothing');
    await run({ action: 'update', task_id: '1', status: 'completed' }, ctx);
    assert.deepEqual(events[1], { type: 'todo_update', todos: [{ id: '1', content: 'One', status: 'completed' }] });
    await run({ action: 'delete', task_id: '1' }, ctx);
    assert.deepEqual(events[2], { type: 'todo_update', todos: [] });
  });

  it('emits nothing for a call that fails', async () => {
    const { ctx, events } = recording();
    const r = await run({ action: 'create' }, ctx);
    assert.equal(r.isError, true);
    assert.deepEqual(events, []);
  });
});

describe('which list a session works on', () => {
  it('each session keeps its own list, which it finds again when it comes back', async () => {
    const cwd = tmp();
    const { ctx } = recording();
    setTaskPersistPath(cwd, undefined, 'session-a');
    await run({ action: 'create', subject: 'A task' }, ctx);
    setTaskPersistPath(cwd, undefined, 'session-b');
    assert.deepEqual(checklistView(), [], 'a new session starts with an empty checklist');
    await run({ action: 'create', subject: 'B task' }, ctx);
    setTaskPersistPath(cwd, undefined, 'session-a');
    assert.deepEqual(checklistView().map((t) => t.content), ['A task'], 'a resumed session gets its own list back');
  });

  it("a new team's list starts empty instead of inheriting the session's tasks", async () => {
    const cwd = tmp();
    const { ctx } = recording();
    setTaskPersistPath(cwd, undefined, 'lead-session');
    await run({ action: 'create', subject: 'Session task' }, ctx);
    setTaskPersistPath(cwd, 'new-team');
    assert.equal(getTaskState().size, 0, 'the team list holds only its own tasks');
    await run({ action: 'create', subject: 'Team task' }, ctx);
    assert.deepEqual(checklistView(), [{ id: '1', content: 'Team task', status: 'pending' }], 'ids start over in the team list');
  });

  it('AMI_TASK_LIST_ID names one list every session shares', async () => {
    const cwd = tmp();
    const { ctx } = recording();
    process.env.AMI_TASK_LIST_ID = 'shared';
    setTaskPersistPath(cwd, undefined, 'session-a');
    await run({ action: 'create', subject: 'Shared task' }, ctx);
    setTaskPersistPath(cwd, undefined, 'session-b');
    assert.deepEqual(checklistView().map((t) => t.content), ['Shared task']);
  });

  it('/resume moves the checklist to the adopted session, but leaves a bound team list alone', async () => {
    const cwd = tmp();
    const { ctx } = recording();
    setTaskPersistPath(cwd, undefined, 'old');
    await run({ action: 'create', subject: 'Old session task' }, ctx);
    setTaskPersistPath(cwd, undefined, 'resumed');
    await run({ action: 'create', subject: 'Resumed session task' }, ctx);
    setTaskPersistPath(cwd, undefined, 'old');
    followSessionChecklist(cwd, 'old', 'resumed');
    assert.deepEqual(checklistView().map((t) => t.content), ['Resumed session task']);

    setTaskPersistPath(cwd, 'the-team');
    await run({ action: 'create', subject: 'Team task' }, ctx);
    followSessionChecklist(cwd, 'resumed', 'other');
    assert.deepEqual(checklistView().map((t) => t.content), ['Team task'], 'a team list stays bound across /resume');
  });
});
