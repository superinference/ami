import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { ProcessManager } from '../src/process-manager';
import { summarizeAgentActivity } from '../src/process-manager-agent-activity';
import { toWorkflowRunView } from '../src/process-manager-workflow-runs';
import { formatWorkflowProgress } from '../src/workflow-progress';

const reg = (pm: ProcessManager, id: string, description: string, extra: { kind?: 'workflow' } = {}) =>
  pm.registerAgent(id, { command: `[agent] ${description}`, description, outputPath: `/tmp/${id}`, abortFn: () => {}, ...extra });

describe('summarizeActivity: the numbers behind the live line and /agents', () => {
  it('is empty when nothing has run', () => {
    const a = new ProcessManager(process.cwd()).summarizeActivity();
    assert.deepEqual([a.running, a.completed, a.failed, a.teams, a.workflows, a.workflowsDone, a.workflowsFailed], [[], 0, 0, [], [], 0, 0]);
  });

  it('counts agents by how they ended and lists the ones still working', () => {
    const pm = new ProcessManager(process.cwd());
    reg(pm, 'agent-1111111111111111', 'working');
    reg(pm, 'agent-2222222222222222', 'finished');
    reg(pm, 'agent-3333333333333333', 'crashed');
    reg(pm, 'agent-4444444444444444', 'stopped');
    pm.updateEntry('agent-2222222222222222', { status: 'completed' });
    pm.updateEntry('agent-3333333333333333', { status: 'failed' });
    pm.updateEntry('agent-4444444444444444', { status: 'killed' });
    const a = pm.summarizeActivity();
    assert.deepEqual(a.running.map((x) => x.label), ['working']);
    assert.equal(a.completed, 1);
    assert.equal(a.failed, 2, 'a failed and a stopped agent both count as failed');
  });

  it('names each team with a running agent once, in the order the teams started', () => {
    const pm = new ProcessManager(process.cwd());
    pm.registerForegroundAbort('a1', () => {}, { label: 'one', name: 'one', team: 'crew' });
    pm.registerForegroundAbort('a2', () => {}, { label: 'two', name: 'two', team: 'crew' });
    pm.registerForegroundAbort('a3', () => {}, { label: 'three', name: 'three', team: 'audit' });
    pm.registerForegroundAbort('a4', () => {}, { label: 'loose', name: 'loose' });
    assert.deepEqual(pm.summarizeActivity().teams, ['crew', 'audit']);
  });

  it('counts workflow runs the way it counts agents: going, done and failed', () => {
    const pm = new ProcessManager(process.cwd());
    for (const [id, name] of [['agent-aaaaaaaaaaaaaaaa', 'going'], ['agent-bbbbbbbbbbbbbbbb', 'done'], ['agent-cccccccccccccccc', 'failed'], ['agent-dddddddddddddddd', 'stopped']] as const) {
      pm.registerAgent(id, { command: `[workflow] ${name}`, description: `Workflow: ${name}`, outputPath: `/tmp/${id}`, abortFn: () => {}, kind: 'workflow' });
    }
    pm.updateEntry('agent-aaaaaaaaaaaaaaaa', { progressSummary: formatWorkflowProgress({ phase: 'Scan', done: 1, total: 3 }) });
    pm.updateEntry('agent-bbbbbbbbbbbbbbbb', { status: 'completed' });
    pm.updateEntry('agent-cccccccccccccccc', { status: 'failed' });
    pm.updateEntry('agent-dddddddddddddddd', { status: 'killed' });
    const a = pm.summarizeActivity();
    assert.deepEqual(a.workflows.map((w) => [w.name, w.phase, w.done, w.total]), [['going', 'Scan', 1, 3]]);
    assert.deepEqual([a.workflowsDone, a.workflowsFailed], [1, 2]);
    assert.deepEqual(a.running, [], 'a run is a group, never an agent');
  });

  it('is the same function the cli calls on plain lists', () => {
    assert.deepEqual(summarizeAgentActivity([], []), new ProcessManager(process.cwd()).summarizeActivity());
  });
});

describe('a workflow run view', () => {
  it('carries the end time and token count once the run has them, and omits them before', () => {
    const base = { taskId: 't', description: 'Workflow: x', status: 'running' as const, startTime: 5 };
    const open = toWorkflowRunView(base);
    assert.equal('endTime' in open, false);
    assert.equal('tokenCount' in open, false);
    const done = toWorkflowRunView({ ...base, status: 'completed', endTime: 9, tokenCount: 120 });
    assert.deepEqual([done.endTime, done.tokenCount], [9, 120]);
    assert.equal(toWorkflowRunView({ ...base, endTime: 0 }).endTime, 0, 'a zero end time is still an end time');
  });
});
