import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { FlowManager } from '../src/flow-manager';
import { ProcessManager } from '../src/process-manager';
import { formatWorkflowProgress, parseWorkflowProgress } from '../src/workflow-progress';
import { toWorkflowRunView, workflowRunName } from '../src/process-manager-workflow-runs';

describe('workflow progress text', () => {
  it('is written and read back through one format', () => {
    for (const p of [{ phase: 'Analyze', done: 1, total: 4 }, { done: 0, total: 0 }, { phase: 'a · b', done: 12, total: 30 }]) {
      assert.deepEqual(parseWorkflowProgress(formatWorkflowProgress(p)), p);
    }
  });
  it('reads nothing from text that is not progress', () => {
    for (const s of [undefined, '', 'running', 'Analyze · soon']) assert.equal(parseWorkflowProgress(s), null);
  });
  it('keeps a summary within its length cap', () => {
    assert.ok(formatWorkflowProgress({ phase: 'x'.repeat(200), done: 1, total: 2 }).length <= 80);
  });
});

describe('agent group kinds', () => {
  it('a team spawn makes a team group and a loose spawn makes a batch', () => {
    const fm = new FlowManager();
    const team = fm.trackSpawn('agent-aaaaaaaaaaaaaaaa', 'writer', 'crew');
    const loose = fm.trackSpawn('agent-bbbbbbbbbbbbbbbb', 'Write the parser');
    assert.equal(fm.getFlow(team)?.kind, 'team');
    assert.equal(fm.getFlow(team)?.description, 'team crew');
    assert.equal(fm.getFlow(loose)?.kind, 'batch');
  });
  it('a workflow group is made with its kind, and holds the run beside its agents', () => {
    const fm = new FlowManager();
    const id = fm.createFlow('workflow audit', undefined, 'workflow');
    fm.addAgent(id, 'workflow-cccccccccccccccc');
    fm.addAgent(id, 'agent-aaaaaaaaaaaaaaaa');
    const flow = fm.getFlow(id)!;
    assert.equal(flow.kind, 'workflow');
    assert.equal(flow.description, 'workflow audit');
    assert.deepEqual(flow.agentIds, ['workflow-cccccccccccccccc', 'agent-aaaaaaaaaaaaaaaa']);
    assert.equal(fm.getFlow(fm.createFlow('plain'))?.kind, 'batch', 'a group made without a kind is a batch');
  });
  it('a finished workflow group ends and lingers like a team', () => {
    const fm = new FlowManager();
    const id = fm.createFlow('workflow audit', undefined, 'workflow');
    fm.addAgent(id, 'workflow-cccccccccccccccc');
    fm.updateFlowStatus(id, () => 'running');
    assert.equal(fm.getFlow(id)?.status, 'active');
    fm.updateFlowStatus(id, () => 'completed');
    assert.equal(fm.getFlow(id)?.status, 'completed');
    assert.ok((fm.getFlow(id)?.evictAfter ?? 0) > Date.now());
  });
  it('two runs of the same workflow are two groups', () => {
    const fm = new FlowManager();
    assert.notEqual(fm.createFlow('workflow audit', undefined, 'workflow'), fm.createFlow('workflow audit', undefined, 'workflow'));
  });
});

describe('listWorkflowRuns', () => {
  it('lists a run with its name, phase and counts, and not the agents', () => {
    const pm = new ProcessManager(process.cwd());
    pm.registerAgent('agent-cccccccccccccccc', { command: '[workflow] audit', description: 'Workflow: audit', outputPath: '/tmp/x', abortFn: () => {}, kind: 'workflow' });
    pm.registerAgent('agent-eeeeeeeeeeeeeeee', { command: '[agent] w', description: 'writer', outputPath: '/tmp/y', abortFn: () => {} });
    pm.updateEntry('agent-cccccccccccccccc', { progressSummary: formatWorkflowProgress({ phase: 'Analyze', done: 2, total: 5 }), tokenCount: 900 });
    const runs = pm.listWorkflowRuns();
    assert.equal(runs.length, 1);
    assert.deepEqual({ name: runs[0]!.name, phase: runs[0]!.phase, done: runs[0]!.done, total: runs[0]!.total, status: runs[0]!.status, tokenCount: runs[0]!.tokenCount },
      { name: 'audit', phase: 'Analyze', done: 2, total: 5, status: 'running', tokenCount: 900 });
    assert.deepEqual(pm.listAgents().map((a) => a.id), ['agent-eeeeeeeeeeeeeeee'], 'a run is a group, not an agent');
  });
  it('shows zero counts before the run reports any', () => {
    const view = toWorkflowRunView({ taskId: 't', description: 'Workflow: x', status: 'running', startTime: 5 });
    assert.deepEqual([view.name, view.done, view.total, view.phase], ['x', 0, 0, undefined]);
  });
  it('names a run from its command when it has no description', () => {
    assert.equal(workflowRunName({ command: '[workflow] sweep' }), 'sweep');
    assert.equal(workflowRunName({}), 'workflow');
  });
});
