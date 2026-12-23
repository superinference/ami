import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { ProcessManager } from '../src/process-manager';

// The process manager keeps ONE list of agents. A teammate or subagent shows up in it the same way whether it blocks the
// turn that started it or runs beside it, so the status line, the Agents tab, /fleet, /tasks, the team orchestration and
// send_message all read the same thing and cannot disagree about who is running.
const dirs: string[] = [];
after(() => { for (const d of dirs) fs.rmSync(d, { recursive: true, force: true }); });
function newPm(): ProcessManager {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-pm-view-'));
  dirs.push(d);
  return new ProcessManager(d);
}
const reg = (pm: ProcessManager, id: string, extra: Record<string, unknown> = {}) =>
  pm.registerAgent(id, { command: 'agent', description: `job ${id}`, outputPath: path.join(os.tmpdir(), `${id}.out`), abortFn: () => {}, ...extra } as never);

describe('ProcessManager.listAgents', () => {
  it('lists background and foreground agents together, oldest first', async () => {
    const pm = newPm();
    reg(pm, 'agent-bg');
    await new Promise((r) => setTimeout(r, 5));
    pm.registerForegroundAbort('agent-fg', () => {}, { label: 'Review it' });
    const list = pm.listAgents();
    assert.deepEqual(list.map((a) => [a.id, a.mode]), [['agent-bg', 'background'], ['agent-fg', 'foreground']]);
    pm.cleanup();
  });

  it('a background agent carries the prompt it was spawned with, and nothing when it had none', () => {
    const pm = newPm();
    reg(pm, 'agent-p', { prompt: 'Draft the closing section' });
    reg(pm, 'agent-q');
    assert.equal(pm.getAgent('agent-p')?.prompt, 'Draft the closing section');
    assert.equal('prompt' in (pm.getAgent('agent-q') ?? {}), false);
    pm.cleanup();
  });

  it('leaves out tasks that are not agents', () => {
    const pm = newPm();
    reg(pm, 'agent-1');
    reg(pm, 'wf-1', { kind: 'workflow' });
    assert.deepEqual(pm.listAgents().map((a) => a.id), ['agent-1']);
    pm.cleanup();
  });

  it('a background agent carries its name, team, idle flag, counts and current activity', () => {
    const pm = newPm();
    reg(pm, 'agent-1', { agentName: 'parser-dev', teamName: 'crew' });
    pm.updateEntry('agent-1', { tokenCount: 1200, toolCount: 3, progressSummary: 'file_edit parser.py' });
    const v = pm.getAgent('agent-1')!;
    assert.equal(v.name, 'parser-dev');
    assert.equal(v.label, 'parser-dev', 'a named agent is shown by its name');
    assert.equal(v.team, 'crew');
    assert.equal(v.mode, 'background');
    assert.equal(v.status, 'running');
    assert.equal(v.tokenCount, 1200);
    assert.equal(v.toolCount, 3);
    assert.equal(v.activity, 'file_edit parser.py');
    assert.equal(v.idle, undefined);
    pm.cleanup();
  });

  it('an unnamed agent is shown by its description and has no name or team', () => {
    const pm = newPm();
    reg(pm, 'agent-1');
    const v = pm.getAgent('agent-1')!;
    assert.equal(v.name, undefined);
    assert.equal(v.team, undefined);
    assert.equal(v.label, 'job agent-1');
    pm.cleanup();
  });

  it('the AI summary of what an agent is doing wins over the raw progress line', () => {
    const pm = newPm();
    reg(pm, 'agent-1');
    pm.updateEntry('agent-1', { progressSummary: 'raw tick', agentSummary: 'Writing the parser' });
    assert.equal(pm.getAgent('agent-1')!.activity, 'Writing the parser');
    pm.cleanup();
  });

  it('a finished background agent keeps its end time and terminal status', () => {
    const pm = newPm();
    reg(pm, 'agent-1');
    pm.updateEntry('agent-1', { status: 'failed', exitCode: 1 });
    const v = pm.getAgent('agent-1')!;
    assert.equal(v.status, 'failed');
    assert.ok(typeof v.endTime === 'number');
    pm.cleanup();
  });

  it('a foreground agent carries its name, team and live progress, and how it finished', () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-fg', () => {}, { label: 'Review it', name: 'reviewer', team: 'crew' });
    pm.noteForegroundActivity('agent-fg', { tokenCount: 900, toolCount: 2, activity: 'file_read parser.py' });
    const live = pm.getAgent('agent-fg')!;
    assert.equal(live.label, 'reviewer');
    assert.equal(live.name, 'reviewer');
    assert.equal(live.team, 'crew');
    assert.equal(live.mode, 'foreground');
    assert.equal(live.tokenCount, 900);
    assert.equal(live.toolCount, 2);
    assert.equal(live.activity, 'file_read parser.py');
    pm.finishForegroundAgent('agent-fg', 'failed');
    const done = pm.getAgent('agent-fg')!;
    assert.equal(done.status, 'failed');
    assert.ok(typeof done.endTime === 'number');
    pm.cleanup();
  });

  it('an unnamed foreground agent is shown by its description', () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-fg', () => {}, { label: 'Review it' });
    assert.equal(pm.getAgent('agent-fg')!.label, 'Review it');
    assert.equal(pm.getAgent('agent-fg')!.name, undefined);
    pm.cleanup();
  });

  it('getAgent is undefined for an unknown id and for a task that is not an agent', () => {
    const pm = newPm();
    reg(pm, 'wf-1', { kind: 'workflow' });
    assert.equal(pm.getAgent('nope'), undefined);
    assert.equal(pm.getAgent('wf-1'), undefined);
    pm.cleanup();
  });

  it('getStatus and isActive answer for a foreground agent through the same query as a background one', () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-fg', () => {});
    assert.equal(pm.getStatus('agent-fg'), 'running');
    assert.equal(pm.isActive('agent-fg'), true);
    pm.finishForegroundAgent('agent-fg');
    assert.equal(pm.getStatus('agent-fg'), 'completed');
    assert.equal(pm.isActive('agent-fg'), false);
    assert.equal(pm.isActive('nope'), false);
    pm.cleanup();
  });

  it('a background agent resumed in the foreground is one agent: running, in its new run, everywhere', async () => {
    const pm = newPm();
    reg(pm, 'agent-1', { agentName: 'implementer' });
    pm.updateEntry('agent-1', { status: 'completed', exitCode: 0 });
    pm.registerForegroundAbort('agent-1', () => {}, { name: 'implementer' });
    assert.deepEqual(pm.listAgents().map((a) => [a.id, a.mode, a.status]), [['agent-1', 'foreground', 'running']]);
    assert.equal(pm.getStatus('agent-1'), 'running', 'send_message must not refuse it as finished');
    assert.equal(pm.isActive('agent-1'), true);
    assert.equal(pm.getAgent('agent-1')!.status, 'running');
    const activity = pm.summarizeActivity();
    assert.deepEqual([activity.running.map((a) => a.id), activity.completed, activity.failed], [['agent-1'], 0, 0], 'the live line counts it once');
    pm.finishForegroundAgent('agent-1', 'completed');
    assert.deepEqual(pm.listAgents().map((a) => [a.id, a.mode, a.status]), [['agent-1', 'foreground', 'completed']]);
    pm.cleanup();
  });

  it('a foreground agent resumed in the background is one agent: running, in its new run, everywhere', async () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-2', () => {}, { name: 'parser' });
    pm.finishForegroundAgent('agent-2', 'completed');
    reg(pm, 'agent-2', { agentName: 'parser', abortSignal: new AbortController().signal });
    assert.deepEqual(pm.listAgents().map((a) => [a.id, a.mode, a.status]), [['agent-2', 'background', 'running']]);
    assert.equal(pm.getStatus('agent-2'), 'running');
    assert.equal(pm.getAgent('agent-2')!.mode, 'background');
    assert.equal(pm.isActive('agent-2'), true);
    pm.updateEntry('agent-2', { status: 'completed', exitCode: 0 });
    assert.equal(pm.isActive('agent-2'), false, 'its finished foreground run does not make it look active');
    pm.cleanup();
  });

  it('returns copies, so a caller cannot change what the manager keeps', () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-fg', () => {}, { label: 'x' });
    (pm.listAgents()[0] as { label: string }).label = 'changed';
    assert.equal(pm.getAgent('agent-fg')!.label, 'x');
    pm.cleanup();
  });
});
