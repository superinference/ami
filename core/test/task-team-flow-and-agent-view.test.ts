// Teammates of one team are ONE group in the TUI, named after the team, and every agent (foreground or background) is
// described by the same process-manager view with its own name and team. Before, each teammate opened a flow of its own
// labelled by its task description when spawned more than a few seconds apart, the team name appeared nowhere, and a
// foreground teammate was invisible to anything but the roster.
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { resetAllMailboxes } from '../src/tools/send-message';
import { teamCreateTool, resetTeam } from '../src/tools/team';
import { ProcessManager } from '../src/process-manager';
import { FlowManager } from '../src/flow-manager';
import type { ToolContext, EngineConfig } from '../src/types';

let tmp: string;
let dataDir: string;
let pm: ProcessManager;
let release: () => void;
let gate: Promise<void>;
beforeEach(() => {
  resetTeam(); resetAgentRegistry(); resetAllMailboxes();
  tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-team-flow-'));
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-team-flow-data-'));
  process.env.SUPERINFERENCE_DATA_DIR = dataDir;
  pm = new ProcessManager(tmp);
  gate = new Promise<void>((r) => { release = r; });
});
afterEach(() => {
  release();
  pm.cleanup(); resetTeam(); resetAgentRegistry(); resetAllMailboxes();
  delete process.env.SUPERINFERENCE_DATA_DIR;
  fs.rmSync(tmp, { recursive: true, force: true });
  fs.rmSync(dataDir, { recursive: true, force: true });
});

function ctx(): ToolContext {
  async function* submit() {
    yield { type: 'text_delta', text: 'working' } as never;
    yield { type: 'tool_use_start', toolName: 'file_read', input: { path: 'parser.py' } } as never;
    await gate;
    yield { type: 'text_delta', text: 'done' } as never;
  }
  return {
    cwd: tmp,
    abortSignal: new AbortController().signal,
    processManager: pm,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
    _engineFactory: (_c: EngineConfig) => ({ submit, shutdown() {} }) as never,
  } as unknown as ToolContext;
}
const idOf = (out: unknown) => /agent-[0-9a-f]+/.exec(String(out))?.[0] ?? '';

describe('team teammates share one flow', () => {
  it('two named background teammates of a team land in ONE flow named after the team, even when spawned apart', async () => {
    const c = ctx();
    await teamCreateTool.execute({ team_name: 'crew' }, c);
    const a = idOf((await taskTool.execute({ prompt: 'write parser', name: 'parser-dev', team_name: 'crew', run_in_background: true, description: 'Write the parser' }, c)).output);
    // spawned well outside the 5 s burst window that groups unrelated agents
    const realNow = Date.now;
    Date.now = () => realNow() + 60_000;
    let b = '';
    try {
      b = idOf((await taskTool.execute({ prompt: 'write formatter', name: 'formatter-dev', team_name: 'crew', run_in_background: true, description: 'Write the formatter' }, c)).output);
    } finally {
      Date.now = realNow;
    }
    const flows = pm.flowManager.listFlows();
    assert.equal(flows.length, 1, `one flow, got ${flows.map((f) => f.description).join(' | ')}`);
    assert.equal(flows[0]!.description, 'team crew');
    assert.equal(flows[0]!.team, 'crew', 'the flow says which team it is, so no consumer parses the description');
    assert.deepEqual([...flows[0]!.agentIds].sort(), [a, b].sort());
  });

  it('unrelated agents spawned apart stay in separate flows named after their own work', async () => {
    const f = new FlowManager();
    const realNow = Date.now;
    const first = f.trackSpawn('agent-aaaaaaaa', 'Task one');
    Date.now = () => realNow() + 60_000;
    let second = '';
    try { second = f.trackSpawn('agent-bbbbbbbb', 'Task two'); } finally { Date.now = realNow; }
    assert.notEqual(first, second);
    assert.equal(f.getFlow(first)!.description, 'Task one');
    assert.equal(f.getFlow(second)!.description, 'Task two');
  });

  it('two teams get two flows', () => {
    const f = new FlowManager();
    const one = f.trackSpawn('agent-aaaaaaaa', 'x', 'alpha');
    const two = f.trackSpawn('agent-bbbbbbbb', 'y', 'beta');
    assert.equal(f.getFlow(two)!.team, 'beta');
    assert.equal(f.getFlow(f.trackSpawn('agent-dddddddd', 'plain'))!.team, undefined, 'a plain flow has no team');
    const again = f.trackSpawn('agent-cccccccc', 'z', 'alpha');
    assert.notEqual(one, two);
    assert.equal(again, one);
    assert.deepEqual([f.getFlow(one)!.description, f.getFlow(two)!.description], ['team alpha', 'team beta']);
  });

  it('once every teammate has finished, a later teammate starts a fresh team flow', () => {
    const f = new FlowManager();
    const first = f.trackSpawn('agent-aaaaaaaa', 'x', 'alpha');
    f.updateFlowStatus(first, () => 'completed');
    const next = f.trackSpawn('agent-bbbbbbbb', 'y', 'alpha');
    assert.notEqual(next, first);
  });
});

describe('every agent is one process-manager view', () => {
  it('a background teammate has its name, team and live progress; a foreground one the same', async () => {
    const c = ctx();
    await teamCreateTool.execute({ team_name: 'crew' }, c);
    const bg = idOf((await taskTool.execute({ prompt: 'write parser', name: 'parser-dev', team_name: 'crew', run_in_background: true }, c)).output);
    const fgRun = taskTool.execute({ prompt: 'review it', name: 'reviewer', team_name: 'crew', description: 'Review it' }, c);
    const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
    for (let i = 0; i < 200 && !pm.listAgents().some((a) => a.mode === 'foreground' && a.toolCount === 1); i++) await sleep(10);
    const byName = new Map(pm.listAgents().map((a) => [a.name, a]));
    const parser = byName.get('parser-dev')!;
    assert.equal(parser.id, bg);
    assert.equal(parser.team, 'crew');
    assert.equal(parser.mode, 'background');
    assert.equal(parser.status, 'running');
    const reviewer = byName.get('reviewer')!;
    assert.equal(reviewer.mode, 'foreground');
    assert.equal(reviewer.team, 'crew');
    assert.equal(reviewer.status, 'running');
    assert.equal(reviewer.toolCount, 1, 'its tool calls are counted as it works');
    assert.match(String(reviewer.activity), /file_read/, 'and its latest tool call is what it is doing');
    release();
    await fgRun;
    assert.equal(pm.getAgent(reviewer.id)!.status, 'completed');
  });
});
