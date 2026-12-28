// A team's group keeps what the team is for, so the Agents tab can say it beside the team's name.
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { FlowManager } from '../src/flow-manager';
import { ProcessManager } from '../src/process-manager';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { teamCreateTool, resetTeam } from '../src/tools/team';
import type { ToolContext } from '../src/types';

let dataDir: string;
before(() => { dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-team-about-')); process.env.SUPERINFERENCE_DATA_DIR = dataDir; });
after(() => { delete process.env.SUPERINFERENCE_DATA_DIR; fs.rmSync(dataDir, { recursive: true, force: true }); });

describe('a team group keeps the team description', () => {
  it('records it on the group the team agents join', () => {
    const fm = new FlowManager();
    const id = fm.trackSpawn('agent-0000000000000001', 'parser-dev', 'csv', '  CSV tools build  ');
    fm.trackSpawn('agent-0000000000000002', 'formatter-dev', 'csv');
    const flow = fm.listFlows().find((f) => f.flowId === id)!;
    assert.equal(flow.about, 'CSV tools build');
    assert.equal(flow.agentIds.length, 2);
  });

  it('leaves it unset for a team without one and for agents outside a team', () => {
    const fm = new FlowManager();
    const team = fm.trackSpawn('agent-0000000000000003', 'a', 'bare', '   ');
    const batch = fm.trackSpawn('agent-0000000000000004', 'b', undefined, 'ignored');
    assert.equal(fm.listFlows().find((f) => f.flowId === team)!.about, undefined);
    assert.equal(fm.listFlows().find((f) => f.flowId === batch)!.about, undefined);
  });

  it('is passed on by the task tool when it spawns a background teammate', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-team-about-cwd-'));
    const pm = new ProcessManager(tmp);
    async function* submit() { yield { type: 'text_delta', text: 'ok' } as never; }
    const ctx = {
      cwd: tmp,
      abortSignal: new AbortController().signal,
      processManager: pm,
      _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
      _engineFactory: () => ({ submit, shutdown() {} }) as never,
    } as unknown as ToolContext;
    try {
      await teamCreateTool.execute({ team_name: 'aboutcrew', description: 'CSV tools build' }, ctx);
      const res = await taskTool.execute({ prompt: 'write it', name: 'worker', description: 'Write it', run_in_background: true }, ctx);
      assert.notEqual(res.isError, true, res.output);
      const flow = (pm as unknown as { flowManager: FlowManager }).flowManager.listFlows().find((f) => f.team === 'aboutcrew');
      assert.equal(flow?.about, 'CSV tools build');
    } finally {
      pm.cleanup(); resetTeam(); resetAgentRegistry();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
