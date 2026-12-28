// A teammate that is resumed must come back as the same named teammate: still in the team, with the team's scratchpad grant.
// Found in a recorded multi-agent demo: the lead resumed its finished implementer, the resumed run had no name and so no
// scratchpad rule, and its first write to the team notes prompted for permission even under --yolo.
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry, getAgentByName } from '../src/tools/task';
import { teamCreateTool, resetTeam } from '../src/tools/team';
import { PermissionManager } from '../src/permissions';
import type { ToolContext, EngineConfig } from '../src/types';
import type { PermissionRule } from '../src/permissions-permission-mode-aliases';

let dataDir: string;
before(() => { dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-resume-team-')); process.env.SUPERINFERENCE_DATA_DIR = dataDir; });
after(() => { delete process.env.SUPERINFERENCE_DATA_DIR; fs.rmSync(dataDir, { recursive: true, force: true }); });

describe('task: resuming a teammate', () => {
  it('keeps its name, so it is still granted the team scratchpad and its team tools', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-resume-cwd-'));
    const configs: EngineConfig[] = [];
    async function* submit() { yield { type: 'text_delta', text: 'ok' } as never; }
    const ctx = {
      cwd: tmp,
      abortSignal: new AbortController().signal,
      _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
      _engineFactory: (c: EngineConfig) => { configs.push(c); return { submit, shutdown() {} } as never; },
    } as unknown as ToolContext;
    try {
      await teamCreateTool.execute({ team_name: 'crew' }, ctx);
      await taskTool.execute({ prompt: 'write it', name: 'worker', team_name: 'crew' }, ctx);
      const first = getAgentByName('worker');
      assert.ok(first, 'the teammate is registered under its name');
      await taskTool.execute({ prompt: 'now add more', resume: first! }, ctx);
      assert.equal(configs.length, 2, 'the resumed run built its own engine');
      const scratchpad = (cfg: EngineConfig): PermissionRule[] =>
        (cfg.permissionRules ?? []).filter((r) => r.tool === '*' && r.action === 'allow' && /\.ami\/teams\/crew\/memory\/\*\*$/.test(r.pattern ?? ''));
      assert.ok(scratchpad(configs[0]!).length > 0, 'the first run has the scratchpad grant');
      assert.ok(scratchpad(configs[1]!).length > 0, 'the resumed run has it too');
      // Both runs record the team beside their transcript, so their spend is counted to it.
      assert.deepEqual(configs.map((c) => c.teamName), ['crew', 'crew']);
      // Its prompt tells it to message the team, so it must keep the tool to do that, as the first run had.
      const toolNames = (cfg: EngineConfig): string[] => ((cfg.tools ?? []) as Array<{ name: string }>).map((tt) => tt.name);
      assert.ok(toolNames(configs[0]!).includes('send_message'), 'the first run can message its team');
      assert.ok(toolNames(configs[1]!).includes('send_message'), 'the resumed run can still message its team');
      for (const run of ['first', 'resumed'] as const) {
        const cfg = configs[run === 'first' ? 0 : 1]!;
        assert.equal(toolNames(cfg).includes('task_list'), toolNames(configs[0]!).includes('task_list'), `${run} run: same team task tools`);
      }
      const pm = new PermissionManager('auto-allow', configs[1]!.permissionRules as PermissionRule[]);
      const note = path.join(tmp, '.ami/teams/crew/memory/notes.md');
      const verdict = await pm.check('file_edit', { file_path: note });
      assert.notEqual(verdict, 'ask', 'a write to the team notes does not prompt');
    } finally {
      resetTeam(); resetAgentRegistry();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('accepts team_name on a resume without repeating the name, and still refuses an unnamed new agent', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-resume-cwd-'));
    const configs: EngineConfig[] = [];
    async function* submit() { yield { type: 'text_delta', text: 'ok' } as never; }
    const ctx = {
      cwd: tmp,
      abortSignal: new AbortController().signal,
      _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
      _engineFactory: (c: EngineConfig) => { configs.push(c); return { submit, shutdown() {} } as never; },
    } as unknown as ToolContext;
    try {
      await teamCreateTool.execute({ team_name: 'crew' }, ctx);
      await taskTool.execute({ prompt: 'write it', name: 'worker', team_name: 'crew' }, ctx);
      const first = getAgentByName('worker');
      const resumed = await taskTool.execute({ prompt: 'again', resume: first!, team_name: 'crew' }, ctx);
      assert.doesNotMatch(resumed.output, /team_name requires name/);
      assert.equal(configs.length, 2, 'the resumed run built its engine');
      const unnamed = await taskTool.execute({ prompt: 'new one', team_name: 'crew' }, ctx);
      assert.equal(unnamed.isError, true);
      assert.match(unnamed.output, /team_name requires name/);
    } finally {
      resetTeam(); resetAgentRegistry();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
