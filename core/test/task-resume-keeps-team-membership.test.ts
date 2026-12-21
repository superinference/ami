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
import type { ToolContext, EngineConfig, PermissionRule } from '../src/types';

let dataDir: string;
before(() => { dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-resume-team-')); process.env.SUPERINFERENCE_DATA_DIR = dataDir; });
after(() => { delete process.env.SUPERINFERENCE_DATA_DIR; fs.rmSync(dataDir, { recursive: true, force: true }); });

describe('task: resuming a teammate', () => {
  it('keeps its name, so it is still granted the team scratchpad', async () => {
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
      await taskTool.execute({ prompt: 'now add more', resume: first!.taskId ?? (first as unknown as string) }, ctx);
      assert.equal(configs.length, 2, 'the resumed run built its own engine');
      const scratchpad = (cfg: EngineConfig): PermissionRule[] =>
        (cfg.permissionRules ?? []).filter((r) => r.tool === '*' && r.action === 'allow' && /\.ami\/teams\/crew\/memory\/\*\*$/.test(r.pattern ?? ''));
      assert.ok(scratchpad(configs[0]!).length > 0, 'the first run has the scratchpad grant');
      assert.ok(scratchpad(configs[1]!).length > 0, 'the resumed run has it too');
      const pm = new PermissionManager('auto-allow', configs[1]!.permissionRules as PermissionRule[]);
      const note = path.join(tmp, '.ami/teams/crew/memory/notes.md');
      const verdict = pm.check('file_edit', { file_path: note });
      assert.notEqual(verdict.action, 'ask', 'a write to the team notes does not prompt');
    } finally {
      resetTeam(); resetAgentRegistry();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
