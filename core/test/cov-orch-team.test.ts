import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { _teamHooks, getCurrentTeam, registerTeamMemberInto, resetTeam, teamCreateTool } from '../src/tools/team';
import type { TeamFile } from '../src/tools/team';
import type { ToolContext } from '../src/types';

let tmp = '';
beforeEach(() => { resetTeam(); tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch-team-'))); });
afterEach(() => {
  resetTeam();
  try { fs.chmodSync(path.join(tmp, '.ami', 'teams', 'ro', 'team.json'), 0o644); } catch { /* not created */ }
  fs.rmSync(tmp, { recursive: true, force: true });
});

describe('team_create — failed write whose rollback also fails', () => {
  it('still reports the original write error and commits no team', async () => {
    const orig = { ..._teamHooks };
    _teamHooks.writeFileSync = (() => { throw new Error('EACCES: read-only'); }) as typeof fs.writeFileSync;
    _teamHooks.existsSync = (() => true) as typeof fs.existsSync;
    _teamHooks.rmSync = (() => { throw new Error('EBUSY: rollback'); }) as typeof fs.rmSync;
    try {
      const r = await teamCreateTool.execute(
        { team_name: 'stuck' },
        { cwd: tmp, sessionId: 's', abortSignal: new AbortController().signal } as ToolContext,
      );
      assert.equal(r.isError, true);
      assert.match(r.output, /failed to create team "stuck": EACCES: read-only/);
      assert.equal(getCurrentTeam(), null);
    } finally {
      Object.assign(_teamHooks, orig);
    }
  });
});

describe('registerTeamMemberInto — unwritable team file', () => {
  it('swallows the write failure on both the locked and the unlocked attempt', () => {
    const dir = path.join(tmp, '.ami', 'teams', 'ro');
    fs.mkdirSync(dir, { recursive: true });
    const team = {
      name: 'ro', createdAt: new Date(0).toISOString(), leadAgentId: 'team-lead@ro', leadSessionId: 's', members: [],
    } as unknown as TeamFile;
    const file = path.join(dir, 'team.json');
    fs.writeFileSync(file, JSON.stringify(team));
    fs.chmodSync(file, 0o444);
    assert.equal(registerTeamMemberInto(tmp, 'ro', { name: 'w', agentId: 'w@ro' } as never), true);
    const saved = JSON.parse(fs.readFileSync(file, 'utf8')) as TeamFile;
    assert.deepEqual(saved.members, []);
  });
});
