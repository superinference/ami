import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  resetTeam, restoreTeam, setSelfIdentity, clearSelfIdentity, getSelfAgentId, getSelfAgentName, getSelfTeamName,
  getSelfColor, getSelfPlanModeRequired, getSelfParentSessionId, isTeammate, isTaskListVisibleForSelf,
  getSelfRole, registerTeamMember, registerTeamMemberInto, cycleAllMemberModes, getTeammateStatuses,
  teamScratchpadRules, getCurrentTeam,
} from '../src/tools/team';
import type { TeamFile } from '../src/tools/team';

const ENV = ['AMI_TEAMMATE_AGENT_ID', 'CLAUDE_CODE_AGENT_ID', 'AMI_TEAMMATE_AGENT_NAME', 'AMI_TEAMMATE_TEAM_NAME',
  'AMI_TEAMMATE_COLOR', 'AMI_TEAMMATE_PLAN_MODE_REQUIRED', 'CLAUDE_CODE_PARENT_SESSION_ID'];
let saved: Record<string, string | undefined> = {};
let tmp = '';
beforeEach(() => {
  saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]));
  for (const k of ENV) delete process.env[k];
  resetTeam();
  tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'teamid-')));
});
afterEach(() => {
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  resetTeam();
  fs.rmSync(tmp, { recursive: true, force: true });
});

const team = (o: Partial<TeamFile> = {}): TeamFile => ({
  name: 'crew', leadAgentId: 'main@crew', leadSessionId: 'sess-1', createdAt: 'now', members: [], ...o,
} as TeamFile);

describe('self identity fallbacks', () => {
  it('reads env identity when no dynamic context is bound', () => {
    process.env.CLAUDE_CODE_AGENT_ID = 'cc@x';
    process.env.AMI_TEAMMATE_AGENT_NAME = 'bob';
    process.env.AMI_TEAMMATE_TEAM_NAME = 'envteam';
    process.env.AMI_TEAMMATE_COLOR = 'blue';
    process.env.AMI_TEAMMATE_PLAN_MODE_REQUIRED = 'true';
    process.env.CLAUDE_CODE_PARENT_SESSION_ID = 'ps';
    assert.equal(getSelfAgentId(), 'cc@x');
    assert.equal(getSelfAgentName(), 'bob');
    assert.equal(getSelfTeamName(), 'envteam');
    assert.equal(getSelfColor(), 'blue');
    assert.equal(getSelfPlanModeRequired(), true);
    assert.equal(getSelfParentSessionId(), 'ps');
    assert.equal(isTeammate(), true);
    assert.equal(getSelfRole(), 'teammate');
    assert.equal(isTaskListVisibleForSelf(), false);
  });

  it('falls back to the current team and defaults', () => {
    restoreTeam(team(), tmp);
    assert.equal(getSelfAgentId(), undefined);
    assert.equal(getSelfTeamName(), 'crew');
    assert.equal(getSelfColor(), undefined);
    assert.equal(getSelfPlanModeRequired(), false);
    assert.equal(getSelfParentSessionId(), 'sess-1');
    assert.equal(isTeammate(), false);
    assert.equal(isTaskListVisibleForSelf(), true);
  });

  it('dynamic context wins and keeps prior team name / plan flag', () => {
    setSelfIdentity('a@t', 'a');
    assert.equal(getSelfTeamName(), undefined);
    restoreTeam(team(), tmp);
    setSelfIdentity('b@crew', 'b');
    clearSelfIdentity();
    setSelfIdentity('c@crew', 'c');
    assert.equal(getSelfAgentId(), 'c@crew');
    assert.equal(getSelfAgentName(), 'c');
    assert.equal(getSelfTeamName(), 'crew');
    assert.equal(getSelfPlanModeRequired(), false);
    assert.equal(isTeammate(), true);
    setSelfIdentity('main@crew', 'main');
    assert.equal(isTeammate(), false);
  });

  it('a teammate with no team name is not a teammate', () => {
    process.env.AMI_TEAMMATE_AGENT_ID = 'x@y';
    assert.equal(isTeammate(), false);
  });
});

describe('member registration branches', () => {
  it('registerTeamMember with no team is a no-op; updates keep existing color', () => {
    registerTeamMember({ name: 'n', agentId: 'n@crew' } as never);
    assert.equal(getCurrentTeam(), null);
    restoreTeam(team({ members: [{ name: 'n', agentId: 'n@crew', color: 'red', joinedAt: 'j', isActive: true } as never] }), tmp);
    registerTeamMember({ name: 'n', agentId: 'n@crew', color: 'green' } as never);
    assert.equal(getCurrentTeam()!.members[0]!.color, 'red');
    registerTeamMember({ name: 'm', agentId: '', color: 'cyan', joinedAt: 'given', isActive: false } as never);
    const m = getCurrentTeam()!.members[1]!;
    assert.equal(m.color, 'cyan');
    assert.equal(m.isActive, false);
  });

  it('registerTeamMemberInto updates an on-disk team', async () => {
    const dir = path.join(tmp, '.ami', 'teams', 'disk');
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, 'team.json'), JSON.stringify(team({ name: 'disk', members: [{ name: 'q', agentId: 'q@disk' } as never] })));
    assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 'q', agentId: 'q@disk', color: 'pink' } as never), true);
    assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 'r', agentId: 'r@disk', isActive: false } as never), true);
    assert.equal(registerTeamMemberInto(tmp, 'absent', { name: 'r', agentId: 'r' } as never), false);
    await new Promise((r) => setTimeout(r, 50));
    const saved2 = JSON.parse(fs.readFileSync(path.join(dir, 'team.json'), 'utf8')) as TeamFile;
    assert.deepEqual(saved2.members.map((m) => m.name), ['q', 'r']);
    assert.equal(saved2.members[0]!.color, 'pink');
  });
});

describe('mode cycling and statuses', () => {
  it('cycleAllMemberModes resets mixed modes and advances uniform ones', () => {
    assert.equal(cycleAllMemberModes(), null);
    restoreTeam(team({ members: [{ name: 'main', agentId: 'main@crew' } as never] }), tmp);
    assert.equal(cycleAllMemberModes(), null);
    restoreTeam(team({ members: [
      { name: 'a', agentId: 'a@crew', permissionMode: 'plan' } as never,
      { name: 'b', agentId: 'b@crew' } as never,
    ] }), tmp);
    const reset = cycleAllMemberModes();
    assert.ok(reset);
    const next = cycleAllMemberModes();
    assert.notEqual(next, reset);
  });
  it('getTeammateStatuses with no team', () => {
    assert.deepEqual(getTeammateStatuses(null), []);
  });
  it('teamScratchpadRules for a team outside cwd has no relative rule', () => {
    const rules = teamScratchpadRules('/', team());
    assert.equal(rules.length, 2);
    const outside = teamScratchpadRules(path.join(tmp, 'a', 'b'), team());
    assert.ok(outside.length >= 1);
  });
});
