import { test, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  teamCreateTool, teamDeleteTool, resetTeam, registerTeamMember, setTeamMemberActive,
  getCurrentTeamDir, clearTeammateColors,
} from '../src/tools/team.ts';
import { resetTaskState } from '../src/tools/task-tracker.ts';
import type { ToolContext } from '../src/types.ts';

let tmp: string;
const ctx = (): ToolContext => ({ cwd: tmp, sessionId: 'sz-team', abortSignal: new AbortController().signal } as ToolContext);

beforeEach(() => { resetTeam(); clearTeammateColors(); resetTaskState(); tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'sz-team-')); });
afterEach(() => { resetTeam(); resetTaskState(); fs.rmSync(tmp, { recursive: true, force: true }); });

test('team_delete is not undone by a team-file write still waiting on the lock', async () => {
  const created = await teamCreateTool.execute({ team_name: 'race' }, ctx());
  assert.ok(!created.isError, created.output);
  const dir = getCurrentTeamDir()!;
  registerTeamMember({ name: 'a', agentId: 'a@race' } as never);
  registerTeamMember({ name: 'b', agentId: 'b@race' } as never);
  // Back-to-back persists: the second contends for the lock and lands later.
  setTeamMemberActive('a', false);
  setTeamMemberActive('b', false);
  const del = await teamDeleteTool.execute({}, ctx());
  assert.ok(!del.isError, del.output);
  await new Promise((r) => setTimeout(r, 1500));
  assert.equal(fs.existsSync(dir), false, 'team dir was recreated after team_delete');
});

import { registerTeamMemberInto, setSelfIdentity, getSelfIdentity, cycleAllMemberModes, getCurrentTeam } from '../src/tools/team.ts';
import { loadTeamFromDisk } from '../src/tools/team-read-team-file.ts';

test('registerTeamMemberInto updates an existing on-disk member and keeps its color', async () => {
  await teamCreateTool.execute({ team_name: 'disk' }, ctx());
  resetTeam();
  assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 'w', agentId: 'w@disk' } as never), true);
  const color = loadTeamFromDisk(tmp, 'disk')!.team.members.find((m) => m.name === 'w')!.color;
  assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 'w', agentId: 'w@disk', isActive: false } as never), true);
  const w = loadTeamFromDisk(tmp, 'disk')!.team.members.filter((m) => m.name === 'w');
  assert.equal(w.length, 1);
  assert.equal(w[0].color, color);
  assert.equal(w[0].isActive, false);
  assert.equal(registerTeamMemberInto(tmp, 'nope', { name: 'w', agentId: 'w@nope' } as never), false);
});

test('setSelfIdentity with no active team keeps the previously bound team name', () => {
  setSelfIdentity('x@t', 'x');
  setSelfIdentity('y@t', 'y');
  assert.equal(getSelfIdentity().agentName, 'y');
});

test('setTeamMemberActive is a no-op for an unchanged flag or unknown member', async () => {
  await teamCreateTool.execute({ team_name: 'flags' }, ctx());
  registerTeamMember({ name: 'm', agentId: 'm@flags' } as never);
  setTeamMemberActive('m', true);
  setTeamMemberActive('ghost', false);
  assert.equal(getCurrentTeam()!.members.find((x) => x.name === 'm')!.isActive, true);
  assert.ok(cycleAllMemberModes());
});

import { mock } from 'node:test';
import { _teamHooks, cleanupSessionTeams, restoreTeam } from '../src/tools/team.ts';

test('team_delete reports removed worktrees (stubbed git) and pluralizes', async () => {
  await teamCreateTool.execute({ team_name: 'wt' }, ctx());
  registerTeamMember({ name: 'a', agentId: 'a@wt', worktreePath: path.join(tmp, 'wa'), isActive: false } as never);
  registerTeamMember({ name: 'b', agentId: 'b@wt', worktreePath: path.join(tmp, 'wb'), isActive: false } as never);
  const exec = mock.method(_teamHooks, 'exec', () => '');
  try {
    const r = await teamDeleteTool.execute({}, ctx());
    assert.match(r.output, /and 2 worktrees cleaned up/);
  } finally { exec.mock.restore(); }
});

test('cleanupSessionTeams tears down worktrees and survives an rm failure', async () => {
  await teamCreateTool.execute({ team_name: 'orph' }, ctx());
  registerTeamMember({ name: 'a', agentId: 'a@orph', worktreePath: path.join(tmp, 'wa') } as never);
  await new Promise((r) => setTimeout(r, 100));
  const exec = mock.method(_teamHooks, 'exec', () => '');
  const rm = mock.method(_teamHooks, 'rmSync', () => { throw new Error('EBUSY'); });
  try {
    assert.deepEqual(cleanupSessionTeams(tmp), []);
    assert.equal(exec.mock.callCount() >= 1, true);
  } finally { exec.mock.restore(); rm.mock.restore(); }
});

test('a team restored without a dir is not persisted and deletes via the teams root', async () => {
  restoreTeam({ name: 'nodir', members: [], leadAgentId: 'team-lead@nodir' } as never, '');
  registerTeamMember({ name: 'm', agentId: 'm@nodir', isActive: false } as never);
  const r = await teamDeleteTool.execute({}, ctx());
  assert.ok(!r.isError, r.output);
  assert.match(r.output, /nodir/);
});
