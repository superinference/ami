import { test, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  teamCreateTool, resetTeam, registerTeamMember, registerTeamMemberInto, getCurrentTeam,
  clearTeammateColors, cycleAllMemberModes, cleanupSessionTeams, registerTeamForSessionCleanup, _teamHooks, restoreTeam,
} from '../src/tools/team.ts';
import { resetTaskState } from '../src/tools/task-tracker.ts';
import type { ToolContext } from '../src/types.ts';

let tmp: string;
let savedHome: string | undefined;
const ctx = (): ToolContext => ({ cwd: tmp, sessionId: 'sw2-team', abortSignal: new AbortController().signal } as ToolContext);

beforeEach(() => {
  resetTeam(); clearTeammateColors(); resetTaskState();
  tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'sw2-team-'));
  savedHome = process.env.HOME; process.env.HOME = tmp;
});
afterEach(async () => {
  await new Promise((r) => setTimeout(r, 150));
  resetTeam(); resetTaskState();
  if (savedHome === undefined) delete process.env.HOME; else process.env.HOME = savedHome;
  fs.rmSync(tmp, { recursive: true, force: true });
});

test('team_create reports a non-Error write failure by its string form', async () => {
  const mk = mock.method(_teamHooks, 'mkdirSync', () => { throw 'disk says no'; });
  try {
    const r = await teamCreateTool.execute!({ team_name: 'strfail' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /failed to create team "strfail": disk says no/);
    assert.equal(getCurrentTeam(), null);
  } finally { mk.mock.restore(); }
});

test('cleanupSessionTeams survives a non-Error rm failure', () => {
  registerTeamForSessionCleanup('ghostteam');
  const ex = mock.method(_teamHooks, 'existsSync', () => true);
  const rm = mock.method(_teamHooks, 'rmSync', () => { throw 42; });
  try {
    assert.deepEqual(cleanupSessionTeams(tmp), []);
    assert.equal(rm.mock.callCount(), 1);
  } finally { ex.mock.restore(); rm.mock.restore(); }
});

test('re-registering an uncolored member with an empty agent id colors it from the stored id', async () => {
  const r = await teamCreateTool.execute!({ team_name: 'col' }, ctx());
  assert.ok(!r.isError, r.output);
  const team = getCurrentTeam()!;
  team.members.push({ name: 'w', agentId: 'w@col', joinedAt: 'x', isActive: false } as never);
  registerTeamMember({ name: 'w', agentId: '' } as never);
  const w = getCurrentTeam()!.members.find((m) => m.name === 'w')!;
  assert.ok(w.color, 'a palette color was assigned');
  assert.equal(w.isActive, true);
});

test('joining a team on disk: an uncolored member with an empty agent id gets a color', async () => {
  const dir = path.join(tmp, '.ami', 'teams', 'disk');
  fs.mkdirSync(dir, { recursive: true });
  const file = path.join(dir, 'team.json');
  fs.writeFileSync(file, JSON.stringify({ name: 'disk', leadAgentId: 'l', createdAt: 'x', members: [{ name: 'w', agentId: 'w@disk', joinedAt: 'x' }] }));
  restoreTeam({ name: 'other', leadAgentId: 'l', createdAt: 'x', members: [] } as never, '');
  assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 'w', agentId: '' } as never), true);
  const read = () => JSON.parse(fs.readFileSync(file, 'utf-8')).members[0] as Record<string, unknown>;
  while (read().isActive !== true) await new Promise<void>((r) => setImmediate(r));
  assert.ok(read().color);
});

test('cycling teammates whose stored modes are all unknown advances from the default', () => {
  restoreTeam({
    name: 'modes', leadAgentId: 'l', createdAt: 'x',
    members: [{ name: 'a', agentId: 'a', joinedAt: 'x', permissionMode: 'bogus-1' }, { name: 'b', agentId: 'b', joinedAt: 'x', permissionMode: 'bogus-2' }],
  } as never, '');
  const target = cycleAllMemberModes();
  assert.ok(target);
  assert.ok(getCurrentTeam()!.members.every((m) => m.permissionMode === target));
});
