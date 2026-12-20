import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { teamCreateTool, getCurrentTeam, resetTeam, registerTeamMember, setTeamMemberActive, setMultipleMemberModes, cycleAllMemberModes, getNextPermissionMode, getTeammateStatuses, readTeamFile } from '../src/tools/team';
import { TEAM_LEAD_NAME } from '../src/tools/send-message';
import { normalizePermissionMode } from '../src/permissions';
import type { ToolContext } from '../src/types';

let tmp: string;
function ctx(): ToolContext {
  return { cwd: tmp, sessionId: 'sess-1', abortSignal: new AbortController().signal } as ToolContext;
}
function teamJson(): Record<string, unknown> {
  return JSON.parse(fs.readFileSync(path.join(tmp, '.ami', 'teams', 'sq', 'team.json'), 'utf-8'));
}
// Deterministically await the fire-and-forget file-locked persist to land on disk,
// instead of racing a fixed wall-clock sleep (which the async locked write can miss
// under CPU contention — the salvaged-state-on-disk assertions then read stale data).
describe('team roster: batch modes, cycle-all, status discovery, summary, removal', () => {
  beforeEach(() => { resetTeam(); tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'team-roster-')); });
  afterEach(() => { resetTeam(); try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ } });

  // ── Gap: setMultipleMemberModes (atomic batch, Map lookup, anyChanged) ──────
    it('setMultipleMemberModes write-if-changed: returns 0 and skips when nothing changes', async () => {
    await teamCreateTool.execute({ team_name: 'sq' }, ctx());
    registerTeamMember({ name: 'a', agentId: 'id-a', permissionMode: 'ask' });
    assert.equal(setMultipleMemberModes([{ nameOrId: 'a', mode: 'ask' }]), 0);
    // invalid modes are skipped, not fatal
    assert.equal(setMultipleMemberModes([{ nameOrId: 'a', mode: 'bogus' }]), 0);
    assert.equal(getCurrentTeam()!.members.find(m => m.name === 'a')!.permissionMode, 'ask');
  });

  it('setMultipleMemberModes is a no-op (0) without an active team', () => {
    assert.equal(setMultipleMemberModes([{ nameOrId: 'a', mode: 'ask' }]), 0);
  });

  // ── Gap: cycleAllMemberModes (reset-to-default-when-divergent) ──────────────
  it('cycleAllMemberModes resets all to default when modes diverge', async () => {
    await teamCreateTool.execute({ team_name: 'sq' }, ctx());
    registerTeamMember({ name: 'a', agentId: 'id-a', permissionMode: 'ask' });
    registerTeamMember({ name: 'b', agentId: 'id-b', permissionMode: 'plan' });
    const target = cycleAllMemberModes();
    const resetMode = normalizePermissionMode('default')!;
    assert.equal(target, resetMode);
    const team = getCurrentTeam()!;
    assert.equal(team.members.find(m => m.name === 'a')!.permissionMode, resetMode);
    assert.equal(team.members.find(m => m.name === 'b')!.permissionMode, resetMode);
  });

  it('cycleAllMemberModes advances all to the next mode when they already agree', async () => {
    await teamCreateTool.execute({ team_name: 'sq' }, ctx());
    registerTeamMember({ name: 'a', agentId: 'id-a', permissionMode: 'ask' });
    registerTeamMember({ name: 'b', agentId: 'id-b', permissionMode: 'ask' });
    const target = cycleAllMemberModes();
    assert.equal(target, getNextPermissionMode('ask'));
    const team = getCurrentTeam()!;
    assert.equal(team.members.find(m => m.name === 'a')!.permissionMode, target!);
    assert.equal(team.members.find(m => m.name === 'b')!.permissionMode, target!);
  });

  it('cycleAllMemberModes excludes the lead and returns null when there are no teammates', async () => {
    await teamCreateTool.execute({ team_name: 'sq' }, ctx());
    // only the lead is present
    assert.equal(cycleAllMemberModes(), null);
    // lead mode is never cycled
    assert.equal(getCurrentTeam()!.members.find(m => m.name === TEAM_LEAD_NAME)!.permissionMode, undefined);
  });

  it('cycleAllMemberModes is null without an active team', () => {
    assert.equal(cycleAllMemberModes(), null);
  });

  // ── Gap: getTeammateStatuses (rich status, lead-exclusion, isActive default) ─
  it('getTeammateStatuses projects non-lead members with running/idle derived from isActive', async () => {
    await teamCreateTool.execute({ team_name: 'sq' }, ctx());
    registerTeamMember({ name: 'a', agentId: 'id-a', agentType: 'coder', model: 'opus', cwd: '/work', permissionMode: 'ask' });
    registerTeamMember({ name: 'b', agentId: 'id-b' }); // isActive undefined -> defaults running
    setTeamMemberActive('a', false); // idle, stamps idleSince
    const statuses = getTeammateStatuses();
    assert.equal(statuses.length, 2); // lead excluded
    assert.ok(!statuses.some(s => s.name === TEAM_LEAD_NAME));
    const a = statuses.find(s => s.name === 'a')!;
    assert.equal(a.status, 'idle');
    assert.equal(a.agentType, 'coder');
    assert.equal(a.model, 'opus');
    assert.equal(a.cwd, '/work');
    assert.ok(typeof a.idleSince === 'string');
    const b = statuses.find(s => s.name === 'b')!;
    assert.equal(b.status, 'running'); // undefined isActive => running
    assert.equal(b.idleSince, undefined);
  });

    // ── Gap: getTeamSummary (memberCount/runningCount/idleCount, lead excluded) ──
      // ── Gap: removeTeamMember (by name OR agentId; lead protected) ──────────────
      // ── Guard regression: setTeamMemberActive write-if-changed + idleSince ──────
  it('setTeamMemberActive stamps idleSince on going idle and clears it on reactivation', async () => {
    await teamCreateTool.execute({ team_name: 'sq' }, ctx());
    registerTeamMember({ name: 'a', agentId: 'id-a' }); // isActive true
    setTeamMemberActive('a', false);
    const m = () => getCurrentTeam()!.members.find(x => x.name === 'a')!;
    assert.equal(m().isActive, false);
    assert.ok(typeof m().idleSince === 'string');
    setTeamMemberActive('a', true);
    assert.equal(m().isActive, true);
    assert.equal(m().idleSince, undefined);
  });
});
