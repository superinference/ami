import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { teamCreateTool, resetTeam, getCurrentTeam, registerTeamMember, getTeammateStatuses, readTeamFile, formatAgentId } from '../src/tools/team';
import { resetTaskState } from '../src/tools/task-tracker';
import { TEAM_LEAD_NAME } from '../src/tools/send-message';
import { __resetLoggerForTest } from '../src/logger';
import type { ToolContext } from '../src/types';

let tmp: string;
let prevDataDir: string | undefined;

function ctx(sessionId = 'sess-w70'): ToolContext {
  return { cwd: tmp, sessionId, abortSignal: new AbortController().signal } as unknown as ToolContext;
}

function teamDir(name: string): string {
  return path.join(tmp, '.ami', 'teams', name);
}

describe('U038-w70 team.ts hidden-pane roster + pane-keyed removal + subscriptions', () => {
  beforeEach(() => {
    resetTeam();
    resetTaskState();
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'team-w70-'));
    prevDataDir = process.env.SUPERINFERENCE_DATA_DIR;
    process.env.SUPERINFERENCE_DATA_DIR = path.join(tmp, '.data');
  });
  afterEach(() => {
    resetTeam();
    resetTaskState();
    if (prevDataDir === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = prevDataDir;
    __resetLoggerForTest();
    try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  // --- isHidden derivation in getTeammateStatuses (parity: hiddenPaneIds Set) ---
    // --- setMemberPaneHidden (parity: hiddenPaneIds toggle) ----------------------
    // --- removeMemberByPaneId (parity: removeMemberFromTeam by pane) -------------
    // --- removeTeamMember also scrubs a hidden pane -----------------------------
    // --- readTeamFile boundary validation of new persisted fields ---------------
  describe('readTeamFile validation of hiddenPaneIds / tmuxPaneId / subscriptions', () => {
    it('coerces a non-array hiddenPaneIds and malformed member fields to undefined', async () => {
      await teamCreateTool.execute({ team_name: 'eta' }, ctx());
      const dir = teamDir('eta');
      const raw = JSON.parse(fs.readFileSync(path.join(dir, 'team.json'), 'utf8'));
      raw.hiddenPaneIds = 'not-an-array';
      raw.members.push({
        name: 'bad', agentId: 'bad@eta', joinedAt: new Date().toISOString(),
        tmuxPaneId: 123, subscriptions: ['ok', 7],
      });
      fs.writeFileSync(path.join(dir, 'team.json'), JSON.stringify(raw));

      const team = readTeamFile(dir)!;
      assert.equal(team.hiddenPaneIds, undefined, 'bad hiddenPaneIds coerced away');
      const bad = team.members.find(m => m.name === 'bad')!;
      assert.equal(bad.tmuxPaneId, undefined, 'non-string pane id coerced away');
      assert.equal(bad.subscriptions, undefined, 'subscriptions with a non-string entry coerced away');
    });

    it('keeps a valid hiddenPaneIds array and valid member fields', async () => {
      await teamCreateTool.execute({ team_name: 'theta' }, ctx());
      const dir = teamDir('theta');
      const raw = JSON.parse(fs.readFileSync(path.join(dir, 'team.json'), 'utf8'));
      raw.hiddenPaneIds = ['p1', 'p2'];
      raw.members.push({
        name: 'good', agentId: 'good@theta', joinedAt: new Date().toISOString(),
        tmuxPaneId: 'p1', subscriptions: ['build', 'deploy'],
      });
      fs.writeFileSync(path.join(dir, 'team.json'), JSON.stringify(raw));

      const team = readTeamFile(dir)!;
      assert.deepEqual(team.hiddenPaneIds, ['p1', 'p2']);
      const good = team.members.find(m => m.name === 'good')!;
      assert.equal(good.tmuxPaneId, 'p1');
      assert.deepEqual(good.subscriptions, ['build', 'deploy']);
      // And projection: a member on a hidden pane reads isHidden true off disk.
      const status = getTeammateStatuses(team).find(s => s.name === 'good')!;
      assert.equal(status.isHidden, true);
    });
  });

  // --- E2E: subscriptions declared at team_create persist to team.json ---------
  describe('team_create subscriptions roster knob (parity: per-member subscriptions)', () => {
    it('parses, persists, and reads back per-member subscriptions', async () => {
      const res = await teamCreateTool.execute({
        team_name: 'iota',
        members: [
          { name: 'builder', subscriptions: ['build', 'ci'] },
          { name: 'noisy', subscriptions: ['', 42, 'deploy'] }, // only 'deploy' survives
          { name: 'bare' }, // no subscriptions => undefined
        ],
      }, ctx());
      assert.equal(res.isError, undefined);

      // In-memory.
      const mem = getCurrentTeam()!;
      assert.deepEqual(mem.members.find(m => m.name === 'builder')!.subscriptions, ['build', 'ci']);
      assert.deepEqual(mem.members.find(m => m.name === 'noisy')!.subscriptions, ['deploy']);
      assert.equal(mem.members.find(m => m.name === 'bare')!.subscriptions, undefined);

      // Round-trips through disk.
      const onDisk = readTeamFile(teamDir('iota'))!;
      assert.deepEqual(onDisk.members.find(m => m.name === 'builder')!.subscriptions, ['build', 'ci']);
      assert.deepEqual(onDisk.members.find(m => m.name === 'noisy')!.subscriptions, ['deploy']);
    });
  });
});
