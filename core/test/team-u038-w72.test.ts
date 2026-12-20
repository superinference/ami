import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { teamCreateTool, resetTeam, getCurrentTeam, resetDynamicTeamContext, getSelfRole, getSelfIdentity, isLeader, isTeammate, TEAM_ROLES } from '../src/tools/team';
import { resetTaskState } from '../src/tools/task-tracker';
import type { ToolContext } from '../src/types';

let tmp: string;
let prevDataDir: string | undefined;

function ctx(sessionId = 'sess-w72'): ToolContext {
  return { cwd: tmp, sessionId, abortSignal: new AbortController().signal } as unknown as ToolContext;
}

describe('U038-w72 team.ts leader/teammate role distinction', () => {
  beforeEach(() => {
    resetTeam();
    resetTaskState();
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'team-w72-'));
    prevDataDir = process.env.SUPERINFERENCE_DATA_DIR;
    process.env.SUPERINFERENCE_DATA_DIR = path.join(tmp, '.data');
  });
  afterEach(() => {
    resetTeam();
    resetTaskState();
    resetDynamicTeamContext();
    if (prevDataDir === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = prevDataDir;
    try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  describe('TEAM_ROLES enum', () => {
    it('is exactly the two team roles, lead then teammate', () => {
      assert.deepEqual([...TEAM_ROLES], ['lead', 'teammate']);
    });
  });

  describe('getSelfRole()', () => {
    it("is 'none' for a standalone session with no team lineage", () => {
      assert.equal(getCurrentTeam(), null);
      assert.equal(getSelfRole(), 'none');
    });

    it("is 'lead' for the session that created the team", async () => {
      const res = await teamCreateTool.execute({ team_name: 'alpha' }, ctx());
      assert.equal(res.isError, undefined);
      assert.equal(isLeader(), true);
      assert.equal(getSelfRole(), 'lead');
    });

          });

    describe('role-aware team_create wording', () => {
    it('surfaces the resolved lead role in the create result', async () => {
      const res = await teamCreateTool.execute({ team_name: 'delta' }, ctx());
      assert.equal(res.isError, undefined);
      assert.match(res.output, /You are the team lead/);
    });
  });
});
