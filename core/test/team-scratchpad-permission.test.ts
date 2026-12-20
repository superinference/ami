import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { PermissionManager } from '../src/permissions';
import { teamScratchpadRules, type TeamFile } from '../src/tools/team';

// The team scratchpad is promised prompt-free to teammates, but `.ami/` is a sensitive folder, and a permission card for
// `file_edit: .ami/teams/<team>/memory/<note>.md` appeared under --yolo (recorder, ui#88). The existing tests only
// checked the rule's SHAPE; this one asks a real PermissionManager.
describe('a teammate writing to its team scratchpad is not asked', () => {
  let cwd: string; let prev: string;
  const team: TeamFile = { name: 'crew', leadAgentId: 'team-lead@crew', members: [], createdAt: 'now' };
  before(() => { prev = process.cwd(); cwd = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-scratch-perm-'))); fs.mkdirSync(path.join(cwd, '.ami', 'teams', 'crew', 'memory'), { recursive: true }); process.chdir(cwd); });
  after(() => { process.chdir(prev); fs.rmSync(cwd, { recursive: true, force: true }); });

  const note = () => path.join(cwd, '.ami', 'teams', 'crew', 'memory', 'notes.md');
  const manager = (mode: 'auto-allow' | 'ask' | 'bypassPermissions') => new PermissionManager(mode, teamScratchpadRules(cwd, team));

  for (const mode of ['auto-allow', 'ask'] as const) {
    it(`file_edit on an absolute scratchpad path is allowed in ${mode} mode`, async () => {
      assert.equal(await manager(mode).check('file_edit', { file_path: note() }), 'allow');
    });
    it(`the same path written relative to the project is allowed in ${mode} mode`, async () => {
      assert.equal(await manager(mode).check('file_edit', { file_path: '.ami/teams/crew/memory/notes.md' }), 'allow');
    });
  }

  it('the grant stays inside the scratchpad: the team file next to it still asks', async () => {
    assert.notEqual(await manager('auto-allow').check('file_edit', { file_path: path.join(cwd, '.ami', 'teams', 'crew', 'team.json') }), 'allow');
  });
  it('and so does any other .ami file', async () => {
    assert.notEqual(await manager('auto-allow').check('file_edit', { file_path: path.join(cwd, '.ami', 'permissions.json') }), 'allow');
  });
});
