import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { PermissionManager } from '../src/permissions';
import { teamScratchpadRules, teamCreateTool, teamDeleteTool, resetTeam, type TeamFile } from '../src/tools/team';
import { resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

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
  it('a grant added after the session started counts: the lead gets its scratchpad when it creates the team', async () => {
    // The lead's PermissionManager exists before any team does; team_create grants it the scratchpad afterwards.
    const lead = new PermissionManager('auto-allow');
    assert.notEqual(await lead.check('file_edit', { file_path: note() }), 'allow', 'no team yet: .ami/ is protected');
    const grant = teamScratchpadRules(cwd, team);
    for (const r of grant) lead.addRule(r);
    assert.equal(await lead.check('file_edit', { file_path: note() }), 'allow');
    assert.equal(await lead.check('file_edit', { file_path: '.ami/teams/crew/memory/CONTRACT.md' }), 'allow');
    lead.removeRule((r) => grant.includes(r));
    assert.notEqual(await lead.check('file_edit', { file_path: note() }), 'allow', 'the grant ends with the team');
  });

  it('and so does any other .ami file', async () => {
    assert.notEqual(await manager('auto-allow').check('file_edit', { file_path: path.join(cwd, '.ami', 'permissions.json') }), 'allow');
  });
});

// The lead that creates the team is told the scratchpad needs no permission prompt, like the agents it spawns, but only
// the agents were granted it: under --yolo the lead's own file_edit of CONTRACT.md there stopped for a confirmation with
// a countdown (twice in one recorded team demo, which then ran out of time).
describe('the lead that creates a team is granted its scratchpad, until the team is deleted', () => {
  let cwd: string; let prev: string;
  before(() => { prev = process.cwd(); cwd = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-scratch-lead-'))); process.chdir(cwd); resetTeam(); resetAgentRegistry(); });
  after(() => { resetTeam(); resetAgentRegistry(); process.chdir(prev); fs.rmSync(cwd, { recursive: true, force: true }); });

  it('team_create hands the calling engine the scratchpad grant; team_delete takes it back', async () => {
    const grants: ReturnType<typeof teamScratchpadRules>[] = [];
    const ctx = { cwd, abortSignal: new AbortController().signal, _engineSetTeamScratchpadRules: (rules: ReturnType<typeof teamScratchpadRules>) => { grants.push(rules); } } as unknown as ToolContext;
    const created = await teamCreateTool.execute({ team_name: 'crew' }, ctx);
    assert.ok(!created.isError, created.output);
    assert.equal(grants.length, 1, 'granted once, on create');
    const lead = new PermissionManager('auto-allow');
    for (const r of grants[0]) lead.addRule(r);
    assert.equal(await lead.check('file_edit', { file_path: '.ami/teams/crew/memory/CONTRACT.md' }), 'allow');
    assert.notEqual(await lead.check('file_edit', { file_path: '.ami/teams/crew/team.json' }), 'allow', 'only the scratchpad');

    const deleted = await teamDeleteTool.execute({}, ctx);
    assert.ok(!deleted.isError, deleted.output);
    assert.deepEqual(grants[1], [], 'deleting the team clears the grant');
  });
});
