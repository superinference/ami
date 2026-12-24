/**
 * Registering members into an on-disk team (not the current one) loses no update.
 *
 * registerTeamMemberInto read team.json, changed it, and wrote it later under an async
 * lock. A second call made before that write landed read the old file and overwrote the
 * first change, so two teammates spawned at once into the same team left one of them
 * missing from the roster (CI saw it as a flaky test). The read, change and write now
 * happen together under the lock. Red: the first member's change is lost.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { resetTeam, registerTeamMemberInto } from '../src/tools/team';
import type { TeamFile } from '../src/tools/team';

let tmp = '';
beforeEach(() => { resetTeam(); tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'team-into-'))); });
afterEach(() => { resetTeam(); fs.rmSync(tmp, { recursive: true, force: true }); });

describe('registerTeamMemberInto', () => {
  it('back-to-back registrations both reach team.json, with no wait between or after', () => {
    const dir = path.join(tmp, '.ami', 'teams', 'disk');
    fs.mkdirSync(dir, { recursive: true });
    const team: TeamFile = {
      name: 'disk', createdAt: new Date(0).toISOString(), leadAgentId: 'team-lead@disk', leadSessionId: 's',
      members: [{ name: 'q', agentId: 'q@disk' } as never],
    } as TeamFile;
    fs.writeFileSync(path.join(dir, 'team.json'), JSON.stringify(team));
    assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 'q', agentId: 'q@disk', color: 'pink' } as never), true);
    assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 'r', agentId: 'r@disk' } as never), true);
    assert.equal(registerTeamMemberInto(tmp, 'disk', { name: 's', agentId: 's@disk' } as never), true);
    const saved = JSON.parse(fs.readFileSync(path.join(dir, 'team.json'), 'utf8')) as TeamFile;
    assert.deepEqual(saved.members.map((m) => m.name), ['q', 'r', 's']);
    assert.equal(saved.members[0]!.color, 'pink');
  });

  it('an unknown team is refused', () => {
    assert.equal(registerTeamMemberInto(tmp, 'absent', { name: 'r', agentId: 'r' } as never), false);
  });
});
