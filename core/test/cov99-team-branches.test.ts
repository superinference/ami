import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { restoreTeam, resetTeam, getCurrentTeam, setTeamMemberActive, cycleAllMemberModes, registerTeamMemberInto } from '../src/tools/team';

let root = '';
let teamDir = '';
let savedHome: string | undefined;
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-team-br-'));
  savedHome = process.env.HOME;
  process.env.HOME = root;
  teamDir = path.join(root, '.ami', 'teams', 'alpha');
  fs.mkdirSync(teamDir, { recursive: true });
  resetTeam();
});
afterEach(() => {
  resetTeam();
  if (savedHome === undefined) delete process.env.HOME; else process.env.HOME = savedHome;
  fs.rmSync(root, { recursive: true, force: true });
});

const member = (name: string, extra: Record<string, unknown> = {}) => ({ name, agentId: `id-${name}`, joinedAt: new Date().toISOString(), ...extra });
const establish = (extra: Record<string, unknown> = {}) => restoreTeam({
  name: 'alpha', leadAgentId: 'id-team-lead', createdAt: new Date().toISOString(),
  members: [member('team-lead'), member('w1', { tmuxPaneId: '%1' }), member('w2', { tmuxPaneId: '%2' })], ...extra,
} as never, teamDir);

describe('joining a team stored on disk', () => {
  it('updates an existing member in place', async () => {
    const teamFile = path.join(teamDir, 'team.json');
    fs.writeFileSync(teamFile, JSON.stringify({ name: 'alpha', leadAgentId: 'l', createdAt: 'x', members: [member('w1', { color: 'teal' })] }));
    assert.equal(registerTeamMemberInto(root, 'alpha', { name: 'w1', agentId: 'id-w1' } as never), true);
    const read = () => JSON.parse(fs.readFileSync(teamFile, 'utf-8')).members as Array<Record<string, unknown>>;
    // The write happens under an asynchronous file lock.
    while (read()[0].isActive !== true) await new Promise<void>((r) => setImmediate(r));
    assert.deepEqual([read().length, read()[0].color], [1, 'teal']);
    assert.equal(registerTeamMemberInto(root, 'missing', { name: 'x', agentId: 'y' } as never), false);
  });
});
