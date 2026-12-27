import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  getTeamFilePath, readTeamFile, findTeamMemberByName, loadTeamFromDisk, parseDeclaredMembers,
  parseTeamAllowedPaths, getNextPermissionMode,
} from '../src/tools/team-read-team-file';
import { PERMISSION_MODES } from '../src/permission-modes';

const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'teamfile-')));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));
const teamDir = (cwd: string, name: string) => path.join(cwd, '.ami', 'teams', name);
const write = (dir: string, body: string) => { fs.mkdirSync(dir, { recursive: true }); fs.writeFileSync(path.join(dir, 'team.json'), body); };

describe('readTeamFile', () => {
  it('degrades to null for missing, unreadable, corrupt, non-object and wrong-shape files', () => {
    assert.equal(readTeamFile(path.join(tmp, 'missing')), null);
    const isDir = path.join(tmp, 'isdir'); fs.mkdirSync(path.join(isDir, 'team.json'), { recursive: true });
    assert.equal(readTeamFile(isDir), null);
    const corrupt = path.join(tmp, 'corrupt'); write(corrupt, '{x');
    assert.equal(readTeamFile(corrupt), null);
    const nul = path.join(tmp, 'nul'); write(nul, 'null');
    assert.equal(readTeamFile(nul), null);
    const num = path.join(tmp, 'num'); write(num, '5');
    assert.equal(readTeamFile(num), null);
    const shape = path.join(tmp, 'shape'); write(shape, '{"name":"t"}');
    assert.equal(readTeamFile(shape), null);
  });

  it('scrubs invalid member and team fields', () => {
    const d = path.join(tmp, 'ok');
    write(d, JSON.stringify({
      name: 't', leadAgentId: 'l', hiddenPaneIds: [1],
      members: [
        null,
        { name: 'a', permissionMode: 'bogus', backendType: 'x', tmuxPaneId: '', subscriptions: [1] },
        { name: 'b', permissionMode: 'ask', backendType: 'tmux', tmuxPaneId: '%1', subscriptions: ['s'] },
        { name: 'c', tmuxPaneId: 5, subscriptions: 'no' },
      ],
    }));
    const t = readTeamFile(d)!;
    const [, a, b, c] = t.members as unknown as Array<Record<string, unknown>>;
    assert.equal(a!.permissionMode, undefined);
    assert.equal(a!.backendType, undefined);
    assert.equal(a!.tmuxPaneId, undefined);
    assert.equal(a!.subscriptions, undefined);
    assert.equal(b!.permissionMode, 'ask');
    assert.equal(b!.tmuxPaneId, '%1');
    assert.deepEqual(b!.subscriptions, ['s']);
    assert.equal(c!.tmuxPaneId, undefined);
    assert.equal(c!.subscriptions, undefined);
    assert.equal(t.hiddenPaneIds, undefined);
    const e = path.join(tmp, 'ok2');
    write(e, JSON.stringify({ name: 't', leadAgentId: 'l', members: [], hiddenPaneIds: ['p'] }));
    assert.deepEqual(readTeamFile(e)!.hiddenPaneIds, ['p']);
    const f = path.join(tmp, 'ok3');
    write(f, JSON.stringify({ name: 't', leadAgentId: 'l', members: [], hiddenPaneIds: 'p' }));
    assert.equal(readTeamFile(f)!.hiddenPaneIds, undefined);
  });
});

describe('team lookup on disk', () => {
  it('getTeamFilePath / loadTeamFromDisk / findTeamMemberByName', () => {
    assert.equal(getTeamFilePath(tmp, '...'), null);
    assert.equal(getTeamFilePath(tmp, 'alpha'), path.join(teamDir(tmp, 'alpha'), 'team.json'));
    assert.equal(loadTeamFromDisk(tmp, '...'), null);
    assert.equal(loadTeamFromDisk(tmp, 'absent'), null);
    write(teamDir(tmp, 'alpha'), JSON.stringify({ name: 'alpha', leadAgentId: 'l', members: [{ name: 'x' }] }));
    const loaded = loadTeamFromDisk(tmp, 'alpha')!;
    assert.equal(loaded.dir, teamDir(tmp, 'alpha'));
    assert.equal(findTeamMemberByName(loaded.team, 'x')!.name, 'x');
    assert.equal(findTeamMemberByName(loaded.team, 'y'), null);
  });
});

describe('parseDeclaredMembers', () => {
  it('handles empty and non-array input', () => {
    assert.deepEqual(parseDeclaredMembers(undefined), { members: [] });
    assert.deepEqual(parseDeclaredMembers(null), { members: [] });
    assert.match(parseDeclaredMembers('x').error!, /must be an array/);
  });
  it('parses names and objects, skipping duplicates, the lead and empties', () => {
    const r = parseDeclaredMembers([
      'alice', 'alice', 'main', 5, {}, { name: '' },
      { name: 'bob', agent_type: 'coder', model: 'm', permission_mode: 'plan', color: 'red', subscriptions: ['a', '', 1] },
      { name: 'carl', agent_type: 1, model: 2, permission_mode: 3, subscriptions: [''] },
    ]);
    assert.equal(r.error, undefined);
    assert.deepEqual(r.members.map((m) => m.name), ['alice', 'bob', 'carl']);
    assert.deepEqual(r.members[1], { name: 'bob', agentType: 'coder', model: 'm', permissionMode: 'plan', color: 'red', subscriptions: ['a'] });
    assert.deepEqual(r.members[2], { name: 'carl', agentType: undefined, model: undefined, permissionMode: undefined, color: undefined, subscriptions: undefined });
  });
  it('rejects an invalid permission_mode', () => {
    assert.match(parseDeclaredMembers([{ name: 'z', permission_mode: 'nope' }]).error!, /invalid permission_mode/);
  });
});

describe('parseTeamAllowedPaths', () => {
  it('parses strings and objects', () => {
    assert.deepEqual(parseTeamAllowedPaths(undefined), {});
    assert.deepEqual(parseTeamAllowedPaths(null), {});
    assert.match(parseTeamAllowedPaths('x').error!, /must be an array/);
    assert.deepEqual(parseTeamAllowedPaths([]), { paths: undefined });
    assert.deepEqual(parseTeamAllowedPaths(['/a', { path: '/b', tool_name: 'file_edit' }, { path: '/c', tool_name: '' }]), {
      paths: [{ path: '/a', toolName: '*' }, { path: '/b', toolName: 'file_edit' }, { path: '/c', toolName: '*' }],
    });
    assert.match(parseTeamAllowedPaths([{ path: 1 }]).error!, /non-empty path/);
    assert.match(parseTeamAllowedPaths([null]).error!, /non-empty path/);
  });
});

describe('getNextPermissionMode', () => {
  it('cycles and starts from the first mode for unknown input', () => {
    assert.equal(getNextPermissionMode(undefined), PERMISSION_MODES[0]);
    assert.equal(getNextPermissionMode('bogus'), PERMISSION_MODES[0]);
    assert.equal(getNextPermissionMode(PERMISSION_MODES[0]), PERMISSION_MODES[1]);
    assert.equal(getNextPermissionMode(PERMISSION_MODES[PERMISSION_MODES.length - 1]), PERMISSION_MODES[0]);
  });
});

describe('readTeamFile read error without a code', () => {
  it('degrades to null', async () => {
    const { mock } = await import('node:test');
    const nodeFs = (await import('node:fs')).default;
    const { syncBuiltinESMExports } = await import('node:module');
    const m = mock.method(nodeFs, 'readFileSync', () => { throw new Error('no code'); });
    syncBuiltinESMExports();
    try {
      assert.equal(readTeamFile(path.join(tmp, 'ok')), null);
    } finally {
      m.mock.restore();
      syncBuiltinESMExports();
    }
  });
});
