// MCP config discovery never lists the project's own .ami/mcp.json a second time as "user" scope. With an empty HOME
// the user-global path used to be path.join('', '.ami', 'mcp.json'): a path relative to the current directory, which
// resolved to the project file.
import { describe, it, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { findMcpConfigScopes } from '../src/mcp/manager-find-mcp-config-scopes';
import { userHomeDir } from '../src/utils/path';

const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'mcp-home-')));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const saved = { HOME: process.env.HOME, USERPROFILE: process.env.USERPROFILE, cwd: process.cwd() };
afterEach(() => {
  process.chdir(saved.cwd);
  for (const k of ['HOME', 'USERPROFILE'] as const) { const v = saved[k]; if (v === undefined) delete process.env[k]; else process.env[k] = v; }
});

describe('findMcpConfigScopes with an empty HOME', () => {
  it('lists the project config once, as project scope only', () => {
    const project = path.join(root, 'proj');
    fs.mkdirSync(path.join(project, '.ami'), { recursive: true });
    fs.mkdirSync(path.join(project, '.git'));
    fs.writeFileSync(path.join(project, '.ami', 'mcp.json'), '{"mcpServers":{}}');
    process.env.HOME = '';
    process.env.USERPROFILE = path.join(root, 'profile');
    process.chdir(project);
    const scopes = findMcpConfigScopes(project);
    const user = scopes.filter(s => s.scope === 'user');
    assert.deepEqual(user, [], JSON.stringify(scopes));
    assert.ok(scopes.every(s => path.isAbsolute(s.path)), JSON.stringify(scopes));
  });
});

describe('userHomeDir', () => {
  it('prefers HOME, then USERPROFILE, then the OS account, and treats an empty HOME as unset', () => {
    assert.equal(userHomeDir({ HOME: '/zeta/h', USERPROFILE: '/zeta/p' }), '/zeta/h');
    assert.equal(userHomeDir({ HOME: '', USERPROFILE: '/zeta/p' }), '/zeta/p');
    assert.equal(userHomeDir({}), os.homedir(), 'an env without HOME falls back to the process home');
    assert.ok(path.isAbsolute(userHomeDir({ HOME: '' })));
  });
});
