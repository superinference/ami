// With HOME set but empty, the home-based permission checks still resolve the account's home: removing it is a
// dangerous removal, and ~/.ami and its skills are still global config folders. Only strings are checked; nothing
// is ever removed or written.
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as os from 'node:os';
import * as path from 'node:path';
import { isDangerousRemovalPath } from '../src/permissions-get-paths-for-permission-check';
import { matchConfigFolderRoot } from '../src/permissions-validate-permission-update';
import { getSkillScopeRule } from '../src/permissions-get-skill-scope-rule';
import { permissionDestinationPath } from '../src/permissions-permission-mode-aliases';
import { patternWithRoot } from '../src/permissions-strip-output-redirections';

const saved = { HOME: process.env.HOME, USERPROFILE: process.env.USERPROFILE };
afterEach(() => {
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
});

describe('isDangerousRemovalPath with an empty HOME', () => {
  it('still flags the account home, and not a project folder inside it', () => {
    process.env.HOME = '';
    delete process.env.USERPROFILE;
    const home = os.userInfo().homedir;
    assert.equal(isDangerousRemovalPath(home), true);
    assert.equal(isDangerousRemovalPath(path.join(home, 'dev', 'zeta-project', 'build')), false);
  });
});

describe('global config folders with an empty HOME', () => {
  it('a write under ~/.ami is still a global config-folder write', () => {
    process.env.HOME = '';
    delete process.env.USERPROFILE;
    const home = os.userInfo().homedir;
    const m = matchConfigFolderRoot(path.join(home, '.ami', 'settings.json'), '/zeta/project');
    assert.deepEqual(m, { scope: 'global-config-folder', root: path.join(home, '.ami') });
  });

  it('a file in a global skill is still scoped to that skill', () => {
    process.env.HOME = '';
    delete process.env.USERPROFILE;
    const home = os.userInfo().homedir;
    const r = getSkillScopeRule(path.join(home, '.ami', 'skills', 'zeta-skill', 'SKILL.md'), '/zeta/project');
    assert.equal(r?.skillName, 'zeta-skill');
  });
});

describe('user permission settings and ~ rules with an empty HOME', () => {
  it('user settings go to the account home, never into the project', () => {
    process.env.HOME = '';
    delete process.env.USERPROFILE;
    assert.equal(permissionDestinationPath('/zeta/project', 'userSettings'),
      path.join(os.userInfo().homedir, '.ami', 'permissions.json'));
  });

  it('a ~/ rule pattern is anchored at the account home', () => {
    process.env.HOME = '';
    delete process.env.USERPROFILE;
    assert.equal(patternWithRoot('~/notes/*.md', '/zeta/project').root, os.userInfo().homedir);
  });
});
