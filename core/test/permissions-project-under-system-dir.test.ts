/** A project kept below a system folder (/var/www, /opt, macOS temporary directories) is readable like any other. */
import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { PermissionManager } from '../src/permissions';

describe('a project below a system folder', { skip: process.platform === 'win32' }, () => {
  const pm = new PermissionManager('ask');
  let project = '';
  before(() => {
    project = fs.mkdtempSync('/var/tmp/ami-project-');
    fs.mkdirSync(path.join(project, 'src'));
    fs.writeFileSync(path.join(project, 'src', 'a.txt'), 'a');
  });
  after(() => { fs.rmSync(project, { recursive: true, force: true }); });

  it('lets its own folders be listed and searched', () => {
    assert.equal(pm.classifyReadAccess(path.join(project, 'src'), project), 'allow');
    assert.equal(pm.classifyReadAccess('src', project), 'allow');
    assert.equal(pm.isPathAllowed(path.join(project, 'src'), project), true);
  });

  it('still refuses secrets inside it and folders outside it', () => {
    assert.equal(pm.classifyReadAccess(path.join(project, '.env'), project), 'deny');
    assert.equal(pm.classifyReadAccess('/var/log', project), 'deny');
    assert.equal(pm.classifyReadAccess(path.dirname(project), project), 'deny');
  });

  it('opens nothing when the system folder itself is the working directory', () => {
    assert.equal(pm.classifyReadAccess('/var/log', '/var'), 'deny');
    assert.equal(pm.classifyReadAccess('/proc/self', '/proc/self'), 'deny');
  });
});
