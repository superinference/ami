// The plan file lives under AMI's state directory, outside the workspace, and plan mode
// tells the model to write its plan there. setPlanFile makes that one file readable in
// every mode and the one file plan mode lets file_edit change.
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { PermissionManager } from '../src/permissions';

describe('PermissionManager plan file', () => {
  let root: string;
  let workspace: string;
  let planFile: string;
  let otherPlan: string;

  before(() => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-plan-file-'));
    workspace = path.join(root, 'project');
    fs.mkdirSync(workspace);
    fs.mkdirSync(path.join(root, 'state', 'plans'), { recursive: true });
    planFile = path.join(root, 'state', 'plans', 'calm-river.md');
    otherPlan = path.join(root, 'state', 'plans', 'other-session.md');
    fs.writeFileSync(planFile, '');
    fs.writeFileSync(otherPlan, '');
  });
  after(() => fs.rmSync(root, { recursive: true, force: true }));

  it('lets plan mode write the plan file and nothing else', async () => {
    const pm = new PermissionManager('plan');
    assert.equal(await pm.check('file_edit', { file_path: planFile, content: '# Plan' }), 'deny', 'not before it is registered');
    pm.setPlanFile(planFile);
    assert.equal(await pm.check('file_edit', { file_path: planFile, content: '# Plan' }), 'allow');
    assert.equal(await pm.check('file_edit', { file_path: otherPlan, content: '# Plan' }), 'deny', 'only the registered file');
    assert.equal(await pm.check('file_edit', { file_path: path.join(workspace, 'a.py'), content: '' }), 'deny');
    assert.equal(await pm.check('bash', { command: `echo x > ${planFile}` }), 'deny', 'only through file_edit');
    pm.setPlanFile(undefined);
    assert.equal(await pm.check('file_edit', { file_path: planFile, content: '# Plan' }), 'deny', 'not after it is cleared');
  });

  it('keeps an explicit deny rule in force for the plan file', async () => {
    const pm = new PermissionManager('plan');
    pm.setPlanFile(planFile);
    pm.addRule({ tool: 'file_edit', pattern: '*', action: 'deny' });
    assert.equal(await pm.check('file_edit', { file_path: planFile, content: '# Plan' }), 'deny');
  });

  it('makes the plan file, not its directory, readable and reachable by the file tools', () => {
    const pm = new PermissionManager('ask');
    assert.equal(pm.classifyReadAccess(planFile, workspace), 'prompt');
    assert.deepEqual(pm.getToolAccessRoots(), []);
    pm.setPlanFile(planFile);
    assert.equal(pm.classifyReadAccess(planFile, workspace), 'allow');
    assert.equal(pm.classifyReadAccess(otherPlan, workspace), 'prompt');
    assert.deepEqual(pm.getToolAccessRoots(), [planFile]);
    assert.deepEqual(pm.getAllowedReadRoots(), [], 'the /add-dir list shows only what the user granted');
  });
});
