import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import {
  persistWorkflowRun,
  loadWorkflowRun,
  workflowRunsDir,
} from '../src/tools/workflow-write-task-output-no-follow';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch2-wfrun-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));

const record = { script: 'x', meta: { name: 'n', description: 'd' }, createdAt: 'now' };

describe('workflow run records', () => {
  it('persisting is best-effort when the state directory cannot be created', () => {
    const cwd = fs.mkdtempSync(path.join(root, 'file-'));
    fs.writeFileSync(path.join(cwd, '.ami'), 'not a directory');
    assert.doesNotThrow(() => persistWorkflowRun(cwd, 'r1', record));
    assert.equal(loadWorkflowRun(cwd, 'r1'), null);
  });

  it('round-trips a record and rejects one without a script body', () => {
    const cwd = fs.mkdtempSync(path.join(root, 'ok-'));
    persistWorkflowRun(cwd, 'r2', record);
    assert.deepEqual(loadWorkflowRun(cwd, 'r2'), record);
    fs.writeFileSync(path.join(workflowRunsDir(cwd), 'r3.json'), JSON.stringify({ meta: {} }));
    assert.equal(loadWorkflowRun(cwd, 'r3'), null);
  });
});
