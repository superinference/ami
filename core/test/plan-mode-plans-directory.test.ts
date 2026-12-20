import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as os from 'node:os';
import * as path from 'node:path';
import * as fs from 'node:fs';
import { getPlanAgentCount, getPlansDirectory, PLAN_AGENT_COUNT_DEFAULT } from '../src/tools/plan-mode';

describe('getPlanAgentCount', () => {
  it('reads AMI_PLAN_AGENT_COUNT, then the compatibility alias, within the allowed range', () => {
    assert.equal(getPlanAgentCount({ AMI_PLAN_AGENT_COUNT: '3' }), 3);
    assert.equal(getPlanAgentCount({ CLAUDE_CODE_PLAN_V2_AGENT_COUNT: '4' }), 4);
    assert.equal(getPlanAgentCount({ AMI_PLAN_AGENT_COUNT: '2', CLAUDE_CODE_PLAN_V2_AGENT_COUNT: '9' }), 2);
  });

  it('falls back to the default for missing, non-numeric and out-of-range values', () => {
    assert.equal(getPlanAgentCount({}), PLAN_AGENT_COUNT_DEFAULT);
    assert.equal(getPlanAgentCount({ AMI_PLAN_AGENT_COUNT: 'many' }), PLAN_AGENT_COUNT_DEFAULT);
    assert.equal(getPlanAgentCount({ AMI_PLAN_AGENT_COUNT: '0' }), PLAN_AGENT_COUNT_DEFAULT);
    assert.equal(getPlanAgentCount({ AMI_PLAN_AGENT_COUNT: '99' }), PLAN_AGENT_COUNT_DEFAULT);
  });
});

describe('getPlansDirectory', () => {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'plans-dir-'));

  it('uses a project-state plans folder by default and memoizes it', () => {
    const first = getPlansDirectory(cwd, {});
    assert.ok(path.isAbsolute(first));
    assert.equal(getPlansDirectory(cwd, {}), first);
  });

  it('honours an AMI_PLANS_DIR override that stays inside the project', () => {
    assert.equal(getPlansDirectory(cwd, { AMI_PLANS_DIR: 'my-plans' }), path.join(cwd, 'my-plans'));
    assert.equal(getPlansDirectory(cwd, { AMI_PLANS_DIR: 'my-plans' }), path.join(cwd, 'my-plans'));
  });

  it('ignores an override that escapes the project', () => {
    const fallback = getPlansDirectory(cwd, {});
    assert.equal(getPlansDirectory(cwd, { AMI_PLANS_DIR: '.' }), cwd);
    assert.equal(getPlansDirectory(cwd, { AMI_PLANS_DIR: '../outside' }), fallback);
  });
});
