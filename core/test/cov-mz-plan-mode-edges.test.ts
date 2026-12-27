import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  planModeTool, setPlanModeActiveForTest, getPlanSlug, allocatePlanFile,
  isPlanModeInterviewPhaseEnabled, MAX_SLUG_RETRIES,
} from '../src/tools/plan-mode';

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'plan-edges-'));
afterEach(() => { setPlanModeActiveForTest(false); delete process.env.AMI_PLANS_DIR; });

describe('plan-mode edge paths', () => {
  it('refuses enter from an agent context', async () => {
    const r = await planModeTool.execute({ action: 'enter' }, { cwd: tmp, agentId: 'a1' } as ToolContext);
    assert.equal(r.isError, true);
    assert.match(r.output, /agent context/);
  });

  it('falls back to the state dir when the configured plans dir cannot be created', async () => {
    fs.writeFileSync(path.join(tmp, 'blocker'), 'x');
    process.env.AMI_PLANS_DIR = 'blocker/sub';
    const r = await planModeTool.execute({ action: 'enter' }, { cwd: tmp, sessionId: 'sess-fallback' } as ToolContext);
    assert.ok(!r.isError);
    assert.doesNotMatch(r.output, /blocker/);
    assert.match(r.output, /plans/);
  });

  it('enter without a context uses process.cwd()', async () => {
    const r = await planModeTool.execute({ action: 'enter' }, undefined as never);
    assert.match(r.output, /Entered plan mode/);
  });

  it('getPlanSlug caches per session and keeps the last slug when every retry collides', () => {
    const dir = fs.mkdtempSync(path.join(tmp, 'slug-'));
    fs.writeFileSync(path.join(dir, 'taken.md'), '');
    let calls = 0;
    const slug = getPlanSlug('sess-collide', dir, () => { calls++; return 'taken'; });
    assert.equal(slug, 'taken');
    assert.equal(calls, MAX_SLUG_RETRIES);
    assert.equal(getPlanSlug('sess-collide', dir, () => 'other'), 'taken');
  });

  it('allocatePlanFile falls back to a timestamped name when all candidates collide', () => {
    const dir = fs.mkdtempSync(path.join(tmp, 'alloc-'));
    fs.writeFileSync(path.join(dir, 'plan-busy.md'), '');
    const p = allocatePlanFile(dir, { genSlug: () => 'busy' });
    assert.notEqual(path.basename(p), 'plan-busy.md');
    assert.match(path.basename(p), /^plan-.+-[0-9a-z]+\.md$/);
    assert.equal(path.basename(allocatePlanFile(dir, { sessionId: 'sess-alloc', genSlug: () => 'fresh' })), 'fresh.md');
  });

  it('honors the compatibility interview-phase env var', () => {
    assert.equal(isPlanModeInterviewPhaseEnabled({ CLAUDE_CODE_PLAN_MODE_INTERVIEW_PHASE: '1' }), true);
    assert.equal(isPlanModeInterviewPhaseEnabled({}), false);
  });
});

import { createSyntheticOutputTool, createVerificationOutputTool } from '../src/tools/synthetic-output';
describe('synthetic-output additionalProperties without properties', () => {
  it('validates every key against additionalProperties', async () => {
    const created = createSyntheticOutputTool({ type: 'object', additionalProperties: { type: 'string' } });
    assert.ok('tool' in created);
    const bad = await created.tool.execute({ a: 1 }, { cwd: tmp } as ToolContext);
    assert.equal(bad.isError, true);
    const good = await created.tool.execute({ a: 'x' }, { cwd: tmp } as ToolContext);
    assert.ok(!good.isError);
    assert.equal(createVerificationOutputTool().name.length > 0, true);
  });
});

import { parseSleepDuration } from '../src/tools/sleep';
import type { ToolContext } from '../src/types';
describe('parseSleepDuration overflow', () => {
  it('rejects a digit run that overflows to Infinity', () => {
    assert.equal(parseSleepDuration('9'.repeat(400)), null);
    assert.equal(parseSleepDuration('2s'), 2000);
  });
});
