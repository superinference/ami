import { test } from 'node:test';
import assert from 'node:assert/strict';
import { CacheMissDiagnostics } from '../src/cost-tracker.ts';

const base = { toolDefHash: 't', systemPromptHash: 's', thinkingMode: 'off', model: 'claude-sonnet-4-5' };

function primed(prev: Record<string, unknown>) {
  const d = new CacheMissDiagnostics();
  d.recordRequest({ ...base, ...prev } as never);
  d.recordResponse(1000, 0);
  return d;
}

test('diagnoseCause returns the top cause', () => {
  const d = primed({});
  assert.equal((d as unknown as { diagnoseCause(req: never, now: number): string }).diagnoseCause({ ...base, model: 'claude-opus-4-1' } as never, Date.now()), 'model_switched');
});

test('cause details: tool add with schema change, negative char delta, added-only betas, defaults', () => {
  const d = primed({ perToolHashes: { a: '1', b: '1' }, systemPromptChars: 100, betas: ['x'], effortValue: 'high', fastMode: true, globalCacheStrategy: 'g' });
  const causes = d.diagnoseCauses({
    ...base, toolDefHash: 't2', perToolHashes: { a: '2', b: '1', c: '1' }, systemPromptHash: 's2', systemPromptChars: 90,
    betas: ['x', 'y'],
  } as never, Date.now());
  const by = Object.fromEntries(causes.map((c) => [c.cause, c.detail]));
  assert.equal(by.tool_definitions_changed, 'tools changed (+1/-0 tools), schema changed: a');
  assert.equal(by.system_prompt_changed, 'system prompt changed (-10 chars)');
  assert.equal(by.betas_changed, 'betas changed (+y / -none)');
  assert.equal(by.effort_changed, 'effort changed (high → default)');
  assert.equal(by.fast_mode_changed, 'fast mode disabled');
  assert.equal(by.global_cache_strategy_changed, 'global cache strategy changed (g → none)');
  const back = primed({}).diagnoseCauses({ ...base, betas: [], effortValue: 'low', globalCacheStrategy: 'h' } as never, Date.now());
  const b2 = Object.fromEntries(back.map((c) => [c.cause, c.detail]));
  assert.equal(b2.effort_changed, 'effort changed (default → low)');
  assert.equal(b2.global_cache_strategy_changed, 'global cache strategy changed (none → h)');
  const rm = primed({ betas: ['x'] }).diagnoseCauses({ ...base, betas: [] } as never, Date.now());
  assert.equal(Object.fromEntries(rm.map((c) => [c.cause, c.detail])).betas_changed, 'betas changed (+none / -x)');
});

import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { writeCacheBreakDiff } from '../src/cost-tracker.ts';

test('writeCacheBreakDiff returns undefined when the temp dir is unusable', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'wcbd-'));
  const file = path.join(dir, 'f');
  fs.writeFileSync(file, 'x');
  const saved = process.env.TMPDIR;
  process.env.TMPDIR = file;
  try {
    assert.equal(writeCacheBreakDiff('a\n', 'b\n'), undefined);
  } finally {
    if (saved === undefined) delete process.env.TMPDIR; else process.env.TMPDIR = saved;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
