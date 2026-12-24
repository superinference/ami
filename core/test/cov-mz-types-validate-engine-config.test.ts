import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  buildSubsystems, __validateNumericKnobForTest, validateEngineConfig,
} from '../src/types-validate-engine-config';
import type { EngineConfig } from '../src/types';

describe('types-validate-engine-config', () => {
  it('buildSubsystems dedupes/caps the fallback chain and applies defaults', () => {
    const s = buildSubsystems({
      provider: {} as EngineConfig['provider'],
      fallbackModels: ['m-a', '', 'm-b', 'm-a', 'm-c'],
      fallbackModel: 'm-d',
      maxTurns: Infinity,
    } as unknown as EngineConfig);
    assert.deepEqual(s.provider.fallbackModels, ['m-a', 'm-b', 'm-c']);
    assert.equal(s.permissions.mode, 'ask');
    assert.deepEqual(s.permissions.rules, []);
    assert.equal(s.session.tokenBudget, 100000);
    assert.equal(s.session.maxTurns, 100);

    const t = buildSubsystems({
      provider: {} as EngineConfig['provider'],
      fallbackModel: 'm-x', permissionMode: 'deny-all', permissionRules: [], tokenBudget: 5, maxTurns: 7,
    } as unknown as EngineConfig);
    assert.deepEqual(t.provider.fallbackModels, ['m-x']);
    assert.equal(t.permissions.mode, 'deny-all');
    assert.equal(t.session.tokenBudget, 5);
    assert.equal(t.session.maxTurns, 7);
    assert.deepEqual(buildSubsystems({} as EngineConfig).provider.fallbackModels, []);
  });

  it('numeric knob max bound', () => {
    const w: string[] = [];
    assert.equal(__validateNumericKnobForTest(11, 'k', { min: 0, max: 10 }, w), false);
    assert.match(w[0], /k must be <= 10/);
    assert.equal(__validateNumericKnobForTest(10, 'k', { min: 0, max: 10 }, []), true);
  });

  it('maxSkillProgressMessages is validated', () => {
    assert.equal(validateEngineConfig({ maxSkillProgressMessages: -1 } as Partial<EngineConfig>).valid, false);
    assert.equal(validateEngineConfig({ maxSkillProgressMessages: 3 } as Partial<EngineConfig>).valid, true);
  });
});
