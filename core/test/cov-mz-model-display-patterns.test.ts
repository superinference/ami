// Display names for test-owned catalog rows: bare ids, dotted prefixes that are
// or are not a region/maker word, and the override reverse map.
import { describe, it, before } from 'node:test';
import * as assert from 'node:assert/strict';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { replaceModelAliases } from '../src/model-aliases';
import { getModelDisplayName, resolveOverriddenModel } from '../src/model-display-patterns';
import { getAgentModelDisplay, getAgentModelOptions } from '../src/model-registry-get-agent-model-options';

before(() => {
  replaceInstalledModelFacts({
    'zeta-plain-2-1': {},
    'zeta.only': {},
    'x1.zeta-dot-3': {},
    '.zeta-lead-4': {},
    'us.zeta-reg-5': {},
    'hostz/zeta-h-1': {},
  } as never);
  replaceModelAliases({ plain: '^zeta-plain-(\\d+(?:-\\d+)?)$', none: '^zeta-absent-(\\d+)$' }, {});
});

describe('model display patterns', () => {
  it('a bare id with no host path is prettified', () => {
    assert.equal(getModelDisplayName('zeta-plain-2-1'), 'Zeta Plain 2.1');
  });

  it('a dotted id keeps a segment that is not a plain word or has no dashed remainder', () => {
    assert.equal(getModelDisplayName('zeta.only'), 'Zeta.only');
    assert.equal(getModelDisplayName('x1.zeta-dot-3'), 'X1.zeta Dot 3');
    assert.equal(getModelDisplayName('.zeta-lead-4'), '.zeta Lead 4');
    assert.equal(getModelDisplayName('us.zeta-reg-5'), 'Zeta Reg 5');
    assert.equal(getModelDisplayName('hostz/zeta-h-1'), 'Zeta H 1');
  });

  it('an override string with no matching entry is kept', () => {
    assert.equal(resolveOverriddenModel('arn:other', { 'zeta-plain-2-1': 'arn:x' }), 'arn:other');
    assert.equal(resolveOverriddenModel('arn:x', { 'zeta-plain-2-1': 'arn:x' }), 'zeta-plain-2-1');
    assert.equal(resolveOverriddenModel('arn:x', undefined), 'arn:x');
  });
});

describe('agent model options', () => {
  it('an alias with no target is offered under its own name', () => {
    const opts = getAgentModelOptions();
    const none = opts.find((o) => o.value === 'none');
    assert.ok(none);
    assert.equal(none.label, 'none');
    assert.equal(opts.find((o) => o.value === 'plain')!.label, 'Zeta Plain 2.1');
  });

  it('an agent model display resolves an alias and keeps an unknown id', () => {
    assert.equal(getAgentModelDisplay('plain'), 'Zeta Plain 2.1');
    assert.equal(getAgentModelDisplay(' zeta-unknown '), 'zeta-unknown');
    assert.equal(getAgentModelDisplay(null), 'Inherit from parent (default)');
    assert.equal(getAgentModelDisplay('INHERIT'), 'Inherit from parent');
  });
});
