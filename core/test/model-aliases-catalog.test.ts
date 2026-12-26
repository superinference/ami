// Model aliases are catalog data: family patterns (capturing the version) and extra
// aliases. Every family and row here is test-owned; each test file runs in its own
// process, so the installs below do not leak.
import { describe, it, before } from 'node:test';
import * as assert from 'node:assert/strict';
import { replaceInstalledModelFacts, replaceModelSelector } from '../src/model-facts';
import {
  aliasTarget,
  getRuntimeMainLoopModel,
  isModelAlias,
  isModelFamilyAlias,
  isModelShortKey,
  modelAliases,
  modelFamilyAliases,
  modelShortKeys,
  replaceModelAliases,
  resolveModelAlias,
} from '../src/model-registry-model-env-toggles';
import { installProviderBridge } from '../src/catalog-install';
import { getPromptCachingEnabled } from '../src/provider-transform-strip-excess-media-items';
import { cheapestAliasTarget, modelAliasFamily } from '../src/model-registry-model-env-toggles';
import { isExcludedModel, replaceCacheBreakExcludedFamilies } from '../src/cost-tracker-cache-diag-request';
import { normalizeModelStringForAPI } from '../src/model-capabilities-get-context-window';
import { defaultExploreModel } from '../src/tools/task-ensure-required-mcp-servers-ready';

before(() => {
  replaceModelSelector(null);
  replaceInstalledModelFacts({
    'zeta-big-3-1': {}, 'zeta-big-3-10': { outputPerMillion: 10 }, 'zeta-big-2': {}, 'zeta-big-3-1-20250101': {},
    'zeta-small-1-5': { outputPerMillion: 1 }, 'other-model': {}, 'other-model[1m]': {},
  } as never);
  replaceModelAliases(
    { Big: '^zeta-big-(\\d+(?:-\\d+)?)$', small: '^zeta-small-(\\d+(?:-\\d+)?)$', broken: '(' },
    {
      top: { family: 'big' },
      bigplan: { family: 'big', outsidePlan: 'small' },
      orphan: { family: 'missing' },
      badplan: { family: 'big', outsidePlan: 'missing' },
    },
  );
});

describe('aliases from catalog data', () => {
  it('lists the families (an invalid pattern dropped), then the extras that name one', () => {
    assert.deepEqual(modelFamilyAliases(), ['big', 'small']);
    assert.deepEqual(modelAliases(), ['big', 'small', 'top', 'bigplan']);
    assert.equal(isModelAlias(' TOP '), true);
    assert.equal(isModelAlias('orphan'), false);
    assert.equal(isModelFamilyAlias('top'), false);
    assert.equal(isModelFamilyAlias('Big'), true);
  });

  it('a family names its newest row by numeric version (3-10 beats 3-1, a dated row is not a match)', () => {
    assert.equal(aliasTarget('big'), 'zeta-big-3-10');
    assert.equal(resolveModelAlias('top'), 'zeta-big-3-10');
    assert.equal(aliasTarget('nothing'), undefined);
  });

  it('an installed selection policy wins over the newest row', () => {
    replaceModelSelector({ defaultModel: () => undefined, aliasTarget: (family) => (family === 'big' ? 'zeta-big-2' : undefined) });
    try {
      assert.equal(aliasTarget('top'), 'zeta-big-2');
      assert.equal(aliasTarget('small'), 'zeta-small-1-5');
    } finally {
      replaceModelSelector(null);
    }
  });

  it('short keys are the family plus the version digits, oldest first', () => {
    assert.deepEqual(modelShortKeys(), { big2: 'zeta-big-2', big31: 'zeta-big-3-1', big310: 'zeta-big-3-10', small15: 'zeta-small-1-5' });
    assert.equal(isModelShortKey('BIG31'), true);
    assert.equal(resolveModelAlias('small15'), 'zeta-small-1-5');
    assert.equal(resolveModelAlias('other-model'), undefined);
  });

  it('a deferred alias runs its own family in plan mode and the other one outside it', () => {
    assert.equal(getRuntimeMainLoopModel({ permissionMode: 'plan', mainLoopModel: 'bigplan' }), 'zeta-big-3-10');
    assert.equal(getRuntimeMainLoopModel({ permissionMode: 'default', mainLoopModel: 'BigPlan' }), 'zeta-small-1-5');
    assert.equal(getRuntimeMainLoopModel({ permissionMode: 'plan', mainLoopModel: 'top' }), 'top');
    assert.equal(getRuntimeMainLoopModel({ mainLoopModel: undefined }), undefined);
  });
});

describe('families from data drive per-family switches', () => {
  it('modelAliasFamily finds the family as a whole word of any spelling, or none', () => {
    assert.equal(modelAliasFamily('zeta-big-3-1'), 'big');
    assert.equal(modelAliasFamily('host/zeta-3-1-BIG-20250101'), 'big');
    assert.equal(modelAliasFamily('zeta-bigger-1'), undefined, 'a longer word is another word');
    assert.equal(modelAliasFamily('other-model'), undefined);
  });

  it('cache-break detection leaves out the families the data lists', () => {
    replaceCacheBreakExcludedFamilies(['SMALL']);
    try {
      assert.equal(isExcludedModel('zeta-small-1-5'), true);
      assert.equal(isExcludedModel('zeta-big-3-10'), false);
      assert.equal(isExcludedModel('other-model'), false);
    } finally {
      replaceCacheBreakExcludedFamilies([]);
    }
    assert.equal(isExcludedModel('zeta-small-1-5'), false);
  });

  it('the cheapest family target is the fast default; explore moves a family parent onto it', () => {
    assert.equal(cheapestAliasTarget(), 'zeta-small-1-5');
    assert.equal(defaultExploreModel('zeta-big-3-10', {}), 'zeta-small-1-5');
    assert.equal(defaultExploreModel(undefined, {}), 'zeta-small-1-5');
    assert.equal(defaultExploreModel('other-model', {}), undefined, 'another maker keeps its own model');
  });

  it('the [1m] marker is stripped for a family model, kept for any other id or a row of its own', () => {
    assert.equal(normalizeModelStringForAPI('zeta-big-9[1m]'), 'zeta-big-9');
    assert.equal(normalizeModelStringForAPI('zeta-big-9-1m'), 'zeta-big-9');
    assert.equal(normalizeModelStringForAPI('other-model[1m]'), 'other-model[1m]');
    assert.equal(normalizeModelStringForAPI('unlisted-x[1m]'), 'unlisted-x[1m]');
  });

  it('DISABLE_PROMPT_CACHING_<FAMILY> turns caching off for that family only', () => {
    process.env.DISABLE_PROMPT_CACHING_BIG = '1';
    try {
      assert.equal(getPromptCachingEnabled('zeta-big-3-10'), false);
      assert.equal(getPromptCachingEnabled('zeta-small-1-5'), true);
      assert.equal(getPromptCachingEnabled('other-model'), true);
    } finally {
      delete process.env.DISABLE_PROMPT_CACHING_BIG;
    }
  });
});

describe('installProviderBridge reads _alias_families and _alias_extras', () => {
  it('keeps string families and well-formed extras, dropping comments and malformed rows', () => {
    installProviderBridge({
      _alias_families: { _comment: 'x', big: '^zeta-big-(\\d+(?:-\\d+)?)$' },
      _alias_extras: { _comment: 'note', top: { family: 'big' }, plan: { family: 'big', outside_plan: 'big' }, odd: { family: 3 }, nil: null },
    });
    assert.deepEqual(modelAliases(), ['big', 'top', 'plan']);
    assert.equal(getRuntimeMainLoopModel({ permissionMode: 'plan', mainLoopModel: 'plan' }), 'zeta-big-3-10');
  });

  it('the bridge installs the cache-break families, ignoring non-strings', () => {
    installProviderBridge({ _alias_families: { small: '^zeta-small-(\\d+(?:-\\d+)?)$' }, _cache_break_exclude_families: ['small', 4] });
    assert.equal(isExcludedModel('zeta-small-1-5'), true);
    assert.equal(cheapestAliasTarget(), 'zeta-small-1-5');
  });

  it('with no priced family target there is no cheapest one', () => {
    installProviderBridge({ _alias_families: { big: '^zeta-big-(\\d+)$' } });
    assert.equal(cheapestAliasTarget(), undefined);
  });

  it('a missing or non-object extras section yields the families only', () => {
    installProviderBridge({ _alias_families: { big: '^zeta-big-(\\d+)$' }, _alias_extras: 'nope' });
    assert.deepEqual(modelAliases(), ['big']);
    installProviderBridge({});
    assert.deepEqual(modelAliases(), []);
    assert.equal(resolveModelAlias('big'), undefined);
  });
});
