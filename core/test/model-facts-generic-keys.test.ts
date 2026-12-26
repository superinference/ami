/**
 * Catalog key normalization is generic: no maker or family name in it.
 *
 * Red on the old code: only `xx.anthropic.` prefixes were stripped (a `us-gov.` region
 * or another maker's `region.maker.` id never reached its row), and the dot-to-dash
 * version spelling was tried only for ids starting with one family name.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { lookupInstalledModelFact, replaceInstalledModelFacts, setKnownModelMakers } from '../src/model-facts';

afterEach(() => { replaceInstalledModelFacts({}); setKnownModelMakers([]); });

describe('modelFactCandidateKeys (generic)', () => {
  it('reaches a row through a region and a maker the catalog names', () => {
    setKnownModelMakers(['makerx', 'makery', 'makerz']);
    replaceInstalledModelFacts({ 'zeta-nine': { contextWindow: 9 }, 'omega-one': { contextWindow: 1 } } as never);
    assert.equal(lookupInstalledModelFact('us-gov.makerx.zeta-nine')?.contextWindow, 9);
    assert.equal(lookupInstalledModelFact('apac.makery.omega-one-v1:0')?.contextWindow, 1);
    assert.equal(lookupInstalledModelFact('makerz.omega-one')?.contextWindow, 1);
  });

  it('tries the dashed spelling of a dotted version for any id', () => {
    replaceInstalledModelFacts({ 'omega-4-6': { contextWindow: 46 } } as never);
    assert.equal(lookupInstalledModelFact('omega-4.6')?.contextWindow, 46);
  });

  it('an arbitrary word prefix is not stripped', () => {
    setKnownModelMakers(['makerx']);
    replaceInstalledModelFacts({ 'omega-one': { contextWindow: 1 } } as never);
    assert.equal(lookupInstalledModelFact('provider.omega-one'), undefined);
    assert.equal(lookupInstalledModelFact('us.provider.omega-one'), undefined);
  });

  it('an exact row still wins over a shorter form', () => {
    setKnownModelMakers(['makerz']);
    replaceInstalledModelFacts({ 'makerz.omega-one': { contextWindow: 2 }, 'omega-one': { contextWindow: 1 } } as never);
    assert.equal(lookupInstalledModelFact('makerz.omega-one')?.contextWindow, 2);
  });
});
