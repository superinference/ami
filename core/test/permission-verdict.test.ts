import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { verdictRank, PermissionVerdict } from '../src/permissions';

describe('verdictRank', () => {
  it('ranks deny as 3', () => {
    assert.equal(verdictRank('deny'), 3);
  });

  it('ranks ask as 2', () => {
    assert.equal(verdictRank('ask'), 2);
  });

  it('ranks allow as 1', () => {
    assert.equal(verdictRank('allow'), 1);
  });

  it('ranks unknown as 0', () => {
    assert.equal(verdictRank('unknown'), 0);
    assert.equal(verdictRank(''), 0);
  });
});

describe('mostRestrictiveVerdict', () => {
                  // ---- passthrough (abstain) — the 4th, neutral lattice element -------------
  it('ranks passthrough below allow (neutral element)', () => {
    assert.equal(verdictRank('passthrough'), 0);
    assert.ok(verdictRank('passthrough') < verdictRank('allow'));
  });

          });
