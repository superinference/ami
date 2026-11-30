/** LSP results of unexpected shape count as nothing; version strings parse strictly or loosely. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { computeLspCounts } from '../src/tools/lsp';
import { parseSemver, orderSemver } from '../src/version';
import { spillErrorReason, buildSpillBanner } from '../src/tools/spill-output';

describe('computeLspCounts', () => {
  const location = { uri: 'file:///a.ts', range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } } };

  it('accepts one definition, a list, or nothing', () => {
    assert.deepEqual(computeLspCounts('goToDefinition', location), { resultCount: 1, fileCount: 1 });
    assert.deepEqual(computeLspCounts('goToDefinition', [location, location]), { resultCount: 2, fileCount: 1 });
    assert.deepEqual(computeLspCounts('goToImplementation', null), { resultCount: 0, fileCount: 0 });
  });

  for (const op of ['findReferences', 'documentSymbol', 'workspaceSymbol', 'prepareCallHierarchy'] as const) {
    it(`counts nothing when ${op} does not return a list`, () => {
      assert.deepEqual(computeLspCounts(op, { unexpected: true }), { resultCount: 0, fileCount: 0 });
    });
  }
});

describe('semantic versions', () => {
  it('rejects empty build or prerelease identifiers and non-numeric cores', () => {
    for (const bad of ['1.2.3+', '1.2.3+a..b', '1.2.3-', '1.2.x', '1.2.3.4', 'v', '']) {
      assert.equal(parseSemver(bad), null, bad);
    }
  });

  it('fills missing segments only when parsing loosely', () => {
    assert.deepEqual(parseSemver('v2')?.minor, 0);
    assert.equal(parseSemver('2', { loose: false }), null);
  });

  it('orders by core and prerelease identifiers', () => {
    const ordered = ['1.0.0-1', '1.0.0-2', '1.0.0-alpha', '1.0.0-beta', '1.0.0', '1.1.0', '1.1.1', '2.0.0'];
    for (let i = 1; i < ordered.length; i++) {
      assert.equal(orderSemver(ordered[i - 1], ordered[i]), -1, `${ordered[i - 1]} < ${ordered[i]}`);
      assert.equal(orderSemver(ordered[i], ordered[i - 1]), 1);
    }
  });
});

describe('spill banners', () => {
  it('gives a reason for each way writing can fail', () => {
    assert.equal(spillErrorReason('EFOO'), 'error EFOO');
    assert.equal(spillErrorReason(undefined), 'unknown error');
    assert.equal(spillErrorReason('ENFILE'), 'too many open files');
  });

  it('adds read-back guidance when either option is given', () => {
    for (const opts of [{ formatDescription: 'JSON' }, { maxReadLength: 4000 }]) {
      assert.match(buildSpillBanner(10, '/tmp/spill.txt', undefined, 20, opts), /<persisted-output>/);
    }
    assert.doesNotMatch(buildSpillBanner(10, '/tmp/spill.txt', undefined, 20, {}), /<persisted-output>/);
  });
});
