import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { serializeCostState, deserializeCostState } from '../src/cost-tracker';

describe('serializeCostState', () => {
  it('produces valid JSON', () => {
    const state = { totalCost: 5.25, totalInputTokens: 10000, totalOutputTokens: 5000, requestCount: 3 };
    const json = serializeCostState(state);
    const parsed = JSON.parse(json);
    assert.equal(typeof parsed, 'object');
  });

  it('includes all fields plus version', () => {
    const state = { totalCost: 1.5, totalInputTokens: 100, totalOutputTokens: 50, requestCount: 1 };
    const json = serializeCostState(state);
    const parsed = JSON.parse(json);
    assert.equal(parsed.totalCost, 1.5);
    assert.equal(parsed.totalInputTokens, 100);
    assert.equal(parsed.totalOutputTokens, 50);
    assert.equal(parsed.requestCount, 1);
    assert.equal(parsed.version, 1);
  });

  it('handles zero values', () => {
    const state = { totalCost: 0, totalInputTokens: 0, totalOutputTokens: 0, requestCount: 0 };
    const json = serializeCostState(state);
    const parsed = JSON.parse(json);
    assert.equal(parsed.totalCost, 0);
  });
});

describe('deserializeCostState', () => {
  it('parses valid state', () => {
    const json = JSON.stringify({ totalCost: 2.5, totalInputTokens: 200, totalOutputTokens: 100, requestCount: 2, version: 1 });
    const result = deserializeCostState(json);
    assert.ok(result !== null);
    assert.equal(result!.totalCost, 2.5);
    assert.equal(result!.totalInputTokens, 200);
    assert.equal(result!.totalOutputTokens, 100);
    assert.equal(result!.requestCount, 2);
  });

  it('returns null for invalid JSON', () => {
    assert.equal(deserializeCostState('not json'), null);
  });

  it('returns null for empty string', () => {
    assert.equal(deserializeCostState(''), null);
  });

  it('returns null for missing totalCost', () => {
    const json = JSON.stringify({ totalInputTokens: 100, totalOutputTokens: 50, requestCount: 1 });
    assert.equal(deserializeCostState(json), null);
  });

  it('returns null for missing totalInputTokens', () => {
    const json = JSON.stringify({ totalCost: 1, totalOutputTokens: 50, requestCount: 1 });
    assert.equal(deserializeCostState(json), null);
  });

  it('returns null for missing totalOutputTokens', () => {
    const json = JSON.stringify({ totalCost: 1, totalInputTokens: 100, requestCount: 1 });
    assert.equal(deserializeCostState(json), null);
  });

  it('returns null for missing requestCount', () => {
    const json = JSON.stringify({ totalCost: 1, totalInputTokens: 100, totalOutputTokens: 50 });
    assert.equal(deserializeCostState(json), null);
  });

  it('returns null for negative values', () => {
    const json = JSON.stringify({ totalCost: -1, totalInputTokens: 100, totalOutputTokens: 50, requestCount: 1 });
    assert.equal(deserializeCostState(json), null);
  });

  it('returns null for non-number fields', () => {
    const json = JSON.stringify({ totalCost: 'abc', totalInputTokens: 100, totalOutputTokens: 50, requestCount: 1 });
    assert.equal(deserializeCostState(json), null);
  });

  it('returns null for null input', () => {
    const json = JSON.stringify(null);
    assert.equal(deserializeCostState(json), null);
  });

  it('returns null for array input', () => {
    const json = JSON.stringify([1, 2, 3]);
    assert.equal(deserializeCostState(json), null);
  });
});

describe('serialize/deserialize round-trip', () => {
  it('round-trips correctly', () => {
    const original = { totalCost: 42.75, totalInputTokens: 500000, totalOutputTokens: 250000, requestCount: 15 };
    const json = serializeCostState(original);
    const restored = deserializeCostState(json);
    assert.deepStrictEqual(restored, original);
  });

  it('round-trips zero state', () => {
    const original = { totalCost: 0, totalInputTokens: 0, totalOutputTokens: 0, requestCount: 0 };
    const json = serializeCostState(original);
    const restored = deserializeCostState(json);
    assert.deepStrictEqual(restored, original);
  });

  it('round-trips large values', () => {
    const original = { totalCost: 999.99, totalInputTokens: 99_999_999, totalOutputTokens: 50_000_000, requestCount: 1000 };
    const json = serializeCostState(original);
    const restored = deserializeCostState(json);
    assert.deepStrictEqual(restored, original);
  });
});
