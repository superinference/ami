// Turning a catalog row into a fact must hold for any row a catalog may carry, a real one or a
// reshaped one: never throw, never emit a non-finite number, and keep price = cost-per-token * 1e6.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { catalogFactFromRow, perMillion } from '../src/catalog-fact-from-row';

const dir = join(dirname(fileURLToPath(import.meta.url)), 'fixture-catalog');
const rows = JSON.parse(readFileSync(join(dir, 'model_prices_and_context_window.json'), 'utf8')) as Record<string, Record<string, unknown>>;
const entries = Object.entries(rows).filter(([id, r]) => id !== 'sample_spec' && id !== 'fallback_generalizations' && r && typeof r === 'object');

const NUMBERS = ['contextWindow', 'maxOutputTokens', 'inputPerMillion', 'outputPerMillion', 'cacheReadPerMillion', 'cacheWritePerMillion', 'cacheWrite1hPerMillion', 'priorityInputPerMillion', 'priorityOutputPerMillion'] as const;

function assertSound(fact: Record<string, unknown>, label: string): void {
  for (const k of NUMBERS) {
    const v = fact[k];
    assert.ok(v === undefined || (typeof v === 'number' && Number.isFinite(v) && v >= 0), `${label}: ${k}=${String(v)}`);
  }
  for (const t of (fact.priceTiers as Array<Record<string, number>> | undefined) ?? []) {
    for (const v of Object.values(t)) assert.ok(typeof v !== 'number' || Number.isFinite(v), `${label}: tier ${JSON.stringify(t)}`);
  }
}

describe('every fixture row becomes a sound fact', () => {
  it('has rows to check', () => assert.ok(entries.length > 100));

  it('finite, non-negative, and price follows the row', () => {
    for (const [id, row] of entries) {
      const fact = catalogFactFromRow(row) as unknown as Record<string, unknown>;
      assertSound(fact, id);
      if (typeof row.input_cost_per_token === 'number' && row.input_cost_per_token > 0) {
        assert.ok(Math.abs((fact.inputPerMillion as number) - row.input_cost_per_token * 1e6) < 1e-6 * Math.max(1, row.input_cost_per_token * 1e6), `${id} input`);
      }
      if (typeof row.output_cost_per_token === 'number' && row.output_cost_per_token > 0) {
        assert.ok(Math.abs((fact.outputPerMillion as number) - row.output_cost_per_token * 1e6) < 1e-6 * Math.max(1, row.output_cost_per_token * 1e6), `${id} output`);
      }
    }
  });
});

describe('a reshaped row is tolerated', () => {
  const junk: unknown[] = ['text', '', null, NaN, Infinity, -Infinity, -1, 0, {}, [], [1], true, false, 1e308];

  it('any single field replaced by any junk value never throws or leaks a bad number', () => {
    for (const [id, row] of entries.filter((_, i) => i % 7 === 0)) {
      for (const field of Object.keys(row)) {
        for (const bad of junk) {
          const fact = catalogFactFromRow({ ...row, [field]: bad }) as unknown as Record<string, unknown>;
          assertSound(fact, `${id}.${field}=${String(bad)}`);
        }
      }
    }
  });

  it('a row with any single field removed never throws', () => {
    for (const [id, row] of entries.filter((_, i) => i % 5 === 0)) {
      for (const field of Object.keys(row)) {
        const { [field]: _gone, ...rest } = row;
        assertSound(catalogFactFromRow(rest) as unknown as Record<string, unknown>, `${id} without ${field}`);
      }
    }
  });

  it('an empty row is an empty, sound fact', () => {
    assertSound(catalogFactFromRow({}) as unknown as Record<string, unknown>, 'empty');
  });

  it('perMillion rejects what is not a usable price', () => {
    for (const bad of ['1', null, undefined, NaN, Infinity, -1e-6, {}, []]) assert.equal(perMillion(bad), undefined, String(bad));
    assert.equal(perMillion(0), undefined, 'a zero price means unpriced');
    assert.equal(perMillion(1e308), undefined, 'an overflowing price is not a price');
    assert.ok(Math.abs(perMillion(2.5e-6)! - 2.5) < 1e-9);
  });
});
