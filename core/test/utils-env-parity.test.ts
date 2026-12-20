import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { parseEnvFloat, parseEnvBool } from '../src/utils/env';

// ---------------------------------------------------------------------------
// Additive env-utils parity: float/bool coercion, .env parsing/loading, and
// env waterfall resolution. Every assertion discriminates the new behaviour
// (see the red-green notes in the lane report).
// ---------------------------------------------------------------------------

describe('parseEnvFloat', () => {
  it('parses decimals, separators and scientific notation without truncation', () => {
    assert.equal(parseEnvFloat('3.7', 0), 3.7);
    assert.equal(parseEnvFloat('1_000.5', 0), 1000.5);
    assert.equal(parseEnvFloat('2.5e2', 0), 250);
  });
  it('returns the fallback for undefined / empty / non-finite', () => {
    assert.equal(parseEnvFloat(undefined, 1.5), 1.5);
    assert.equal(parseEnvFloat('', 1.5), 1.5);
    assert.equal(parseEnvFloat('   ', 1.5), 1.5);
    assert.equal(parseEnvFloat('nope', 1.5), 1.5);
    assert.equal(parseEnvFloat('Infinity', 1.5), 1.5);
  });
});

describe('parseEnvBool', () => {
  it('treats the conventional truthy spellings as true', () => {
    for (const v of ['1', 'true', 'TRUE', 'Yes', 'on', 'y', 't', 'enabled', ' On ']) {
      assert.equal(parseEnvBool(v), true, `${v} should be true`);
    }
  });
  it('treats the conventional falsy spellings as false', () => {
    for (const v of ['0', 'false', 'No', 'off', 'n', 'f', 'disabled', '']) {
      assert.equal(parseEnvBool(v), false, `${v} should be false`);
    }
  });
  it('returns the fallback for undefined and unrecognised values', () => {
    assert.equal(parseEnvBool(undefined, true), true);
    assert.equal(parseEnvBool(undefined, false), false);
    assert.equal(parseEnvBool('maybe', true), true);
    assert.equal(parseEnvBool('maybe', false), false);
  });
});

