import { aliasTarget } from '../src/model-registry-model-env-toggles';
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  MODEL_SHORT_KEYS,
  MODEL_ALIASES,
  isModelShortKey,
  isModelAlias,
  resolveModelAlias,
} from '../src/model-registry';

describe('model short keys — version-specific selectors', () => {
  it('maps the version-key set to concrete catalog ids', () => {
    assert.equal(MODEL_SHORT_KEYS['opus45'], 'claude-opus-4-5');
    assert.equal(MODEL_SHORT_KEYS['opus46'], 'claude-opus-4-6');
    assert.equal(MODEL_SHORT_KEYS['opus48'], 'claude-opus-4-8');
    assert.equal(MODEL_SHORT_KEYS['sonnet45'], 'claude-sonnet-4-5');
    assert.equal(MODEL_SHORT_KEYS['sonnet46'], 'claude-sonnet-4-6');
    assert.equal(MODEL_SHORT_KEYS['haiku45'], 'claude-haiku-4-5');
  });

  it('isModelShortKey recognizes keys, trimmed + case-insensitively', () => {
    assert.equal(isModelShortKey('opus45'), true);
    assert.equal(isModelShortKey('OPUS45'), true);
    assert.equal(isModelShortKey('  sonnet46  '), true);
    assert.equal(isModelShortKey('opus'), false);
    assert.equal(isModelShortKey('claude-opus-4-5'), false);
    assert.equal(isModelShortKey(''), false);
    assert.equal(isModelShortKey('toString'), false);
    assert.equal(isModelShortKey('constructor'), false);
  });

  it('short keys are disjoint from the bare family aliases', () => {
    for (const k of Object.keys(MODEL_SHORT_KEYS)) {
      assert.equal(isModelAlias(k), false, `${k} should not also be a family alias`);
      assert.equal((MODEL_ALIASES as readonly string[]).includes(k), false);
    }
  });

  it('resolveModelAlias expands short keys to their concrete id', () => {
    assert.equal(resolveModelAlias('opus45'), 'claude-opus-4-5');
    assert.equal(resolveModelAlias('SONNET46'), 'claude-sonnet-4-6');
    assert.equal(resolveModelAlias('  haiku45 '), 'claude-haiku-4-5');
  });

  it('resolveModelAlias resolves family aliases to current catalog defaults', () => {
    assert.equal(resolveModelAlias('opus'), aliasTarget('opus'));
    assert.equal(resolveModelAlias('sonnet'), aliasTarget('sonnet'));
    assert.equal(resolveModelAlias('claude-opus-4-5'), undefined);
    assert.equal(resolveModelAlias('gpt-4o'), undefined);
    assert.equal(resolveModelAlias(''), undefined);
  });
});