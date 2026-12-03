import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import {
  lookupInstalledModelFact,
  modelFactCandidateKeys,
  replaceInstalledModelFacts,
} from '../src/model-facts';
import { getContextWindow, supportsOneMillionContextBeta } from '../src/model-capabilities';

afterEach(() => replaceInstalledModelFacts({}));

describe('installed model facts', () => {
  it('resolves exact ids, prefixes, aliases, and cycles', () => {
    replaceInstalledModelFacts({
      'claude-opus-4-6': { contextWindow: 1_000_000, maxOutputTokens: 128_000 },
      'alias-model': { aliasOf: 'real-model', contextWindow: 1 },
      'real-model': { contextWindow: 50_000, inputPerMillion: 10, outputPerMillion: 50 },
      'self-alias': { aliasOf: 'self-alias', contextWindow: 10 },
      'cycle-a': { aliasOf: 'cycle-b', contextWindow: 11 },
      'cycle-b': { aliasOf: 'cycle-a', contextWindow: 12 },
      dangling: { aliasOf: 'missing', contextWindow: 13 },
    });
    assert.equal(lookupInstalledModelFact('Claude-Opus-4-6')?.contextWindow, 1_000_000);
    assert.equal(lookupInstalledModelFact('openrouter/anthropic/claude-opus-4-6')?.maxOutputTokens, 128_000);
    assert.equal(lookupInstalledModelFact('us.anthropic.claude-opus-4-6-v1:0')?.contextWindow, 1_000_000);
    assert.equal(lookupInstalledModelFact('alias-model')?.contextWindow, 50_000);
    assert.equal(lookupInstalledModelFact('self-alias')?.contextWindow, 10);
    assert.equal(lookupInstalledModelFact('cycle-a')?.contextWindow, 11);
    assert.equal(lookupInstalledModelFact('dangling')?.contextWindow, 13);
    assert.equal(lookupInstalledModelFact(''), undefined);
    assert.equal(lookupInstalledModelFact('   '), undefined);
    assert.equal(lookupInstalledModelFact(null as unknown as string), undefined);
    assert.equal(getContextWindow('alias-model'), 50_000);
    assert.equal(supportsOneMillionContextBeta('claude-opus-4-6'), true);
    assert.equal(supportsOneMillionContextBeta('real-model'), false);
    assert.equal(supportsOneMillionContextBeta(''), false);
    assert.deepEqual(modelFactCandidateKeys('   '), []);
  });

  it('ignores a non-object fact and falls back when nothing is installed', () => {
    replaceInstalledModelFacts({ bad: null as unknown as { contextWindow: number } });
    assert.equal(lookupInstalledModelFact('bad'), undefined);
    assert.equal(getContextWindow('not-installed'), 128_000);
    assert.equal(supportsOneMillionContextBeta(undefined as unknown as string), false);
  });
});
