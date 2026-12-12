import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { parseAutoModeConfig } from '../src/auto-mode';

describe('parseAutoModeConfig', () => {
  it('keeps every well-typed field', () => {
    assert.deepEqual(parseAutoModeConfig({
      allow: ['read files'], soft_deny: ['push'], environment: ['ci box'],
      model: 'm', twoStageClassifier: 'fast', jsonlTranscript: true,
    }), {
      allow: ['read files'], soft_deny: ['push'], environment: ['ci box'],
      model: 'm', twoStageClassifier: 'fast', jsonlTranscript: true,
    });
  });

  it('accepts each twoStageClassifier form', () => {
    for (const v of [true, false, 'fast', 'thinking'] as const) {
      assert.deepEqual(parseAutoModeConfig({ twoStageClassifier: v }), { twoStageClassifier: v });
    }
  });

  it('drops malformed fields and blank rule entries', () => {
    assert.deepEqual(parseAutoModeConfig({
      allow: ['ok', '', '  ', 3], soft_deny: 'not a list', environment: [],
      model: '  ', twoStageClassifier: 'slow', jsonlTranscript: 'yes',
    }), { allow: ['ok'] });
  });

  it('returns undefined for non-objects and empty blocks', () => {
    for (const v of [undefined, null, 'x', 1, [], {}, { allow: [] }, { model: '' }]) {
      assert.equal(parseAutoModeConfig(v), undefined);
    }
  });
});
