import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { deriveTitle, isUsableTitle, sanitizeTitle } from '../src/title-generator-run-aux-query';

describe('session titles: leaked chat-template tokens', () => {
  it('a title that is only template tokens and a role is rejected, so a later turn generates one', () => {
    // A model reply goes through sanitizeTitle, then isUsableTitle (title-generator.ts).
    assert.equal(isUsableTitle(sanitizeTitle('<|im_start|>assistant<|im_end|>')), false);
    assert.equal(isUsableTitle(sanitizeTitle('<|eot_id|>')), false);
    assert.equal(isUsableTitle('assistant'), false);
  });
  it('the tokens are stripped from an otherwise good title', () => {
    assert.equal(deriveTitle('<|im_start|>Fix login bug<|im_end|>'), 'Fix login bug');
    assert.equal(sanitizeTitle('<start_of_turn>Refactor parser</s>'), 'Refactor parser');
    assert.equal(sanitizeTitle('[INST] Add retries [/INST]'), 'Add retries');
  });
  it('keeps ordinary titles, including ones that mention a role word', () => {
    assert.equal(deriveTitle('Explain the user model'), 'Explain the user model');
    assert.equal(sanitizeTitle('Compare a<b and c>d'), 'Compare a<b and c>d');
  });
});
