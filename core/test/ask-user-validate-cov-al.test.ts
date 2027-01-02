import { test } from 'node:test';
import assert from 'node:assert/strict';
import { validateAskUserQuestionInput, ASK_USER_MAX_RESULT_CHARS } from '../src/tools/ask-user.ts';

const opts = [{ label: 'a' }, { label: 'b' }];

test('result cap comes from the tool definition', () => {
  assert.equal(ASK_USER_MAX_RESULT_CHARS, 100_000);
});

test('option-count and header errors name an unnamed question as empty', () => {
  // The top-level question stands in for a listed one that has none of its own.
  assert.match(String(validateAskUserQuestionInput({ question: 'top', questions: [{ options: [{ label: 'a' }] }] } as never)), /Question "" must have/);
  assert.match(String(validateAskUserQuestionInput({ question: 'top', questions: [{ header: 'x'.repeat(20), options: opts }] } as never)), /Question "" header/);
});

test('multiSelect with previews on options only is rejected; html preview without options is fine', () => {
  const r = validateAskUserQuestionInput({ questions: [{ question: 'q', multiSelect: true, options: [{ label: 'a', preview: 'p' }, { label: 'b' }] }] } as never);
  assert.notEqual(r, null);
  assert.equal(validateAskUserQuestionInput({ questions: [{ question: 'q', previewFormat: 'html' }] } as never), null);
  assert.equal(validateAskUserQuestionInput({ questions: [{ question: 'q', multiSelect: true }] } as never), null);
});
