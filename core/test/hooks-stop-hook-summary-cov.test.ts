import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  isHookDecisionClassification, formatHookStoppedContinuation, DEFAULT_STOP_HOOK_PREVENT_REASON,
  formatUserPromptSubmitBlockedMessage, formatUserPromptStoppedMessage, formatStopHookBlockingMessage,
  stopHookInfoLabel,
} from '../src/hooks-stop-hook-summary.ts';

test('decision classification narrowing', () => {
  assert.equal(isHookDecisionClassification('user_temporary'), true);
  assert.equal(isHookDecisionClassification('nope'), false);
  assert.equal(isHookDecisionClassification(3), false);
});

test('stop/prompt message formatters', () => {
  assert.equal(formatHookStoppedContinuation(), DEFAULT_STOP_HOOK_PREVENT_REASON);
  assert.equal(formatHookStoppedContinuation('  '), DEFAULT_STOP_HOOK_PREVENT_REASON);
  assert.equal(formatHookStoppedContinuation(' why '), 'why');
  assert.equal(formatUserPromptSubmitBlockedMessage('x'), 'UserPromptSubmit operation blocked by hook:\nx');
  assert.equal(formatUserPromptStoppedMessage(), 'Operation stopped by hook');
  assert.equal(formatUserPromptStoppedMessage(' r '), 'Operation stopped by hook: r');
  assert.equal(formatStopHookBlockingMessage(' e '), 'Stop hook feedback:\n e ');
});

test('stopHookInfoLabel folds whitespace and caps length', () => {
  assert.equal(stopHookInfoLabel(' a \n  b '), 'a b');
  const long = 'x'.repeat(80);
  const out = stopHookInfoLabel(long);
  assert.equal(out.length, 60);
  assert.ok(out.endsWith('...'));
});
