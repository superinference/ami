import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  permissionGrantTier, isSessionOnlyGrant, summaryAsksEveryTime, withoutAsksEveryTimeNote,
  getRuleBehaviorDescription, permissionPromptToolNoun, createPermissionRequestMessage,
  extractBashCommandText, collectToolInputText, BASH_CLASSIFICATION_RISK,
} from '../src/permissions-permission-prompt-result';

describe('permissions-permission-prompt-result', () => {
  it('grant tiers', () => {
    assert.equal(permissionGrantTier('allow_once'), 'once');
    assert.equal(permissionGrantTier('allow_session'), 'session');
    assert.equal(permissionGrantTier('allow_pattern'), 'always');
    assert.equal(permissionGrantTier('deny'), 'deny');
    assert.equal(permissionGrantTier('cancelled'), 'cancelled');
    assert.equal(isSessionOnlyGrant('allow_session'), true);
    assert.equal(isSessionOnlyGrant('deny'), false);
  });

  it('asks-every-time note', () => {
    assert.equal(summaryAsksEveryTime('a\nAsked every time: x'), true);
    assert.equal(summaryAsksEveryTime(undefined as never), false);
    assert.equal(withoutAsksEveryTimeNote('a\nAsked every time: x\nb'), 'a\nb');
    assert.equal(withoutAsksEveryTimeNote(undefined as never), '');
  });

  it('nouns and behaviors', () => {
    assert.equal(getRuleBehaviorDescription('allow'), 'allowed');
    assert.equal(getRuleBehaviorDescription('deny'), 'denied');
    assert.equal(getRuleBehaviorDescription('ask'), 'asked for confirmation for');
    assert.equal(permissionPromptToolNoun('tool'), 'tool call');
    assert.equal(permissionPromptToolNoun('edit'), 'edit');
    assert.equal(BASH_CLASSIFICATION_RISK.destructive, 'HIGH');
  });

  it('createPermissionRequestMessage covers every reason', () => {
    const m = createPermissionRequestMessage;
    assert.equal(m({ type: 'hardline', description: 'd' }), 'Blocked: d');
    assert.equal(m({ type: 'rule', action: 'deny', ruleValue: 'Bash(rm)', source: 'user' }, 'tool'),
      'Permission rule "Bash(rm)" from user requires denial for this tool call');
    assert.equal(m({ type: 'rule', action: 'ask' }), 'Permission rule requires approval for this command');
    assert.equal(m({ type: 'mode', mode: 'ask' } as never), 'Current permission mode (ask) requires approval for this action');
    assert.equal(m({ type: 'mode', mode: 'ask' } as never, 'read'), 'Current permission mode (ask) requires approval for this read');
    assert.equal(m({ type: 'safetyCheck', check: 'credential', message: 'cred' }), 'cred');
    assert.equal(m({ type: 'classifier' }), 'The safety classifier flagged this action');
    assert.equal(m({ type: 'classifier', name: 'n', reason: 'r' }), 'The safety classifier (n) flagged this action: r');
    assert.equal(m({ type: 'workingDir', path: '/p', reason: 'outside' }), 'outside');
    assert.equal(m({ type: 'hook', hookName: 'h' }), 'Hook "h" requires approval for this action');
    assert.equal(m({ type: 'hook', hookName: 'h', behavior: 'deny', reason: 'no' }, 'edit'), 'Hook "h" denied this edit: no');
    assert.equal(m({ type: 'sandboxOverride' }), 'This action requires permission to bypass the sandbox');
    assert.equal(m({ type: 'other' }), 'This action requires approval');
    assert.equal(m({ type: 'other', message: 'x' }), 'x');
  });

  it('input text extraction', () => {
    assert.equal(extractBashCommandText('ls'), 'ls');
    assert.equal(extractBashCommandText({ command: 'pwd' }), 'pwd');
    assert.equal(extractBashCommandText({ command: 1 }), '');
    assert.equal(extractBashCommandText(null), '');
    assert.equal(extractBashCommandText({}), '');
    assert.equal(collectToolInputText('s'), 's');
    assert.equal(collectToolInputText(null), '');
    assert.equal(collectToolInputText(5), '');
    assert.equal(collectToolInputText({ a: 'x', b: 1, c: 'y' }), 'x\ny');
  });
});
