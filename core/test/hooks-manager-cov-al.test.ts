import { test } from 'node:test';
import assert from 'node:assert/strict';
import { HookManager } from '../src/hooks.ts';

const boom = async () => { throw new Error('hook boom'); };

test('a throwing hook does not break the other hooks of the same event', async () => {
  const hm = new HookManager();
  hm.onSubagentStart(boom as never);
  hm.onSubagentStart(async () => ({ additionalContexts: ['ctx'] }));
  hm.onSubagentStop(boom as never);
  hm.onPostCompact(boom as never);
  hm.onPostCompact(async () => ({ userDisplayMessage: 'shown' }));
  hm.onPermissionDenied(boom as never);
  const start = await hm.executeSubagentStart({ agentId: 'a', agentType: 't' } as never);
  assert.ok(JSON.stringify(start).includes('ctx'));
  await assert.doesNotReject(hm.executeSubagentStop({ agentId: 'a', agentType: 't' } as never));
  const post = await hm.executePostCompact({ trigger: 'auto', summary: 's' } as never);
  assert.ok(JSON.stringify(post).includes('shown'));
  await assert.doesNotReject(hm.executePermissionDenied({ toolName: 'bash', toolInput: {} } as never));
});

test('isInteractive reflects the manager mode', () => {
  const hm = new HookManager();
  assert.equal(hm.isInteractive(), false);
  hm.setInteractive(true);
  assert.equal(hm.isInteractive(), true);
});
