import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';

// The bash tool coerces a string-serialized `dangerouslyDisableSandbox` ("true") to a real
// boolean before it runs (providers often send booleans as strings). The confirmation gate
// must read the flag the same way, otherwise a string "true" runs unsandboxed with no prompt.
describe('dangerouslyDisableSandbox is confirmed however the provider serializes it', () => {
  const cmd = 'which chromium chromium-browser google-chrome';
  const modes = ['auto-allow', 'bypassPermissions', 'acceptEdits', 'ask'] as const;
  for (const mode of modes) {
    for (const flag of [true, 'true', 'TRUE', ' true ']) {
      it(`${mode}: ${JSON.stringify(flag)} asks`, async () => {
        const pm = new PermissionManager(mode, []);
        assert.equal(await pm.check('bash', { command: cmd, dangerouslyDisableSandbox: flag }), 'ask');
      });
    }
  }

  it('deny-all still denies a string "true"', async () => {
    const pm = new PermissionManager('deny-all', []);
    assert.equal(await pm.check('bash', { command: cmd, dangerouslyDisableSandbox: 'true' }), 'deny');
  });

  it('a false-ish flag does not turn a normal auto-allow command into a prompt', async () => {
    const pm = new PermissionManager('auto-allow', []);
    for (const flag of [false, 'false', '', undefined, 0]) {
      assert.equal(await pm.check('bash', { command: cmd, dangerouslyDisableSandbox: flag }), 'allow');
    }
  });

  it('the prompt is attributed to the sandbox override for a string "true" as for a boolean', async () => {
    const pm = new PermissionManager('ask', []);
    const input = { command: cmd, dangerouslyDisableSandbox: 'true' };
    await pm.check('bash', input);
    assert.deepEqual((pm as unknown as { deriveDecisionReason(t: string, i: unknown, d: string): unknown }).deriveDecisionReason('bash', input, 'ask'), { type: 'sandboxOverride' });
  });
});
