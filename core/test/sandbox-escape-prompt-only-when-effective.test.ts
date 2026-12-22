// `dangerouslyDisableSandbox` asked for approval even in yolo when there was no sandbox to turn off (AMI_SANDBOX=off,
// `sandbox.enabled: false`, a command the sandbox exempts), and when policy locks the escape hatch so the bash tool
// ignores the flag. It now asks only when the flag would run the command outside a sandbox it would otherwise get.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';

const call = { command: 'curl -s https://example.com', dangerouslyDisableSandbox: true };

function pm(mode: string, opts: { sandboxed?: boolean | null; policy?: Record<string, unknown> } = {}): PermissionManager {
  const m = new PermissionManager(mode as never, []);
  if (opts.policy) m.setSandboxPolicy(opts.policy as never);
  if (opts.sandboxed !== null && opts.sandboxed !== undefined) m.setSandboxEligibilityResolver(() => opts.sandboxed!);
  return m;
}

describe('dangerouslyDisableSandbox prompts only when it turns a sandbox off', () => {
  it('yolo, command would be sandboxed: asks', async () => {
    assert.equal(await pm('auto-allow', { sandboxed: true }).check('bash', call), 'ask');
  });
  it('yolo, no sandbox for this command (sandbox off or exempt): runs', async () => {
    assert.equal(await pm('auto-allow', { sandboxed: false }).check('bash', call), 'allow');
  });
  it('yolo, escape hatch locked by policy (the flag is ignored): runs', async () => {
    assert.equal(await pm('auto-allow', { sandboxed: true, policy: { allowUnsandboxedCommands: false } }).check('bash', call), 'allow');
  });
  it('yolo, container mode: still asks (the flag can open the container network)', async () => {
    assert.equal(await pm('auto-allow', { sandboxed: false, policy: { mode: 'container' } }).check('bash', call), 'ask');
  });
  it('no eligibility resolver (bare manager): still asks', async () => {
    assert.equal(await pm('auto-allow', { sandboxed: null }).check('bash', call), 'ask');
  });
  it('deny-all still denies when the flag takes effect', async () => {
    assert.equal(await pm('deny-all', { sandboxed: true }).check('bash', call), 'deny');
  });
  it('ask mode with no sandbox: judged like the same command without the flag', async () => {
    const withFlag = await pm('ask', { sandboxed: false }).check('bash', call);
    const without = await pm('ask', { sandboxed: false }).check('bash', { command: call.command });
    assert.equal(withFlag, without);
  });
});
