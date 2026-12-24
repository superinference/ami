/**
 * Plan mode lets an agent message another agent (send_message changes no file).
 *
 * A teammate spawned with plan_mode_required runs in plan mode. Its send_message was denied,
 * so it could neither send its plan to the lead nor answer a shutdown request.
 * Red without send_message in PLAN_MODE_ALLOWED_TOOLS.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { PermissionManager, PLAN_MODE_ALLOWED_TOOLS } from '../src/permissions';

describe('plan mode and send_message', () => {
  it('allows send_message and still refuses a file write', async () => {
    const pm = new PermissionManager('plan', []);
    assert.equal(await pm.check('send_message', { to: 'team-lead', content: 'plan ready' }), 'allow');
    assert.notEqual(await pm.check('file_write', { file_path: 'x.txt', content: 'x' }), 'allow');
    assert.notEqual(await pm.check('bash', { command: 'touch x' }), 'allow');
  });

  it('the shared list holds only tools that change no file', () => {
    for (const t of ['file_write', 'file_edit', 'bash', 'team_create', 'team_delete', 'task']) {
      assert.equal(PLAN_MODE_ALLOWED_TOOLS.has(t), false, t);
    }
    assert.ok(PLAN_MODE_ALLOWED_TOOLS.has('send_message'));
  });
});
