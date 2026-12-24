import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';

describe('acceptEdits: mv asks first', () => {
  it('asks before mv, which can overwrite or move a file out of the workspace', async () => {
    const pm = new PermissionManager('acceptEdits', []);
    assert.equal(await pm.check('bash', { command: 'mv a.txt b.txt' }), 'ask');
    assert.equal(await pm.check('bash', { command: 'mkdir build && mv a.txt build/' }), 'ask');
  });
  it('still auto-allows mkdir, touch, cp and sed -i', async () => {
    const pm = new PermissionManager('acceptEdits', []);
    for (const command of ['mkdir build', 'touch a.txt', 'cp a.txt b.txt', "sed -i 's/a/b/' a.txt"]) {
      assert.equal(await pm.check('bash', { command }), 'allow', command);
    }
  });
});
