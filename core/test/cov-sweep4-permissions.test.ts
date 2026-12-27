/**
 * PermissionManager: a session write grant clears the policy memo, and a command
 * substitution that cannot be split (here-doc) is judged as a whole.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';

const bash = (command: string) => ({ command });

describe('PermissionManager sweep4', () => {
  it('a granted config write is not answered from a stale memo entry', async () => {
    const p = new PermissionManager('auto-allow', [], ['/repo']);
    p.enableMemo(60_000);
    const write = bash('sed -i s/a/b/ .vscode/settings.json');
    assert.equal(await p.check('bash', write), 'ask');
    p.grantSensitiveConfigWrites('bash', write);
    assert.equal(await p.check('bash', write), 'allow');
  });

  it('judges a here-doc command with a substitution as written', async () => {
    const p = new PermissionManager('auto-allow', [], ['/repo']);
    const verdict = await p.check('bash', bash('cat <<EOF\n$(sed -i s/a/b/ .vscode/settings.json)\nEOF'));
    assert.equal(verdict, 'ask');
  });
});
