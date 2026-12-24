import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { pathTouchesSensitiveSafetyPath, bashCommandTouchesSensitivePath } from '../src/permissions-permission-verdict';

describe('sensitive-path edge cases', () => {
  it('a trailing .ami component is still a sensitive config dir', () => {
    assert.equal(pathTouchesSensitiveSafetyPath('/proj/.ami'), pathTouchesSensitiveSafetyPath('/proj/.ami/'));
  });
  it('a redirect target that is plain is not sensitive; one stripped to nothing is skipped', () => {
    assert.equal(bashCommandTouchesSensitivePath('echo hi > out.txt'), false);
    assert.equal(bashCommandTouchesSensitivePath('echo hi > ")"'), false);
    assert.equal(bashCommandTouchesSensitivePath('cat < .git/config'), true);
  });
});
