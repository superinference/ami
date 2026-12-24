import { test, mock } from 'node:test';
import assert from 'node:assert/strict';
import { getDockerAvailability, _resetDockerAvailableCache, wrapWithDocker } from '../src/tools/docker-sandbox.ts';
import { shellHooks } from '../src/utils/shell.ts';

test('a non-Error probe failure is recorded as text', () => {
  _resetDockerAvailableCache();
  const m = mock.method(shellHooks, 'execSync', () => { throw 'daemon gone'; });
  try {
    const a = getDockerAvailability();
    assert.equal(a.available, false);
    assert.equal(a.detail, 'daemon gone');
  } finally {
    m.mock.restore();
    _resetDockerAvailableCache();
  }
});

test('deny-read paths that do not exist are not mounted', () => {
  const cmd = wrapWithDocker('true', '/tmp', { image: 'img', projectDir: '/tmp', denyReadPaths: ['/no/such/file-al'] } as never);
  assert.ok(!cmd.includes('/no/such/file-al'));
});
