import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { commandTargetsSystemDir } from '../src/tools/bash-security-extract-command-paths.js';

// Regression: `2>/dev/null` made nearly every exploratory command raise the
// "writes to a system directory" prompt, even in auto-allow mode.
describe('commandTargetsSystemDir — benign devices', () => {
  it('does not flag redirects to /dev/null, /dev/stderr, /dev/stdout', () => {
    assert.equal(commandTargetsSystemDir('cd /a && grep -rn "x" y 2>/dev/null | head -20; ls z'), false);
    assert.equal(commandTargetsSystemDir('echo hi > /dev/stderr'), false);
    assert.equal(commandTargetsSystemDir('cat f >/dev/null 2>&1'), false);
  });
  it('still flags real system directories and raw block devices', () => {
    assert.equal(commandTargetsSystemDir('cp a /etc/passwd'), true);
    assert.equal(commandTargetsSystemDir('echo x > /dev/sda'), true);
    assert.equal(commandTargetsSystemDir('rm -rf /usr/lib/foo'), true);
  });
});
