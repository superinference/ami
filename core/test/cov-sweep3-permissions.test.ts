/**
 * Permission helper edges: PowerShell alias matching on win32 when only the
 * rule (or neither side) changes under canonicalisation, and xargs vetting of
 * a command that does not contain xargs.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { matchBashPattern } from '../src/permissions-bash-command-match';
import { isXargsSafe } from '../src/permissions-safe-command-catalog';

const realPlatform = process.platform;
afterEach(() => { Object.defineProperty(process, 'platform', { value: realPlatform, configurable: true }); });
const asWindows = (): void => { Object.defineProperty(process, 'platform', { value: 'win32', configurable: true }); };

describe('permission helpers sweep3', () => {
  it('matches a canonical cmdlet command against an alias rule on win32', () => {
    asWindows();
    assert.equal(matchBashPattern('rm *', 'remove-item foo', 'deny'), true);
  });

  it('skips the alias pass when neither side is an alias on win32', () => {
    asWindows();
    assert.equal(matchBashPattern('git push *', 'git status', 'allow'), false);
  });

  it('rejects a command with no xargs invocation', () => {
    assert.equal(isXargsSafe('ls -la'), false);
  });
});
