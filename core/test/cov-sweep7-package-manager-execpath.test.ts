// The default execPath hook falls back to argv[0], then to '', when Node reports no executable path.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { packageManagerHooks } from '../src/package-manager';

function withProcess(execPath: string, argv0: string | undefined, run: () => void): void {
  const savedExec = process.execPath;
  const savedArgv = process.argv;
  process.execPath = execPath;
  process.argv = argv0 === undefined ? [] : [argv0, ...savedArgv.slice(1)];
  try { run(); } finally { process.execPath = savedExec; process.argv = savedArgv; }
}

describe('packageManagerHooks.execPath fallbacks', () => {
  it('uses argv[0] when execPath is empty', () => {
    withProcess('', '/opt/zeta/bin/node', () => assert.equal(packageManagerHooks.execPath(), '/opt/zeta/bin/node'));
  });
  it('returns an empty string when neither is known', () => {
    withProcess('', undefined, () => assert.equal(packageManagerHooks.execPath(), ''));
  });
});
