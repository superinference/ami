// PowerShell detectors on a bare cmdlet with no arguments, and the read-only
// classifier refusing an allowlisted pipeline a hazard detector flags.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  detectDangerousPowerShellCommand, detectStartProcessElevation, detectUnsafeNewObject, isReadOnlyPowerShellCommand,
} from '../src/tools/powershell-security';

describe('powershell detectors on bare cmdlets', () => {
  it('New-Object / Start-Process with nothing after them are not blocked', () => {
    assert.equal(detectUnsafeNewObject('New-Object').blocked, false);
    assert.equal(detectStartProcessElevation('Start-Process').blocked, false);
  });

  it('a read-only pipeline that invokes a member by name is not auto-allowed', () => {
    for (const c of ['Get-Process | ForEach-Object Kill', 'Get-Process | ForEach-Object -MemberName Kill']) {
      assert.equal(detectDangerousPowerShellCommand(c).blocked, true);
      assert.equal(isReadOnlyPowerShellCommand(c), false);
    }
  });
});
