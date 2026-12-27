import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { isReadOnlyPowerShellCommand, isAcceptEditsPowerShellWrite } from '../src/tools/powershell-security';

describe('PowerShell read-only classifier: hazard backstop', () => {
  it('an any-flag read cmdlet carrying the stop-parsing token is not auto-allowed', () => {
    assert.equal(isReadOnlyPowerShellCommand('Select-Object Name'), true);
    assert.equal(isReadOnlyPowerShellCommand('Select-Object --% Name'), false);
    assert.equal(isReadOnlyPowerShellCommand('Get-ChildItem | Sort-Object --%'), false);
  });

  it('a read cmdlet with only common parameters stays auto-allowed', () => {
    assert.equal(isReadOnlyPowerShellCommand('Get-ChildItem -Verbose'), true);
  });

  it('the write classifier still rejects a whitespace-only command', () => {
    assert.equal(isAcceptEditsPowerShellWrite('   '), false);
  });
});
