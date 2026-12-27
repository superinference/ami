import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { describeProcessHardening } from '../src/utils/process-hardening';
import { maxCommandLengthFor, MAX_COMMAND_LENGTH, WINDOWS_MAX_COMMAND_LENGTH } from '../src/tools/powershell-parser';

describe('platform seams', () => {
  it('PowerShell command cap: Windows uses its argv-derived cap, other platforms the Unix one', () => {
    assert.equal(maxCommandLengthFor('win32'), WINDOWS_MAX_COMMAND_LENGTH);
    assert.equal(maxCommandLengthFor(process.platform), MAX_COMMAND_LENGTH);
    assert.notEqual(maxCommandLengthFor('linux'), WINDOWS_MAX_COMMAND_LENGTH);
  });

  it('ptrace block is reported active on Linux when a prctl invoker is available', () => {
    const d = describeProcessHardening({ platform: 'linux', env: {}, prctl: () => 0 });
    assert.equal(d.ptrace.ffiAvailable, true);
    assert.equal(d.ptrace.active, true);
    assert.match(d.ptrace.note, /blocks live same-UID ptrace/);
  });

  it('ptrace block stays off when opted out, even with an invoker', () => {
    const d = describeProcessHardening({ platform: 'linux', env: { AMI_DISABLE_PROCESS_HARDENING: '1' }, prctl: () => 0 });
    assert.equal(d.ptrace.ffiAvailable, true);
    assert.equal(d.disabled, true);
    assert.equal(d.ptrace.active, false);
  });

  it('no invoker means no FFI', () => {
    const d = describeProcessHardening({ platform: 'linux', env: {}, prctl: null });
    assert.equal(d.ptrace.ffiAvailable, false);
    assert.equal(d.ptrace.active, false);
  });
});
