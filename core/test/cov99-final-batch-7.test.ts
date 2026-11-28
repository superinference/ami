import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import '../src/permissions';
import { createShellSnapshot, findPowerShell, execCommand, shellHooks } from '../src/utils/shell';

afterEach(() => mock.restoreAll());

describe('shell discovery fallbacks', () => {
  it('labels a plain POSIX shell snapshot without running a shell', () => {
    const run: string[] = [];
    mock.method(shellHooks, 'execFileSync', ((shell: string) => { run.push(shell); return ''; }) as never);
    mock.method(shellHooks, 'existsSync', () => true);
    mock.method(shellHooks, 'mkdirSync', (() => undefined) as never);
    const snapshot = createShellSnapshot('/opt/posix/dash');
    assert.deepEqual(run, ['/opt/posix/dash']);
    assert.match(snapshot!, /snapshot-sh-/);
  });

  it('finds no PowerShell when the lookup prints nothing', () => {
    const saved = { ...process.env };
    for (const key of Object.keys(process.env)) if (/POWERSHELL|PWSH/i.test(key)) delete process.env[key];
    try {
      mock.method(shellHooks, 'execFileSync', (() => '\n') as never);
      assert.equal(findPowerShell(), null);
    } finally { Object.assign(process.env, saved); }
  });
});

describe('full output persistence', () => {
  it('stops writing once the persisted limit is used up', { skip: process.platform === 'win32' }, async () => {
    mock.method(shellHooks, 'getMaxPersistedOutputBytes', () => 0);
    let writes = 0;
    mock.method(shellHooks, 'writeSync', (() => { writes++; return 0; }) as never);
    const result = await execCommand('echo hello', { cwd: process.cwd(), persistFullOutput: true } as never);
    assert.match(JSON.stringify(result), /hello/);
    assert.equal(writes, 0);
  });
});
