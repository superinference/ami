import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { executeBashTool } from '../src/tools/bash-execute.ts';

// Safe by construction: the cwd is a fresh empty temp dir, and the only
// destructive-looking command is blocked before anything is spawned; on Linux
// the Windows path would at worst name a missing relative entry in that dir.
function ctx() {
  return { cwd: fs.mkdtempSync(path.join(os.tmpdir(), 'bx-al-')) } as never;
}

test('a blocked destructive command is refused before running', async () => {
  const c = ctx();
  const r = await executeBashTool({ command: 'rm -rf C:\\Windows' } as never, c);
  assert.equal(r.isError, true);
  assert.match(r.output, /Windows system path/);
  fs.rmSync((c as { cwd: string }).cwd, { recursive: true, force: true });
});

test('an invalid run_in_background value is rejected', async () => {
  const c = ctx();
  const r = await executeBashTool({ command: 'true', run_in_background: 'maybe' } as never, c);
  assert.equal(r.isError, true);
  assert.match(r.output, /run_in_background/);
  fs.rmSync((c as { cwd: string }).cwd, { recursive: true, force: true });
});

test('container mode refuses to run when the sandbox probe is unavailable', async () => {
  const c = ctx() as unknown as { cwd: string };
  const ac = new AbortController();
  ac.abort();
  const r = await executeBashTool({ command: 'true' } as never, { ...c, abortSignal: ac.signal, sandbox: { mode: 'container' } } as never);
  assert.equal(r.isError, true);
  assert.match(r.output, /SANDBOX REQUIRED/);
  fs.rmSync(c.cwd, { recursive: true, force: true });
});
