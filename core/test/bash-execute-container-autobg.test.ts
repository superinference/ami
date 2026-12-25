// executeBashTool: a real container run without an explicit projectDir (the cwd
// is mounted instead), and an auto-backgrounded command with file-mode output.
// Safe by construction: the container only runs `echo` in a fresh empty temp dir with no network, and the auto-background
// case hands its command to a fake process manager that never spawns anything.
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { executeBashTool } from '../src/tools/bash-execute.ts';
import { getDockerAvailability } from '../src/tools/docker-sandbox.ts';
import { BASH_OUTPUT_FILE_MODE_ENV } from '../src/tools/bash-strip-redundant-cd-prefix.ts';

const dirs: string[] = [];
const mk = () => { const d = fs.mkdtempSync(path.join(os.tmpdir(), 'bx-ct-')); dirs.push(d); return d; };
const savedFileMode = process.env[BASH_OUTPUT_FILE_MODE_ENV];
after(() => {
  if (savedFileMode === undefined) delete process.env[BASH_OUTPUT_FILE_MODE_ENV];
  else process.env[BASH_OUTPUT_FILE_MODE_ENV] = savedFileMode;
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

test('container mode with no projectDir runs in the cwd mount', async () => {
  // Docker is mandatory for the test suite; fail loudly rather than skip.
  assert.equal(getDockerAvailability().available, true, 'docker must be reachable for container tests');
  const cwd = mk();
  const r = await executeBashTool(
    { command: 'echo container-ok', timeout: 120000 } as never,
    { cwd, sandbox: { mode: 'container', image: 'node:26', allowNetwork: false } } as never,
  );
  assert.notEqual(r.isError, true, r.output);
  assert.match(r.output, /container-ok/);
});

test('an auto-backgrounded command keeps file mode', async () => {
  process.env[BASH_OUTPUT_FILE_MODE_ENV] = '1';
  let opts: { description?: string; fileMode?: boolean } = {};
  const pm = {
    spawn: (_cmd: string, o: typeof opts) => { opts = o; return 'bg-1'; },
    get: () => ({ pid: 4242 }),
  };
  const r = await executeBashTool(
    { command: 'tail -f /dev/null', timeout: 400 } as never,
    { cwd: mk(), processManager: pm } as never,
  );
  assert.notEqual(r.isError, true, r.output);
  assert.match(r.output, /bg-1/);
  assert.equal(opts.description, '[auto-bg] tail -f /dev/null');
  assert.equal(opts.fileMode, true);
});
