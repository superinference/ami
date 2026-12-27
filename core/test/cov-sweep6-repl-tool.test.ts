import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import { filterReplOnlyTools, runReplCode, REPL_MODE_ENV } from '../src/tools/repl-tool';
import type { ToolContext } from '../src/types';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

// The REPL sandbox has no timers; a loop of read-only globs in an empty temp dir does real I/O, so a short
// timeout or an abort lands before the block finishes.
const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'repl-race-'));
const SLOW = `for (let i = 0; i < 400; i++) await glob({ pattern: '*', path: ${JSON.stringify(dir)} });`;

const ctx = (signal?: AbortSignal) => ({ cwd: dir, abortSignal: signal } as unknown as ToolContext);

describe('runReplCode races the code against its timeout and abort', () => {
  it('a block that finishes after the timeout fired keeps the timeout error', async () => {
    const result = await runReplCode(`${SLOW} return 1;`, ctx(), 5);
    assert.equal(result.isError, true);
    assert.match(result.output, /exceeded 5ms/);
    // Let the late completion arrive: it must not change anything or throw.
    await runReplCode(SLOW, ctx(), 60_000);
  });

  it('a block that fails after an abort keeps the abort error', async () => {
    const ac = new AbortController();
    const run = runReplCode(`${SLOW} throw new Error('late');`, ctx(ac.signal), 60_000);
    setTimeout(() => ac.abort(), 2);
    const result = await run;
    assert.match(result.output, /REPL execution aborted/);
    await runReplCode(SLOW, ctx(), 60_000);
  });
});

describe('filterReplOnlyTools', () => {
  it('reads the process environment when no env is passed', () => {
    const before = process.env[REPL_MODE_ENV];
    delete process.env[REPL_MODE_ENV];
    try {
      const tools = [{ name: 'repl' }, { name: 'bash' }];
      assert.deepEqual(filterReplOnlyTools(tools), tools);
    } finally {
      if (before !== undefined) process.env[REPL_MODE_ENV] = before;
    }
  });
});

after(() => fs.rmSync(dir, { recursive: true, force: true }));
