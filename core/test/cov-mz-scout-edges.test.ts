import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { scoutTool, scoutHooks, clearScoutRepoCache, scoutCloneTimeoutMs, scoutSearchWindow } from '../src/tools/scout';
import type { ToolContext } from '../src/types';

const orig = { ...scoutHooks };
afterEach(() => { Object.assign(scoutHooks, orig); clearScoutRepoCache(); });

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'scout-edges-'));

/** Abort signal whose `aborted` flips to true on the Nth read. */
function ctxAbortOn(n: number): ToolContext {
  let reads = 0;
  const signal = { get aborted() { reads++; return reads >= n; } } as unknown as AbortSignal;
  return { cwd: tmp, abortSignal: signal };
}

function fakeClonedRepo(): void {
  let cloned = false;
  scoutHooks.existsSync = ((p: string) => cloned && !String(p).endsWith('README.md') && !/README|readme/.test(String(p))) as typeof scoutHooks.existsSync;
  scoutHooks.mkdirSync = (() => undefined) as typeof scoutHooks.mkdirSync;
  scoutHooks.execFileSync = ((cmd: string) => {
    if (cmd === 'git') { cloned = true; return ''; }
    throw new Error('grep exit 1');
  }) as typeof scoutHooks.execFileSync;
  scoutHooks.execSync = (() => './a.ts\n') as unknown as typeof scoutHooks.execSync;
}

describe('scout tool edge paths', () => {
  it('returns cancelled when aborted before starting', async () => {
    const r = await scoutTool.execute({ repo: 'o/r' }, ctxAbortOn(1));
    assert.equal(r.isError, true);
    assert.match(r.output, /was cancelled/);
  });

  it('returns cancelled when aborted after cloning', async () => {
    fakeClonedRepo();
    const r = await scoutTool.execute({ repo: 'o/r2' }, ctxAbortOn(2));
    assert.match(r.output, /was cancelled/);
  });

  it('returns cancelled when aborted right before grep', async () => {
    fakeClonedRepo();
    const r = await scoutTool.execute({ repo: 'o/r3', query: 'x' }, ctxAbortOn(3));
    assert.match(r.output, /was cancelled/);
  });

  it('a failing grep yields no search section', async () => {
    fakeClonedRepo();
    const r = await scoutTool.execute({ repo: 'o/r4', query: 'x' }, { cwd: tmp } as ToolContext);
    assert.equal(r.isError, undefined);
    assert.doesNotMatch(r.output, /Search results/);
  });

  it('clone timeout cleans partial dir (rm failure tolerated) and reports timeout', async () => {
    let partial = false;
    scoutHooks.existsSync = (() => partial) as typeof scoutHooks.existsSync;
    scoutHooks.mkdirSync = (() => undefined) as typeof scoutHooks.mkdirSync;
    scoutHooks.rmSync = (() => { throw new Error('busy'); }) as typeof scoutHooks.rmSync;
    scoutHooks.execFileSync = (() => {
      partial = true;
      throw Object.assign(new Error('t'), { code: 'ETIMEDOUT' });
    }) as typeof scoutHooks.execFileSync;
    const r = await scoutTool.execute({ repo: 'o/r5', timeout_ms: 7 }, { cwd: tmp } as ToolContext);
    assert.equal(r.isError, true);
    assert.match(r.output, /timed out after 7ms.*14/);
  });

  it('clone SIGTERM is a timeout too; other errors surface redacted', async () => {
    scoutHooks.existsSync = (() => false) as typeof scoutHooks.existsSync;
    scoutHooks.mkdirSync = (() => undefined) as typeof scoutHooks.mkdirSync;
    scoutHooks.execFileSync = (() => { throw Object.assign(new Error('k'), { signal: 'SIGTERM' }); }) as typeof scoutHooks.execFileSync;
    const r1 = await scoutTool.execute({ repo: 'o/r6' }, { cwd: tmp } as ToolContext);
    assert.match(r1.output, /timed out/);
    scoutHooks.execFileSync = (() => { throw new Error('fatal: https://u:pw@host/x not found'); }) as typeof scoutHooks.execFileSync;
    const r2 = await scoutTool.execute({ repo: 'https://u:pw@host/x' }, { cwd: tmp } as ToolContext);
    assert.equal(r2.isError, true);
    assert.doesNotMatch(r2.output, /pw@/);
    assert.match(r2.output, /not found/);
  });

  it('timeout and search-window resolution', () => {
    assert.equal(scoutCloneTimeoutMs({}, { AMI_SCOUT_CLONE_TIMEOUT_MS: ' 1234 ' }), 1234);
    assert.equal(scoutCloneTimeoutMs({ timeout_ms: -1 }, { AMI_SCOUT_CLONE_TIMEOUT_MS: 'abc' }), 60000);
    assert.equal(scoutCloneTimeoutMs({ timeout_ms: 'x' }, {}), 60000);
    assert.deepEqual(scoutSearchWindow({ limit: 'x', offset: 'y' }), { limit: 20, offset: 0 });
    assert.deepEqual(scoutSearchWindow({ limit: -2, offset: -1 }), { limit: 20, offset: 0 });
    assert.deepEqual(scoutSearchWindow({ limit: 2.7, offset: 3.2 }), { limit: 2, offset: 3 });
  });
});
