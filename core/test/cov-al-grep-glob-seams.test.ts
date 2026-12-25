// grep/glob: path diagnostics, an unreadable target, the grep fallback timing out
// with partial output, an aborted search whose kill throws, and a glob runner
// callback delivered twice. Searchers are faked via the module hooks.
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { grepTool, grepHooks, runSearch } from '../src/tools/grep';
import { globTool, globHooks, GLOB_RIPGREP_ENV } from '../src/tools/glob';
import type { ToolContext } from '../src/types';

let tmpDir = '';
const ctx = (o: Partial<ToolContext> = {}): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal, ...o });
const savedGrep = { ...grepHooks };
const savedGlob = { ...globHooks };
const nonRootPosix = process.platform !== 'win32' && process.getuid?.() !== 0;

beforeEach(() => { tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'si-gg-seam-'))); });
afterEach(() => {
  Object.assign(grepHooks, savedGrep);
  Object.assign(globHooks, savedGlob);
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

class FakeChild extends EventEmitter {
  stdout = new EventEmitter();
  stderr = new EventEmitter();
  constructor(private readonly onKill: () => void = () => {}) { super(); }
  kill(): boolean { this.onKill(); return true; }
}

describe('grep path diagnostics', () => {
  it('suggests a similar path for a missing one', async () => {
    fs.mkdirSync(path.join(tmpDir, 'sources'));
    const r = await grepTool.execute({ pattern: 'x', path: path.join(tmpDir, 'sourcez') }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /Did you mean/);
  });
  it('refuses an unreadable directory', async (t) => {
    if (!nonRootPosix) { t.skip('needs non-root posix'); return; }
    const d = path.join(tmpDir, 'locked');
    fs.mkdirSync(d);
    fs.chmodSync(d, 0o000);
    const r = await grepTool.execute({ pattern: 'x', path: d }, ctx());
    fs.chmodSync(d, 0o700);
    assert.equal(r.isError, true);
    assert.match(r.output, /cannot read/);
  });
});

describe('grep fallback timeout and abort', () => {
  it('returns the partial grep output when the fallback grep times out', async () => {
    fs.writeFileSync(path.join(tmpDir, 'a.txt'), 'hit\n');
    grepHooks.timeoutMs = 30;
    grepHooks.killGraceMs = 5;
    grepHooks.sigkillEscalationMs = 5;
    grepHooks.spawn = ((cmd: string) => {
      const child = new FakeChild();
      setImmediate(() => {
        if (cmd === 'grep') child.stdout.emit('data', Buffer.from(`${tmpDir}/a.txt\n`));
        else child.emit('error', Object.assign(new Error('missing'), { code: 'ENOENT' }));
      });
      return child;
    }) as unknown as typeof grepHooks.spawn;
    const r = await grepTool.execute({ pattern: 'hit' }, ctx());
    assert.match(r.output, /a\.txt/);
  });
  it('an already-aborted search settles empty even when kill throws', async () => {
    grepHooks.spawn = (() => new FakeChild(() => { throw new Error('gone'); })) as unknown as typeof grepHooks.spawn;
    const ac = new AbortController();
    ac.abort();
    const out = await runSearch(['x'], 'rg', { cwd: tmpDir, abortSignal: ac.signal }, 0);
    assert.equal(out.output, '');
  });
});

describe('glob', () => {
  it('suggests a similar directory and refuses an unreadable one', async (t) => {
    fs.mkdirSync(path.join(tmpDir, 'components'));
    const r = await globTool.execute({ pattern: '*.ts', path: path.join(tmpDir, 'componentz') }, ctx());
    assert.match(r.output, /Did you mean/);
    if (!nonRootPosix) { t.skip('needs non-root posix'); return; }
    const d = path.join(tmpDir, 'locked');
    fs.mkdirSync(d);
    fs.chmodSync(d, 0o000);
    const u = await globTool.execute({ pattern: '*.ts', path: d }, ctx());
    fs.chmodSync(d, 0o700);
    assert.equal(u.isError, true);
  });
  it('ignores a second callback from the ripgrep runner', async () => {
    fs.writeFileSync(path.join(tmpDir, 'one.ts'), '');
    globHooks.execFileImpl = ((_cmd: string, _args: string[], _opts: unknown, cb: (e: unknown, out: string, err: string) => void) => {
      cb(null, `one.ts\n`, '');
      cb(null, `two.ts\n`, '');
      return new FakeChild();
    }) as unknown as typeof globHooks.execFileImpl;
    const prev = process.env[GLOB_RIPGREP_ENV];
    process.env[GLOB_RIPGREP_ENV] = '1';
    let r;
    try { r = await globTool.execute({ pattern: '*.ts' }, ctx()); } finally {
      if (prev === undefined) delete process.env[GLOB_RIPGREP_ENV]; else process.env[GLOB_RIPGREP_ENV] = prev;
    }
    assert.match(r.output, /one\.ts/);
    assert.equal(r.output.includes('two.ts'), false);
  });
});
