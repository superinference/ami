/**
 * grep remaining arms, driven by a fake child process through `grepHooks.spawn`
 * (no real rg/grep is run): output/stderr caps, an EACCES spawn error without
 * a message, a timed-out search with no complete line, and the tool-level
 * "output was cut short" warning on both the rg and grep-fallback paths.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { runSearch, grepHooks, grepTool, MAX_SEARCH_OUTPUT_BYTES } from '../src/tools/grep';
import type { ToolContext } from '../src/types';

type Script = (child: FakeChild) => void;
interface FakeChild extends EventEmitter { stdout: EventEmitter; stderr: EventEmitter; kill: (s?: string) => boolean }

function fake(script: Script): FakeChild {
  const child = new EventEmitter() as FakeChild;
  child.stdout = new EventEmitter();
  child.stderr = new EventEmitter();
  child.kill = () => true;
  setImmediate(() => script(child));
  return child;
}

let tmpDir = '';
const saved = { ...grepHooks };
const ctx = (o: Partial<ToolContext> = {}): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal, ...o });
beforeEach(() => {
  tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'si-grep-al-')));
  fs.writeFileSync(path.join(tmpDir, 'a.txt'), 'needle\n');
  grepHooks.killGraceMs = 5;
  grepHooks.platform = 'linux';
});
afterEach(() => {
  mock.restoreAll();
  Object.assign(grepHooks, saved);
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

const big = () => Buffer.alloc(MAX_SEARCH_OUTPUT_BYTES + 1, 'a');

describe('runSearch caps and errors', () => {
  it('stops buffering stdout past the cap and ignores later chunks', async () => {
    mock.method(grepHooks, 'spawn', () => fake((c) => { c.stdout.emit('data', big()); c.stdout.emit('data', Buffer.from('more')); }) as never);
    const r = await runSearch(['x'], 'rg', ctx(), 0);
    assert.equal(r.outputTruncated, true);
    assert.equal(r.output!.endsWith('more'), false);
  });

  it('caps stderr without killing and ignores later stderr', async () => {
    mock.method(grepHooks, 'spawn', () => fake((c) => {
      c.stderr.emit('data', big());
      c.stderr.emit('data', Buffer.from('later'));
      c.stdout.emit('data', Buffer.from('hit\n'));
      c.emit('close', 2, null);
    }) as never);
    const r = await runSearch(['x'], 'rg', ctx(), 0);
    assert.equal(r.output, 'hit\n');
    assert.ok(r.searchError && !r.searchError.endsWith('later'));
  });

  it('reports an EACCES spawn error that carries no message', async () => {
    mock.method(grepHooks, 'spawn', () => fake((c) => { c.emit('error', { code: 'EACCES' }); }) as never);
    const r = await runSearch(['x'], 'rg', ctx(), 0);
    assert.equal(r.output, null);
    assert.equal(r.searchError, 'rg: EACCES');
  });
});

describe('grep tool', () => {
  const rg = { sandbox: { ripgrep: { command: '/nonexistent/rg' } } } as unknown as Partial<ToolContext>;

  it('a timed-out search whose output has no complete line is an error', async () => {
    grepHooks.timeoutMs = 5;
    mock.method(grepHooks, 'spawn', () => fake((c) => { c.stdout.emit('data', Buffer.from('partial-no-newline')); }) as never);
    const r = await grepTool.execute({ pattern: 'needle' }, ctx(rg));
    assert.equal(r.isError, true);
    assert.match(r.output, /timed out/);
  });

  it('warns that rg output was cut short', async () => {
    const line = `${path.join(tmpDir, 'a.txt')}\n`;
    mock.method(grepHooks, 'spawn', () => fake((c) => { c.stdout.emit('data', Buffer.from(line.repeat(Math.ceil((MAX_SEARCH_OUTPUT_BYTES + 1) / line.length)))); }) as never);
    const r = await grepTool.execute({ pattern: 'needle' }, ctx(rg));
    assert.match(r.output, /was cut short/);
  });

  it('warns that grep-fallback output was cut short', async () => {
    const line = `${path.join(tmpDir, 'a.txt')}\n`;
    mock.method(grepHooks, 'spawn', ((cmd: string) => fake((c) => {
      if (cmd !== 'grep') { c.emit('error', { code: 'ENOENT', message: 'missing' }); return; }
      c.stdout.emit('data', Buffer.from(line.repeat(Math.ceil((MAX_SEARCH_OUTPUT_BYTES + 1) / line.length))));
    })) as never);
    const r = await grepTool.execute({ pattern: 'needle' }, ctx(rg));
    assert.match(r.output, /was cut short/);
  });

  it('a missing search path with no similar sibling has no hint', async () => {
    const r = await grepTool.execute({ pattern: 'x', path: path.join(tmpDir, 'zzzzzz-qqqq') }, ctx(rg));
    assert.equal(r.isError, true);
    assert.doesNotMatch(r.output, /Did you mean/);
  });
});

describe('glob tool', () => {
  it('a missing base directory with no similar sibling has no hint', async () => {
    const { globTool } = await import('../src/tools/glob');
    const r = await globTool.execute({ pattern: '*.txt', path: path.join(tmpDir, 'zzzzzz-qqqq') }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /Directory does not exist/);
    assert.doesNotMatch(r.output, /Did you mean/);
  });
});
