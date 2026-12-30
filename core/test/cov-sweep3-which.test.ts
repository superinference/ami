/**
 * whichSync's subprocess fallback treats a probe that succeeds but prints
 * nothing (whitespace only) as "not found", on POSIX and on win32.
 */
import { describe, it, mock, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import childProcess from 'node:child_process';
import { syncBuiltinESMExports } from 'node:module';
import { whichSync } from '../src/utils/which';

const realPlatform = process.platform;
const realPath = process.env.PATH;

afterEach(() => {
  mock.restoreAll();
  syncBuiltinESMExports();
  Object.defineProperty(process, 'platform', { value: realPlatform, configurable: true });
  process.env.PATH = realPath;
});

function blankProbe(): string[] {
  const seen: string[] = [];
  mock.method(childProcess, 'execFileSync', (file: string) => { seen.push(file); return '  \n'; });
  syncBuiltinESMExports();
  // An empty PATH makes the no-spawn scan miss, so the subprocess probe runs.
  process.env.PATH = '';
  return seen;
}

describe('whichSync blank probe output', () => {
  it('returns null when `command -v` succeeds with no output', { skip: process.platform === 'win32' && 'the POSIX probe' }, () => {
    const seen = blankProbe();
    assert.equal(whichSync('sweep3-no-such-tool'), null);
    assert.deepEqual(seen, ['sh']);
  });

  it('returns null when where.exe succeeds with no output', () => {
    const seen = blankProbe();
    Object.defineProperty(process, 'platform', { value: 'win32', configurable: true });
    assert.equal(whichSync('sweep3-no-such-tool'), null);
    assert.deepEqual(seen, ['where.exe']);
  });
});
