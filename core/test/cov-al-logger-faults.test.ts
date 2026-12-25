/**
 * logger best-effort fault arms via the `fsHooks` seam: failing latest-symlink,
 * failing rotation, failing stderr routing, failing self-heal mkdir, a failing
 * close in readLogTail, a failing diagnostics append, and a data-less diag.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { fsHooks, log, readLogTail, recordDiagnostic, getInMemoryErrors, __resetLoggerForTest, logForDiagnosticsNoPII } from '../src/logger';

const ENV = ['AMI_DEBUG_FILE', 'AMI_DEBUG_LOGS_DIR', 'AMI_DEBUG_SESSION_ID', 'AMI_DEBUG', 'AMI_DEBUG_TO_STDERR', 'AMI_DIAGNOSTICS_FILE', 'AMI_DISABLE_DEBUG_LOG', 'AMI_DEBUG_LOG_LEVEL', 'AMI_DEBUG_COMPONENTS'];
let saved: Record<string, string | undefined> = {};
let dir = '';
const boom = () => { throw new Error('io fault'); };

beforeEach(() => {
  saved = Object.fromEntries(ENV.map((k) => [k, process.env[k]]));
  for (const k of ENV) delete process.env[k];
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-log-al-'));
  process.env.AMI_DEBUG_LOGS_DIR = dir;
  process.env.AMI_DEBUG = '1';
  __resetLoggerForTest();
});
afterEach(() => {
  mock.restoreAll();
  __resetLoggerForTest();
  for (const k of ENV) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
  fs.rmSync(dir, { recursive: true, force: true });
});

describe('logger fault tolerance', () => {
  it('a failing latest symlink never breaks per-session init', () => {
    process.env.AMI_DEBUG_SESSION_ID = 'sess-al';
    mock.method(fsHooks, 'symlinkSync', boom);
    log('t', 'hello');
    assert.equal(fs.existsSync(path.join(dir, 'latest')), false);
  });

  it('rotation of an oversized existing log survives failing unlink and rename', () => {
    mock.method(fsHooks, 'statSync', (() => ({ size: 1024 * 1024 * 1024 })) as never);
    mock.method(fsHooks, 'unlinkSync', boom);
    mock.method(fsHooks, 'renameSync', boom);
    assert.doesNotThrow(() => log('t', 'after rotate'));
  });

  it('stderr routing swallows a failing write', () => {
    process.env.AMI_DEBUG_TO_STDERR = '1';
    mock.method(process.stderr, 'write', boom);
    assert.doesNotThrow(() => log('t', 'to stderr'));
  });

  it('a failing self-heal mkdir defers the line', () => {
    log('t', 'init');
    mock.method(fsHooks, 'appendFileSync', boom);
    mock.method(fsHooks, 'mkdirSync', boom);
    assert.doesNotThrow(() => log('t', 'deferred'));
  });

  it('readLogTail tolerates a failing close', () => {
    const f = path.join(dir, 'x.log');
    fs.writeFileSync(f, 'a\nb\n');
    mock.method(fsHooks, 'closeSync', boom);
    const r = readLogTail({ file: f });
    assert.equal(r.ok, true);
  });

  it('a diagnostics append that fails even after mkdir is swallowed', () => {
    process.env.AMI_DIAGNOSTICS_FILE = path.join(dir, 'diag', 'd.jsonl');
    mock.method(fsHooks, 'appendFileSync', boom);
    assert.doesNotThrow(() => logForDiagnosticsNoPII('warn', 'ev'));
  });

  it('a surfaced diagnostic without data lands in the error ring', () => {
    recordDiagnostic('warn', 'no-data-event');
    assert.ok(getInMemoryErrors().some((e) => e.error === '[diag:warn] no-data-event'));
  });
});
