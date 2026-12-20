import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { SessionManager, loadMessagesFromTranscriptPath, acquireSessionLock, checkSessionLock, releaseAllSessionLocks, readResumePointer, RESUME_POINTER_FILE } from '../src/session';
import { fsHooks } from '../src/utils/fs-atomic';

let root = '';
let savedData: string | undefined;
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-session-br-'));
  savedData = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
});
afterEach(() => {
  mock.restoreAll();
  releaseAllSessionLocks();
  if (savedData === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = savedData;
  fs.rmSync(root, { recursive: true, force: true });
});

const dir = (name: string) => { const d = path.join(root, name); fs.mkdirSync(d, { recursive: true }); return d; };
const lockFile = (d: string) => path.join(d, '.session.lock');
// Every probe is injected: no PID in these tests is ever looked up on the host.
const deps = (over: Record<string, unknown> = {}) => ({
  isPidAlive: () => true, getProcessCommand: () => 'ami', readProcessStartTimeMs: () => null, now: () => 1_000, isWsl: () => false, ...over,
});

describe('session lock inspection', () => {
  const foreignPid = process.pid + 100_000;

          it('keeps releasing other locks and tolerates an already removed file', () => {
    const a = acquireSessionLock(dir('a'), deps());
    const b = acquireSessionLock(dir('b'), deps());
    assert.ok(a.acquired && b.acquired);
    mock.method(fsHooks, 'unlinkSync', () => { throw new Error('read-only'); });
    assert.doesNotThrow(() => releaseAllSessionLocks());
  });
});

describe('resume pointer', () => {
  it('returns the recording surface only when it is a string', () => {
    const d = dir('resume');
    const id = '0f8fad5b-d9cb-469f-a165-70867728950e';
    for (const [surface, expected] of [['cli', 'cli'], [3, undefined]] as const) {
      fs.writeFileSync(path.join(d, RESUME_POINTER_FILE), JSON.stringify({ sessionId: id, surface }));
      const pointer = readResumePointer(d);
      assert.equal(pointer?.surface, expected);
    }
  });
});

describe('transcripts and listings', () => {
  it('skips blank, scalar and role-less transcript lines', () => {
    const file = path.join(root, 't.jsonl');
    fs.writeFileSync(file, ['', '  ', '5', '[1]', '{"x":1}', '{torn', '{"role":"user","content":"hi"}'].join('\n'));
    assert.deepEqual(loadMessagesFromTranscriptPath(file), [{ role: 'user', content: 'hi' }]);
  });

  it('reads lightweight metadata from a file without messages or timestamps', () => {
    const sm = new SessionManager(dir('ws'));
    const file = path.join(root, 'lite.json');
    fs.writeFileSync(file, JSON.stringify({ id: 'abc', mode: 'coordinator' }));
    assert.equal(sm.readSessionMetaLite(file)?.mode, 'coordinator');
    fs.writeFileSync(file, JSON.stringify({ id: 'abc', mode: 'other', messages: [] }));
    assert.equal(sm.readSessionMetaLite(file)?.mode, undefined);
    const lite = (sm as unknown as { liteEntry(f: string, s?: number): { date: string; preview: string } }).liteEntry(file, undefined);
    assert.equal(lite.date, '');
    assert.equal(lite.preview, '(open to load preview)');
  });

  it('sweeps several stores, skipping broken ones and duplicate ids', () => {
    const entry = { id: 'same', date: '2020-01-01', preview: 'p' };
    mock.method(SessionManager.prototype, 'list', function (this: { sessionDir: string }) {
      if (this.sessionDir.endsWith('broken')) throw new Error('unreadable store');
      return [entry] as never;
    });
    const merged = SessionManager.listAcrossProjects({ dirs: [dir('one'), dir('broken'), dir('two')] });
    assert.equal(merged.length, 1);
  });
});
