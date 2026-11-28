/**
 * ProcessManager bookkeeping branches. No process is spawned and no signal is sent:
 * entries are registered as in-process agents or injected with inert stubs, and the
 * liveness/kill seams are replaced.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ProcessManager, procHooks } from '../src/process-manager';

let root = '';
let pm: ProcessManager;
let savedData: string | undefined;
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-pm-br-'));
  savedData = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
  mock.method(procHooks, 'kill', () => { throw new Error('no signals in this test'); });
  pm = new ProcessManager(root);
});
afterEach(() => {
  mock.restoreAll();
  if (savedData === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = savedData;
  fs.rmSync(root, { recursive: true, force: true });
});

type Entry = Record<string, any>;
type Internals = {
  processes: Map<string, Entry>; tasksDir: string; stallTick(id: string, last: number, now?: number): number;
  enforceFileModeOutputCap(id: string): boolean; syncRegistry(): void; finalizeAdopted(id: string): void;
};
const inner = () => pm as unknown as Internals;
const outputFile = (name: string, text = '') => { const f = path.join(root, name); fs.writeFileSync(f, text); return f; };

function inject(id: string, over: Entry = {}): Entry {
  const entry: Entry = {
    taskId: id, pid: 0, command: 'stub', description: id, status: 'running', kind: 'bash', exitCode: null,
    outputPath: outputFile(`${id}.out`), startTime: Date.now(), proc: { pid: 0, kill: () => {} }, outputFd: null, bytesWritten: 3,
    ...over,
  };
  inner().processes.set(id, entry);
  return entry;
}

describe('stall tracking and output caps', () => {
  it('leaves unknown tasks alone and starts the growth clock on first sight', () => {
    assert.equal(inner().stallTick('missing', 12), 12);
    const entry = inject('quiet', { bytesWritten: 3 });
    assert.equal(inner().stallTick('quiet', 3, 5_000), 3);
    assert.equal(entry._lastGrowthAt, 5_000);
  });

  it('falls back to the counted bytes when a file-mode log is gone', () => {
    inject('gone', { _fileMode: true, outputPath: path.join(root, 'nope'), bytesWritten: 9 });
    assert.equal(pm.getOutputSize('gone'), 9);
    assert.equal(inner().enforceFileModeOutputCap('gone'), false);
  });
});

describe('removing finished tasks', () => {
  it('stops adoption polling and closes a still-open descriptor', () => {
    const fd = fs.openSync(outputFile('open.log'), 'a');
    inject('done', { status: 'completed', _adoptPoll: setInterval(() => {}, 60_000), outputFd: fd });
    assert.equal(pm.removeTask('done'), true);
    assert.throws(() => fs.fstatSync(fd));
  });

  it('tolerates a descriptor that is already closed', () => {
    const fd = fs.openSync(outputFile('closed.log'), 'a');
    fs.closeSync(fd);
    inject('a', { status: 'completed', outputFd: fd });
    inject('b', { status: 'completed', outputFd: fd });
    assert.equal(pm.removeTask('a'), true);
    assert.equal(pm.deleteRedundantOutput('b', 0), true);
  });
});

describe('agent control', () => {
  const register = (id: string, extra: Record<string, unknown> = {}) =>
    pm.registerAgent(id, { command: 'agent', description: id, outputPath: outputFile(`${id}.log`), abortFn: () => {}, ...extra } as never);

  it('prunes idle agents but not idle shells', () => {
    inject('shell', { idle: true });
    register('sleepy');
    inner().processes.get('sleepy')!.idle = true;
    assert.deepEqual(pm.pruneIdleAgents().map((t) => t.taskId), ['sleepy']);
  });

  it('reports an interrupt even when aborting the turn throws', () => {
    register('worker');
    inner().processes.get('worker')!.proc = { kill: () => { throw new Error('already aborted'); } };
    let events = 0;
    pm.on('interrupted', () => { events++; });
    assert.equal(pm.interruptAgentTurn('worker'), true);
    assert.equal(events, 1);
  });

  it('exposes the foregrounded abort signal only while a task is foregrounded', () => {
    assert.equal(pm.foregroundedAbortSignal(), undefined);
    const controller = new AbortController();
    register('fg', { abortSignal: controller.signal });
    pm.foregroundTask('fg');
    assert.equal(pm.foregroundedAbortSignal(), controller.signal);
  });

  it('reports progress for an agent that has not counted tokens yet', () => {
    register('fresh');
    const entry = inner().processes.get('fresh')!;
    delete entry.tokenCount;
    delete entry.toolCount;
    const delta = pm.reportProgressDelta('fresh') as unknown as Record<string, number> | undefined;
    assert.ok(delta === undefined || Object.values(delta).every((v) => v !== undefined));
  });
});

describe('output deltas', () => {
  it('reports nothing when the log cannot be read', () => {
    inject('unreadable', { outputPath: path.join(root, 'missing.log') });
    assert.equal(pm.reportOutputDelta('unreadable'), undefined);
  });

  it('trims a delta whose decoded text exceeds the byte budget', () => {
    inject('wide', { outputPath: outputFile('wide.log', 'é'.repeat(10)) });
    const delta = pm.reportOutputDelta('wide', 5)!;
    assert.ok(delta.bytesOmitted > 0);
  });
});

describe('task registry', () => {
  it('ignores a registry that cannot be written', () => {
    inner().tasksDir = path.join(root, 'no-such-dir', 'deeper');
    assert.doesNotThrow(() => inner().syncRegistry());
  });

  it('skips records already tracked and probes the rest through the liveness seam', () => {
    inject('known');
    const probed: number[] = [];
    mock.method(procHooks, 'isAlive', (pid: number) => { probed.push(pid); return false; });
    const record = (taskId: string, pid: number) => ({ taskId, pid, command: 'c', description: 'd', outputPath: outputFile(`${taskId}.reg`), startTime: 1 });
    fs.writeFileSync(path.join(inner().tasksDir, fs.readdirSync(inner().tasksDir).find((f) => f.endsWith('.json')) ?? 'registry.json'), '[]');
    const registry = (pm as unknown as { registryPath(): string }).registryPath();
    fs.writeFileSync(registry, JSON.stringify([record('known', 111), record('orphan', 222)]));
    assert.deepEqual(pm.rescanTasks(), { readopted: 0, reaped: 1 });
    assert.deepEqual(probed, [222]);
  });

  it('does not finalise an adopted task twice', () => {
    inject('final', { status: 'completed' });
    let completions = 0;
    pm.on('complete', () => { completions++; });
    inner().finalizeAdopted('final');
    inner().finalizeAdopted('unknown');
    assert.equal(completions, 0);
  });
});
