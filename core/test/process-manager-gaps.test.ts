import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { ProcessManager, capStderrTail } from '../src/process-manager';
import { STDERR_TAIL_CAP } from '../src/process-manager-task-predicates';

const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'pmgaps-')));
const managers: ProcessManager[] = [];
after(() => { for (const m of managers) m.cleanup(); fs.rmSync(tmp, { recursive: true, force: true }); });
const pm = () => { const m = new ProcessManager(tmp); managers.push(m); return m; };

describe('capStderrTail', () => {
  it('never starts the kept tail on a lone low surrogate', () => {
    const text = 'a' + '\u{1F600}'.repeat(STDERR_TAIL_CAP / 2);
    const out = capStderrTail(text + 'z');
    assert.ok(out.length < STDERR_TAIL_CAP);
    const first = out.charCodeAt(0);
    assert.ok(!(first >= 0xdc00 && first <= 0xdfff));
  });
});

describe('registered agents', () => {
  it('an idle background agent is flagged in its view', () => {
    const m = pm();
    m.registerAgent('ag1', { command: 'c', description: 'd', outputPath: path.join(tmp, 'ag1.out'), abortFn: () => {} });
    assert.equal(m.markIdle('ag1', true), true);
    assert.equal(m.getAgent('ag1')!.idle, true);
  });
  it('a workflow run is named by its workflow view', () => {
    const m = pm();
    m.registerAgent('wf1', { command: 'c', description: 'nightly', outputPath: path.join(tmp, 'wf1.out'), abortFn: () => {}, kind: 'workflow' } as never);
    assert.equal(typeof m.displayName('wf1'), 'string');
  });
});

describe('spawn output cap', () => {
  it('drops output arriving after the byte cap is reached', async () => {
    const m = pm();
    const id = m.spawn("printf aaaa; printf bbbb >&2; printf cccc", { cwd: tmp, maxOutputBytes: 2, fileMode: false });
    for (let i = 0; i < 100 && m.getStatus(id) === 'running'; i++) await new Promise((r) => setTimeout(r, 50));
    const out = fs.readFileSync(m.get(id)!.outputPath, 'utf8');
    assert.ok(!out.includes('bbbb'));
  });
});
