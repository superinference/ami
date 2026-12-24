import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Profiler } from '../src/profiler';

describe('Profiler edge paths', () => {
  it('timeAsync reports empty data without a getData extractor', async () => {
    const p = new Profiler();
    const phases: Array<Record<string, unknown>> = [];
    assert.equal(await p.timeAsync('op', async () => 7, { onLifecycle: (e) => phases.push(e as never) }), 7);
    assert.deepEqual(phases[1]!.data, {});
  });

  it('toTraceEvents defaults the pid to 1 and honors an explicit pid', () => {
    const p = new Profiler();
    p.mark('start');
    assert.equal(p.toTraceEvents()[0]!.pid, 1);
    assert.equal(p.toTraceEvents({ pid: 9 })[0]!.pid, 9);
  });

  it('getSpan returns the span without its children', () => {
    const p = new Profiler();
    const parent = p.beginSpan('turn' as never, 'parent');
    const child = p.beginSpan('tool' as never, 'child', { parentId: parent.id });
    p.endSpan(child);
    p.endSpan(parent);
    const node = p.getSpan(parent.id)!;
    assert.equal(node.name, 'parent');
    assert.deepEqual(node.children, []);
    assert.equal(p.getSpan('nope'), undefined);
  });

  it('getAll expands an observed histogram', () => {
    const p = new Profiler();
    p.observe('h', 5);
    p.observe('h', NaN);
    assert.equal(p.getAll().h_count, 1);
  });
});
