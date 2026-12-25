import { it } from 'node:test';
import assert from 'node:assert/strict';
import * as path from 'path';
import * as os from 'os';
import { DiagnosticTracker } from '../src/lsp/diagnostic-tracking';

const file = path.join(os.tmpdir(), 'cov-al-diag', 'a.ts');
const diag = { message: 'boom', severity: 'error', range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } } };

it('a reset while diagnostics are being fetched treats every result as new', async () => {
  let tracker!: DiagnosticTracker;
  let phase = 0;
  tracker = new DiagnosticTracker({
    getDiagnostics: async () => {
      if (phase === 0) return { uri: `file://${file}`, diagnostics: [] };
      tracker.reset();
      return { uri: `file://${file}`, diagnostics: [diag as never] };
    },
  });
  await tracker.beforeFileEdited(file);
  phase = 1;
  const out = await tracker.getNewDiagnostics();
  assert.equal(out.length, 1);
  assert.equal(out[0].diagnostics[0].message, 'boom');
});

it('a file the source no longer knows reports nothing and keeps an empty baseline', async () => {
  let phase = 0;
  const tracker = new DiagnosticTracker({
    getDiagnostics: async () => (phase === 0 ? { uri: `file://${file}`, diagnostics: [diag as never] } : null),
  });
  await tracker.beforeFileEdited(file);
  phase = 1;
  assert.deepEqual(await tracker.getNewDiagnostics(), []);
  assert.equal(tracker.hasBaseline(file), true);
});

it('eviction keeps at most maxFiles baselines', async () => {
  const tracker = new DiagnosticTracker({ getDiagnostics: async (p) => ({ uri: `file://${p}`, diagnostics: [] }) }, 1);
  await tracker.beforeFileEdited(file);
  await tracker.beforeFileEdited(file + 'x');
  assert.equal(tracker.trackedFileCount, 1);
});
