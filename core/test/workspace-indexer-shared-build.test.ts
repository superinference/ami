// A build requested while one runs shares it: the TUI's startup build and the shared indexer's own build used to
// fill the same index twice at once once the TUI started using the shared indexer.
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { WorkspaceIndexer } from '../src/workspace-indexer';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'wi-shared-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));
fs.writeFileSync(path.join(dir, 'package.json'), '{}');
fs.writeFileSync(path.join(dir, 'a.ts'), 'export function alpha() { return 1; }\n');

describe('WorkspaceIndexer build sharing', () => {
  it('returns the running build to a second caller, and starts a new one after it settles', async () => {
    const w = new WorkspaceIndexer(dir);
    const first = w.buildIndexAsync();
    const second = w.buildIndexAsync();
    assert.equal(second, first, 'a build requested mid-build is the same build');
    const result = await first.done;
    assert.ok(result.fileCount >= 1);
    await new Promise((r) => setImmediate(r));
    const third = w.buildIndexAsync();
    assert.notEqual(third, first, 'a later request runs a fresh build');
    await third.done;
  });
});
