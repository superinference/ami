import { describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { WorkspaceIndexer, collectGitignoreGlobs, indexerHooks } from '../src/workspace-indexer';

describe('workspace indexer remaining arms', () => {
  it('skips a nested .gitignore that cannot be read', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sw2-wi-'));
    try {
      fs.mkdirSync(path.join(dir, 'pkg'));
      fs.writeFileSync(path.join(dir, 'pkg', '.gitignore'), 'build/\n');
      const g = mock.method(indexerHooks, 'glob', async () => ['gone/.gitignore', 'pkg/.gitignore']);
      try {
        const globs = await collectGitignoreGlobs(dir, []);
        assert.ok(globs.some((x) => x.includes('pkg/') && x.includes('build')), globs.join(','));
        assert.ok(!globs.some((x) => x.includes('gone')));
      } finally { g.mock.restore(); }
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });

  it('findReferences skips an indexed file removed since the build', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sw2-wi-'));
    try {
      fs.writeFileSync(path.join(dir, 'pyproject.toml'), '[project]\nname = "z"\n');
      fs.writeFileSync(path.join(dir, 'a.py'), 'def zeta_fn():\n    pass\n');
      fs.writeFileSync(path.join(dir, 'b.py'), 'zeta_fn()\n');
      const ix = new WorkspaceIndexer(dir);
      await ix.buildIndex();
      fs.rmSync(path.join(dir, 'b.py'));
      const refs = ix.findReferences('zeta_fn');
      assert.deepEqual(refs.map((r) => [path.basename(r.filePath), r.kind]), [['a.py', 'definition']]);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
});
