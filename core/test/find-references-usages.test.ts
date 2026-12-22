// find_references finds where a symbol is used, not only where it is defined. Found in a recorded demo: asked for every
// caller of compute_total in a three-file Python package, the tool answered "Found 1 reference … models.py: compute_total
// (function) - Line 1" — the definition alone — and the agent had to fall back to grep for the import and the call. It
// looked names up fuzzily in the definition index, so `compute` also matched `compute_totals`, and it ignored file_path.
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { lspReferencesTool } from '../src/tools/lsp-diagnostics';
import { WorkspaceIndexer } from '../src/workspace-indexer';
import type { ToolContext } from '../src/types';

let dir: string;
const ctx = (): ToolContext => ({ cwd: dir, abortSignal: new AbortController().signal }) as ToolContext;
const files: Record<string, string> = {
  'pyproject.toml': '[project]\nname = "totals"\n',
  'models.py': 'def compute_total(items):\n    return sum(i["price"] for i in items)\n\ndef compute_totals(groups):\n    return [compute_total(g) for g in groups]\n',
  'service.py': 'from models import compute_total\n\n\ndef get_sample_total():\n    items = [{"price": 1.5}, {"price": 2.5}]\n    return compute_total(items)\n',
  'cli.py': 'from service import get_sample_total\n\nprint(get_sample_total())\n',
  'other/legacy.py': 'class Compute_Total:\n    pass\n\ndef recompute_total():\n    return 0\n',
};
before(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-find-refs-'));
  for (const [rel, text] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
    fs.writeFileSync(path.join(dir, rel), text);
  }
});
after(() => fs.rmSync(dir, { recursive: true, force: true }));

describe('find_references', () => {
  it('lists the definition, the import and every usage, with each line', async () => {
    const r = await lspReferencesTool.execute!({ symbol: 'compute_total' }, ctx());
    assert.equal(r.isError, undefined, r.output);
    assert.match(r.output, /^Found 4 references to "compute_total" across 2 files \(1 definition, 1 import, 2 usages\):/, r.output);
    assert.match(r.output, /models\.py:\n {2}Line 1:5 \(definition, function\): def compute_total\(items\):\n {2}Line 5:13 \(usage\): return \[compute_total\(g\) for g in groups\]/);
    assert.match(r.output, /service\.py:\n {2}Line 1:20 \(import\): from models import compute_total\n {2}Line 6:12 \(usage\): return compute_total\(items\)/);
    assert.deepEqual(r.metadata, { operation: 'find_references', resultCount: 4, fileCount: 2 });
  });

  it('matches the exact name only: no fuzzy, prefix, suffix or case-folded matches', async () => {
    const r = await lspReferencesTool.execute!({ symbol: 'compute_total' }, ctx());
    assert.doesNotMatch(r.output, /compute_totals\(groups\)|recompute_total|Compute_Total|legacy\.py/, r.output);
    const none = await lspReferencesTool.execute!({ symbol: 'compute' }, ctx());
    assert.match(none.output, /^No references found for "compute"/, none.output);
  });

  it('looks only in file_path when given, a file or a directory', async () => {
    const inService = await lspReferencesTool.execute!({ symbol: 'compute_total', file_path: 'service.py' }, ctx());
    assert.match(inService.output, /^Found 2 references to "compute_total" in service\.py across 1 file \(1 import, 1 usage\):/, inService.output);
    assert.doesNotMatch(inService.output, /models\.py/);
    const inOther = await lspReferencesTool.execute!({ symbol: 'recompute_total', file_path: 'other' }, ctx());
    assert.match(inOther.output, /legacy\.py:\n {2}Line 4:5 \(definition, function\): def recompute_total\(\):/, inOther.output);
    const outside = await lspReferencesTool.execute!({ symbol: 'compute_total', file_path: 'other' }, ctx());
    assert.match(outside.output, /^No references found for "compute_total" in other\./, outside.output);
  });

  it('the index lookup puts files that define the name first and stops at the limit', async () => {
    const indexer = new WorkspaceIndexer(dir);
    await indexer.buildIndex();
    const all = indexer.findReferences('compute_total');
    assert.equal(path.basename(all[0]!.filePath), 'models.py');
    assert.deepEqual(all.map((r) => r.kind), ['definition', 'usage', 'import', 'usage']);
    assert.equal(indexer.findReferences('compute_total', { limit: 2 }).length, 2);
    assert.deepEqual(indexer.findReferences('compute_total', { limit: 0 }), []);
    assert.deepEqual(indexer.findReferences('   '), []);
  });

  it('marks require() and JS/TS import lines as imports', async () => {
    const js = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-find-refs-js-'));
    try {
      fs.writeFileSync(path.join(js, 'package.json'), '{"name":"refs"}\n');
      fs.writeFileSync(path.join(js, 'a.ts'), 'export function helper(): number { return 1; }\n');
      fs.writeFileSync(path.join(js, 'b.ts'), "import { helper } from './a';\nconst n = helper();\n");
      fs.writeFileSync(path.join(js, 'c.js'), "const { helper } = require('./a');\nhelper();\n");
      const indexer = new WorkspaceIndexer(js);
      await indexer.buildIndex();
      const kinds = indexer.findReferences('helper').map((r) => `${path.basename(r.filePath)}:${r.line}:${r.kind}`);
      assert.deepEqual(kinds, ['a.ts:1:definition', 'b.ts:1:import', 'b.ts:2:usage', 'c.js:1:import', 'c.js:2:usage']);
    } finally {
      fs.rmSync(js, { recursive: true, force: true });
    }
  });
});
