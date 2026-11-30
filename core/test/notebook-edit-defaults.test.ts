/** Notebook edits when the cell selector or cell type is left out. */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { notebookEditTool } from '../src/tools/notebook-edit';
import type { ToolContext } from '../src/types';

const dirs: string[] = [];
afterEach(() => { for (const d of dirs.splice(0)) fs.rmSync(d, { recursive: true, force: true }); });

function notebook(cells: unknown[]) {
  const cwd = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'nb-')));
  dirs.push(cwd);
  const file = path.join(cwd, 'n.ipynb');
  fs.writeFileSync(file, JSON.stringify({ cells, metadata: {}, nbformat: 4, nbformat_minor: 5 }));
  const context = { cwd, abortSignal: new AbortController().signal } as ToolContext;
  const edit = (input: Record<string, unknown>) => notebookEditTool.execute({ notebook_path: file, ...input }, context);
  const read = () => JSON.parse(fs.readFileSync(file, 'utf8')).cells as Array<{ cell_type?: string; source: unknown }>;
  return { edit, read };
}

describe('notebook_edit defaults', () => {
  it('appends an inserted cell when no position is given', async () => {
    const { edit, read } = notebook([{ cell_type: 'code', source: 'a', metadata: {} }]);
    const r = await edit({ edit_mode: 'insert', cell_type: 'markdown', new_source: '# end' });
    assert.notEqual(r.isError, true, r.output);
    assert.deepEqual(read().map((c) => c.cell_type), ['code', 'markdown']);
    assert.match(r.output, /Inserted new markdown/);
  });

  it('inserts the first cell of an empty notebook', async () => {
    const { edit, read } = notebook([]);
    const r = await edit({ edit_mode: 'insert', cell_type: 'code', new_source: 'x = 1' });
    assert.notEqual(r.isError, true, r.output);
    assert.equal(read().length, 1);
  });

  it('lists cells without ids when an id is unknown, and rejects an alias out of range', async () => {
    const { edit } = notebook([{ cell_type: 'code', source: 'a', metadata: {} }]);
    assert.match((await edit({ cell_id: 'nope', new_source: 'b' })).output, /Available cells: 0:\(no id\)/);
    assert.match((await edit({ cell_id: 'cell-7', new_source: 'b' })).output, /cell index 7 .* does not exist/);
  });

  it('keeps going when the replaced cell has no source or type', async () => {
    const { edit, read } = notebook([{ metadata: {} }]);
    const r = await edit({ cell_number: 0, new_source: 'b' });
    assert.notEqual(r.isError, true, r.output);
    assert.equal([read()[0].source].flat().join(''), 'b');
  });
});
