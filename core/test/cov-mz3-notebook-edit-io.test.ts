// notebook_edit I/O races: the notebook vanishes between the existence check and
// the read, and the final rename fails after the temp file was written.
import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { notebookEditTool } from '../src/tools/notebook-edit';
import type { ToolContext } from '../src/types';

const ws = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'mz3-nb-')));
const nb = JSON.stringify({
  nbformat: 4, nbformat_minor: 5, metadata: {},
  cells: [{ cell_type: 'code', id: 'c0', source: 'x=0', metadata: {}, outputs: [], execution_count: null }],
});

afterEach(() => mock.restoreAll());

describe('notebook_edit I/O failures', () => {
  it('reports "not found" when the notebook disappears before it is read', async () => {
    fs.writeFileSync(path.join(ws, 'gone.ipynb'), nb);
    mock.method(fs.promises, 'readFile', async () => {
      throw Object.assign(new Error('ENOENT: no such file or directory'), { code: 'ENOENT' });
    });
    const r = await notebookEditTool.execute({ notebook_path: 'gone.ipynb', new_source: 'y', cell_number: 0 }, { cwd: ws, detachedMode: true } as ToolContext);
    assert.equal(r.isError, true);
    assert.match(r.output, /Notebook file not found/);
  });

  it('removes the temp file and reports the error when the rename fails', async () => {
    const p = path.join(ws, 'keep.ipynb');
    fs.writeFileSync(p, nb);
    mock.method(fs.promises, 'rename', async () => { throw new Error('EXDEV: cross-device'); });
    const r = await notebookEditTool.execute({ notebook_path: 'keep.ipynb', new_source: 'y', cell_number: 0 }, { cwd: ws, detachedMode: true } as ToolContext);
    assert.equal(r.isError, true);
    assert.match(r.output, /Error writing notebook: EXDEV/);
    assert.equal(fs.readFileSync(p, 'utf8'), nb);
    assert.deepEqual(fs.readdirSync(ws).filter((f) => f.endsWith('.tmp')), []);
  });
});
