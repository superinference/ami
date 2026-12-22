// notebook_edit can create a notebook, and its description says where an insert lands. Found in a recorded demo: asked
// to build demo.ipynb in an empty directory, the agent was told "You must read demo.ipynb with file_read before editing
// it" for a file that did not exist, file_edit refused .ipynb files, and it fell back to writing JSON from a python3
// one-liner. It then inserted with cell_number 0 expecting "after cell 0", as the description promised, got the cell
// placed first, and spent six more calls reordering the notebook.
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { notebookEditTool } from '../src/tools/notebook-edit';
import { projectStateDir } from '../src/reference-journal';
import type { ToolContext } from '../src/types';

let dir: string;
let ctx: ToolContext;
beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-nb-create-'));
  ctx = { cwd: dir, abortSignal: new AbortController().signal, filesRead: new Set<string>() } as ToolContext;
});
afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));

const cells = (file: string): Array<{ cell_type: string; source: unknown; id?: string }> => JSON.parse(fs.readFileSync(file, 'utf8')).cells;
const src = (file: string): string[] => cells(file).map((c) => (Array.isArray(c.source) ? c.source.join('') : String(c.source)));

describe('notebook_edit creates a notebook', () => {
  it('an insert into a missing notebook creates it, and later edits need no file_read', async () => {
    const nb = path.join(dir, 'demo.ipynb');
    const first = await notebookEditTool.execute!({ notebook_path: nb, new_source: '# Squares Demo', cell_type: 'markdown', edit_mode: 'insert' }, ctx);
    assert.equal(first.isError, undefined, first.output);
    assert.match(first.output, /^Created the notebook\. Inserted new markdown cell at index 0 /);
    const doc = JSON.parse(fs.readFileSync(nb, 'utf8'));
    assert.equal(doc.nbformat, 4);
    assert.equal(doc.nbformat_minor, 5);
    assert.equal(doc.metadata.kernelspec.name, 'python3');
    assert.ok(cells(nb)[0]!.id, 'nbformat 4.5 cells carry an id');

    const second = await notebookEditTool.execute!({ notebook_path: nb, new_source: 'squares = [i * i for i in range(1, 11)]', cell_type: 'code', edit_mode: 'insert' }, ctx);
    const third = await notebookEditTool.execute!({ notebook_path: nb, new_source: 'total = sum(squares)', cell_type: 'code', edit_mode: 'insert' }, ctx);
    const edit = await notebookEditTool.execute!({ notebook_path: nb, cell_number: 2, new_source: 'total = sum(squares)\nprint(total)' }, ctx);
    for (const r of [second, third, edit]) assert.equal(r.isError, undefined, r.output);
    assert.doesNotMatch(second.output, /^Created/);
    assert.deepEqual(src(nb), ['# Squares Demo', 'squares = [i * i for i in range(1, 11)]', 'total = sum(squares)\nprint(total)']);
  });

  it('takes no pre-edit snapshot of a notebook it creates', async () => {
    const nb = path.join(dir, 'fresh.ipynb');
    await notebookEditTool.execute!({ notebook_path: nb, new_source: 'x = 1', cell_type: 'code', edit_mode: 'insert' }, ctx);
    const history = projectStateDir(dir, 'file-history');
    assert.deepEqual(fs.existsSync(history) ? fs.readdirSync(history).filter((f) => f.startsWith('fresh.ipynb.')) : [], []);
  });

  it('creates missing parent directories', async () => {
    const nb = path.join(dir, 'notebooks', 'analysis', 'a.ipynb');
    const r = await notebookEditTool.execute!({ notebook_path: nb, new_source: 'x = 1', cell_type: 'code', edit_mode: 'insert' }, ctx);
    assert.equal(r.isError, undefined, r.output);
    assert.deepEqual(src(nb), ['x = 1']);
  });

  it('replace or delete on a missing notebook says it is missing and how to create one', async () => {
    const nb = path.join(dir, 'missing.ipynb');
    for (const input of [{ cell_number: 0, new_source: 'x' }, { cell_number: 0, new_source: '', edit_mode: 'delete' }]) {
      const r = await notebookEditTool.execute!({ notebook_path: nb, ...input }, ctx);
      assert.equal(r.isError, true);
      assert.match(r.output, /^Error: Notebook file not found: .*missing\.ipynb\. To create a new notebook, insert its first cell with edit_mode "insert"\.$/);
    }
    assert.equal(fs.existsSync(nb), false);
  });

  it('still asks for a file_read before editing a notebook that exists', async () => {
    const nb = path.join(dir, 'old.ipynb');
    fs.writeFileSync(nb, JSON.stringify({ cells: [], metadata: {}, nbformat: 4, nbformat_minor: 5 }));
    const r = await notebookEditTool.execute!({ notebook_path: nb, new_source: 'x', cell_type: 'code', edit_mode: 'insert' }, ctx);
    assert.equal(r.isError, true);
    assert.match(r.output, /You must read .*old\.ipynb with file_read before editing it/);
  });
});

describe('where an insert lands, as the description says', () => {
  const seed = (nb: string): void => {
    fs.writeFileSync(nb, JSON.stringify({ cells: ['a', 'b'].map((s, i) => ({ cell_type: 'code', source: s, metadata: {}, outputs: [], execution_count: null, id: `c${i}` })), metadata: {}, nbformat: 4, nbformat_minor: 5 }));
    ctx.filesRead!.add(nb);
  };

  it('the description and the cell_number schema say a cell_number insert takes that index', () => {
    const d = notebookEditTool.description;
    assert.match(d, /given cell_number N it becomes cell N/);
    assert.match(d, /given cell_id it goes right after that cell/);
    assert.doesNotMatch(d, /after the selected cell/);
    const props = notebookEditTool.inputSchema.properties as Record<string, { description: string }>;
    assert.match(props.cell_number!.description, /for insert the index the new cell takes/);
    assert.doesNotMatch(props.edit_mode!.description, /AFTER the selected cell \(identified by cell_id\/cell_number\)/);
  });

  it('cell_number N puts the new cell at index N; cell_id puts it after that cell; neither appends', async () => {
    const nb = path.join(dir, 'pos.ipynb');
    seed(nb);
    await notebookEditTool.execute!({ notebook_path: nb, cell_number: 0, new_source: 'first', cell_type: 'code', edit_mode: 'insert' }, ctx);
    assert.deepEqual(src(nb), ['first', 'a', 'b']);
    await notebookEditTool.execute!({ notebook_path: nb, cell_id: 'c0', new_source: 'after-a', cell_type: 'code', edit_mode: 'insert' }, ctx);
    assert.deepEqual(src(nb), ['first', 'a', 'after-a', 'b']);
    await notebookEditTool.execute!({ notebook_path: nb, new_source: 'last', cell_type: 'code', edit_mode: 'insert' }, ctx);
    assert.deepEqual(src(nb), ['first', 'a', 'after-a', 'b', 'last']);
  });
});
