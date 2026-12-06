import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { notebookEditTool } from '../src/tools/notebook-edit';
import type { ToolContext } from '../src/types';

// Upstream changelog triage 2026-12-06: changing a cell's type left an invalid notebook. Red-green: without the
// change the markdown→code replace kept `attachments` and added no outputs, and code→markdown kept outputs.
let dir: string;
const ctx = (): ToolContext => ({ cwd: dir, abortSignal: new AbortController().signal });
const write = (cells: unknown[]): string => {
  const f = path.join(dir, 'n.ipynb');
  fs.writeFileSync(f, JSON.stringify({ nbformat: 4, nbformat_minor: 5, metadata: {}, cells }));
  return f;
};
const read = (f: string) => JSON.parse(fs.readFileSync(f, 'utf8')).cells[0] as Record<string, unknown>;
beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-nb-')); });
afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));

describe('notebook_edit cell type changes', () => {
  it('refuses markdown→code when the cell has attachments and leaves the file alone', async () => {
    const f = write([{ cell_type: 'markdown', id: 'c1', metadata: {}, source: ['hi'], attachments: { 'a.png': { 'image/png': 'AAA' } } }]);
    const before = fs.readFileSync(f, 'utf8');
    const r = await notebookEditTool.execute({ notebook_path: f, cell_id: 'c1', new_source: 'print(1)', cell_type: 'code', edit_mode: 'replace' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /attachments/);
    assert.equal(fs.readFileSync(f, 'utf8'), before);
  });
  it('markdown→code without attachments gets execution state', async () => {
    const f = write([{ cell_type: 'markdown', id: 'c1', metadata: {}, source: ['hi'] }]);
    const r = await notebookEditTool.execute({ notebook_path: f, cell_id: 'c1', new_source: 'print(1)', cell_type: 'code', edit_mode: 'replace' }, ctx());
    assert.notEqual(r.isError, true, r.output);
    const c = read(f);
    assert.equal(c.cell_type, 'code'); assert.equal(c.execution_count, null); assert.deepEqual(c.outputs, []);
  });
  it('code→markdown drops execution state', async () => {
    const f = write([{ cell_type: 'code', id: 'c1', metadata: {}, source: ['x'], execution_count: 3, outputs: [{ output_type: 'stream' }] }]);
    const r = await notebookEditTool.execute({ notebook_path: f, cell_id: 'c1', new_source: '# note', cell_type: 'markdown', edit_mode: 'replace' }, ctx());
    assert.notEqual(r.isError, true, r.output);
    const c = read(f);
    assert.equal(c.cell_type, 'markdown'); assert.equal('outputs' in c, false); assert.equal('execution_count' in c, false);
  });
  it('a plain code replace still resets its outputs', async () => {
    const f = write([{ cell_type: 'code', id: 'c1', metadata: {}, source: ['x'], execution_count: 3, outputs: [{ output_type: 'stream' }] }]);
    await notebookEditTool.execute({ notebook_path: f, cell_id: 'c1', new_source: 'y', edit_mode: 'replace' }, ctx());
    const c = read(f);
    assert.equal(c.execution_count, null); assert.deepEqual(c.outputs, []);
  });
});
