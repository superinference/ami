import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { notebookEditTool } from '../src/tools/notebook-edit';
import { canonicalizePowerShellCommandName } from '../src/tools/powershell-security';
import type { ToolContext } from '../src/types';

const ws = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'nb-edges-')));
const nb = (cells: number) => JSON.stringify({
  nbformat: 4, nbformat_minor: 5, metadata: {},
  cells: Array.from({ length: cells }, (_, i) => ({ cell_type: 'code', id: `c${i}`, source: `x=${i}`, metadata: {}, outputs: [], execution_count: null })),
});

describe('notebook_edit edge paths', () => {
  it('rejects UNC paths', async () => {
    const r = await notebookEditTool.execute({ notebook_path: '//host/share/a.ipynb', new_source: 'x' }, { cwd: ws } as ToolContext);
    assert.match(r.output, /UNC paths are not allowed/);
  });
  it('rejects a notebook outside the workspace', async () => {
    const other = fs.mkdtempSync(path.join(os.tmpdir(), 'nb-out-'));
    const r = await notebookEditTool.execute({ notebook_path: path.join(other, 'a.ipynb'), new_source: 'x' }, { cwd: ws } as ToolContext);
    assert.match(r.output, /outside the workspace/);
  });
  it('reports a read failure that is not ENOENT', async () => {
    fs.mkdirSync(path.join(ws, 'dir.ipynb'));
    const r = await notebookEditTool.execute({ notebook_path: 'dir.ipynb', new_source: 'x' }, { cwd: ws } as ToolContext);
    assert.equal(r.isError, true);
    assert.match(r.output, /Error reading notebook/);
  });
  it('delete without a selector is refused; out-of-range delete is rejected', async () => {
    const p = path.join(ws, 'one.ipynb');
    fs.writeFileSync(p, nb(1));
    const bad = await notebookEditTool.execute({ notebook_path: 'one.ipynb', new_source: '', edit_mode: 'delete', cell_number: 5 }, { cwd: ws } as ToolContext);
    assert.match(bad.output, /out of range/);
    const none = await notebookEditTool.execute({ notebook_path: 'one.ipynb', new_source: '', edit_mode: 'delete', cell_number: null }, { cwd: ws } as ToolContext);
    assert.match(none.output, /must be specified/);
    assert.equal(JSON.parse(fs.readFileSync(p, 'utf-8')).cells.length, 1);
  });
});

describe('canonicalizePowerShellCommandName', () => {
  it('resolves aliases, strips module prefixes and keeps arguments', () => {
    assert.equal(canonicalizePowerShellCommandName('   ', false), '   ');
    const c = canonicalizePowerShellCommandName('  gci  -Path x', false);
    assert.match(c, /^get-childitem -Path x$/);
    assert.match(canonicalizePowerShellCommandName('Microsoft.PowerShell.Management\\Get-ChildItem', true), /^get-childitem$/);
  });
});
