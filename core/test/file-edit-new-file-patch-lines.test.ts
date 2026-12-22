// A new file ending in a newline showed one extra, empty "+" row in its patch: the empty
// element after the final newline was rendered as a line, so the patch said "+1,2" over
// three added rows and the TUI's stat read +3 for a two-line file.
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { fileEditTool } from '../src/tools/file-edit';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fe-newpatch-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));
const ctx = () => ({ cwd: dir, abortSignal: new AbortController().signal, filesRead: new Set<string>() }) as never;
const addedRows = (patch: string) => patch.split('\n').filter((l) => l.startsWith('+') && !l.startsWith('+++'));

describe('new-file patch', () => {
  it('shows one row per line, not the final newline', async () => {
    const r = await fileEditTool.execute!({ file_path: path.join(dir, 'a.txt'), old_string: '', new_string: 'alpha\nbeta\n' }, ctx());
    assert.deepEqual(addedRows(r.output), ['+alpha', '+beta']);
    assert.match(r.output, /@@ -0,0 \+1,2 @@/);
  });

  it('keeps the last line of a file without a final newline', async () => {
    const r = await fileEditTool.execute!({ file_path: path.join(dir, 'b.txt'), content: 'one\ntwo' }, ctx());
    assert.deepEqual(addedRows(r.output), ['+one', '+two']);
  });
});
