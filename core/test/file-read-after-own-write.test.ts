// Reading a file the model just wrote returns its content: there is no earlier read for "File unchanged since last
// read" to point at. In a recorded demo an agent wrote numbers.py, read it, got that stub, and fell back to `cat`.
// A second read, now that a read result exists, is answered with the stub as before.
import { describe, it, after } from 'node:test';
import { peekLSPClient } from '../src/lsp/client';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { fileEditTool } from '../src/tools/file-edit';
import { fileReadTool, FILE_UNCHANGED_STUB } from '../src/tools/file-read';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fr-own-write-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));
const ctx = { cwd: dir, abortSignal: new AbortController().signal, filesRead: new Set<string>() } as never;
const stub = FILE_UNCHANGED_STUB.slice(0, 30);

describe('file_read after the model\'s own write', () => {
  it('returns the content after a create, then the stub on a repeat read', async () => {
    const f = path.join(dir, 'numbers.py');
    await fileEditTool.execute!({ file_path: f, content: 'def add_all(nums):\n    return sum(nums)\n' }, ctx);
    const first = await fileReadTool.execute!({ file_path: f }, ctx);
    assert.ok(!first.output.includes(stub), first.output.slice(0, 200));
    assert.match(first.output, /return sum\(nums\)/);
    const second = await fileReadTool.execute!({ file_path: f }, ctx);
    assert.ok(second.output.includes(stub), 'a repeat read of an unchanged file is deduplicated');
  });

  it('returns the edited content after an edit, not a pointer to the read before it', async () => {
    const f = path.join(dir, 'b.py');
    fs.writeFileSync(f, 'x = 1\n');
    await fileReadTool.execute!({ file_path: f }, ctx);
    await fileEditTool.execute!({ file_path: f, old_string: 'x = 1', new_string: 'x = 2' }, ctx);
    const r = await fileReadTool.execute!({ file_path: f }, ctx);
    assert.match(r.output, /x = 2/);
  });
});

// file_edit/file_read start real language servers through the LSP client
// singleton; stop them so this test process can exit on its own.
after(() => { peekLSPClient()?.shutdown(); });
