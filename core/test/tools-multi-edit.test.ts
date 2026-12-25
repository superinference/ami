import { describe, it, beforeEach, afterEach, after } from 'node:test';
import { peekLSPClient } from '../src/lsp/client';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { fileEditTool } from '../src/tools/file-edit';
import type { ToolContext } from '../src/types';

let tmpDir: string;

function ctx(overrides?: Partial<ToolContext>): ToolContext {
  return {
    cwd: tmpDir,
    abortSignal: new AbortController().signal,
    ...overrides,
  };
}

beforeEach(() => {
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-multi-edit-unit-'));
});

afterEach(() => {
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

// ---------------------------------------------------------------------------
// Tool definition
// ---------------------------------------------------------------------------

describe('fileEditTool – definition', () => {
  it('has the correct name', () => {
    assert.equal(fileEditTool.name, 'file_edit');
  });

  it('is not read-only', () => {
    assert.equal(fileEditTool.isReadOnly, false);
  });

  it('schema requires file_path; edits are optional', () => {
    const req = fileEditTool.inputSchema.required;
    assert.ok(req?.includes('file_path'));
    assert.ok(!req?.includes('edits'));
    assert.ok(fileEditTool.inputSchema.properties && 'edits' in fileEditTool.inputSchema.properties);
  });
});

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

describe('fileEditTool – validation', () => {
  it('rejects empty file_path', async () => {
    const result = await fileEditTool.execute(
      { file_path: '', edits: [{ old_string: 'a', new_string: 'b' }] },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('file_path must not be empty'));
  });

  it('rejects missing edits', async () => {
    const result = await fileEditTool.execute(
      { file_path: path.join(tmpDir, 'f.txt'), edits: [] },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('non-empty array'));
  });

  it('rejects non-array edits', async () => {
    const result = await fileEditTool.execute(
      { file_path: path.join(tmpDir, 'f.txt'), edits: 'not an array' },
      ctx(),
    );
    assert.equal(result.isError, true);
  });

  it('rejects when file does not exist', async () => {
    const result = await fileEditTool.execute(
      { file_path: path.join(tmpDir, 'nonexistent.txt'), edits: [{ old_string: 'a', new_string: 'b' }] },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('Cannot read file'));
  });
});

// ---------------------------------------------------------------------------
// Edits
// ---------------------------------------------------------------------------

describe('fileEditTool – edits', () => {
  it('applies multiple edits successfully', async () => {
    const file = path.join(tmpDir, 'test.ts');
    fs.writeFileSync(file, 'const a = 1;\nconst b = 2;\nconst c = 3;\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [
        { old_string: 'const a = 1;', new_string: 'const a = 10;' },
        { old_string: 'const c = 3;', new_string: 'const c = 30;' },
      ],
    }, ctx());

    assert.ok(!result.isError);
    assert.ok(result.output.includes('2/2 edits applied'));
    const content = fs.readFileSync(file, 'utf-8');
    assert.ok(content.includes('const a = 10;'));
    assert.ok(content.includes('const c = 30;'));
  });

  it('rejects a later edit targeting a previous edit output (Claude substring guard)', async () => {
    // Parity: the reference FileEditTool refuses an edit whose old_string is a substring of
    // an earlier edit's new_string, so edit 1 applies and edit 2 is rejected.
    const file = path.join(tmpDir, 'seq.ts');
    fs.writeFileSync(file, 'AAA\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [
        { old_string: 'AAA', new_string: 'BBB' },
        { old_string: 'BBB', new_string: 'CCC' },
      ],
    }, ctx());

    assert.ok(!result.isError);
    assert.ok(result.output.includes('1/2 edits applied'));
    assert.equal(fs.readFileSync(file, 'utf-8'), 'BBB\n');
  });

  it('reports partial success with failed edits', async () => {
    const file = path.join(tmpDir, 'partial.ts');
    fs.writeFileSync(file, 'alpha\nbeta\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [
        { old_string: 'alpha', new_string: 'ALPHA' },
        { old_string: 'nonexistent', new_string: 'nope' },
      ],
    }, ctx());

    assert.ok(!result.isError); // partial success is not an error
    assert.ok(result.output.includes('1/2 edits applied'));
    assert.ok(result.output.includes('Failed edits'));
  });

  it('skips edits with empty old_string', async () => {
    const file = path.join(tmpDir, 'empty.ts');
    fs.writeFileSync(file, 'content\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [
        { old_string: '', new_string: 'x' },
        { old_string: 'content', new_string: 'replaced' },
      ],
    }, ctx());

    assert.ok(!result.isError);
    assert.ok(result.output.includes('1/2 edits applied'));
  });

  it('skips edits with identical old_string and new_string', async () => {
    const file = path.join(tmpDir, 'identical.ts');
    fs.writeFileSync(file, 'same\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'same', new_string: 'same' }],
    }, ctx());

    assert.equal(result.isError, true);
    assert.ok(result.output.includes('identical'));
  });

  it('fails completely when no edits succeed', async () => {
    const file = path.join(tmpDir, 'nope.ts');
    fs.writeFileSync(file, 'content\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'nonexistent', new_string: 'x' }],
    }, ctx());

    assert.equal(result.isError, true);
    assert.ok(result.output.includes('No edits applied'));
  });

  it('shows "did you mean" hints for failed edits', async () => {
    const file = path.join(tmpDir, 'hints.ts');
    fs.writeFileSync(file, 'const fooBar = 1;\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'const fooBaz = 1;', new_string: 'x' }],
    }, ctx());

    assert.equal(result.isError, true);
    assert.ok(result.output.includes('did you mean'));
  });

  it('handles multiple matches error', async () => {
    const file = path.join(tmpDir, 'dup.ts');
    fs.writeFileSync(file, 'foo\nbar\nfoo\n');

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'foo', new_string: 'baz' }],
    }, ctx());

    assert.equal(result.isError, true);
    assert.ok(result.output.includes('locations'));
  });
});

// ---------------------------------------------------------------------------
// Relative paths
// ---------------------------------------------------------------------------

describe('fileEditTool – relative paths', () => {
  it('resolves relative paths against cwd', async () => {
    const file = path.join(tmpDir, 'rel.ts');
    fs.writeFileSync(file, 'old\n');

    const result = await fileEditTool.execute({
      file_path: 'rel.ts',
      edits: [{ old_string: 'old', new_string: 'new' }],
    }, ctx());

    assert.ok(!result.isError);
    assert.equal(fs.readFileSync(file, 'utf-8'), 'new\n');
  });
});

// ---------------------------------------------------------------------------
// Safety guards (filesRead + hasChanged)
// ---------------------------------------------------------------------------

describe('fileEditTool – safety guards', () => {
  it('blocks a multi-edit when the file was not read (hard read-before-edit)', async () => {
    const file = path.join(tmpDir, 'guarded.ts');
    fs.writeFileSync(file, 'content\n');
    const filesRead = new Set<string>();

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'content', new_string: 'changed' }],
    }, ctx({ filesRead }));

    assert.equal(result.isError, true, 'an unread file must be blocked, not auto-read');
    assert.match(result.output, /must file_read .* before editing it/);
    assert.equal(fs.readFileSync(file, 'utf-8'), 'content\n');
    assert.ok(!filesRead.has(file), 'a blocked edit must not seed filesRead');
  });

  it('allows edit when file is in filesRead', async () => {
    const file = path.join(tmpDir, 'allowed.ts');
    fs.writeFileSync(file, 'content\n');

    const filesRead = new Set<string>();
    filesRead.add(file);

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'content', new_string: 'changed' }],
    }, ctx({ filesRead }));

    assert.ok(!result.isError);
    assert.equal(fs.readFileSync(file, 'utf-8'), 'changed\n');
  });

  it('rejects edit when file has changed since last read', async () => {
    const file = path.join(tmpDir, 'stale.ts');
    fs.writeFileSync(file, 'original\n');
    const stat = fs.statSync(file);

    const { getFileCache } = require('../src/file-cache');
    const cache = getFileCache(tmpDir);
    cache.set(file, 'original\n', stat.mtimeMs);

    const newMtime = stat.mtimeMs + 2000;
    fs.utimesSync(file, Date.now() / 1000, newMtime / 1000);

    const filesRead = new Set<string>();
    filesRead.add(file);

    const result = await fileEditTool.execute({
      file_path: file,
      edits: [{ old_string: 'original', new_string: 'changed' }],
    }, ctx({ filesRead }));

    assert.equal(result.isError, true);
    assert.ok(result.output.includes('modified since'));
  });
});

// file_edit/file_read start real language servers through the LSP client
// singleton; stop them so this test process can exit on its own.
after(() => { peekLSPClient()?.shutdown(); });
