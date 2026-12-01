import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { isTextImportPath } from '../src/memory-is-text-import-path';
import { readFileHeadBounded } from '../src/memory-read-file-head-bounded';
import { WHAT_NOT_TO_SAVE_GUIDANCE } from '../src/memory-taxonomy-guidance';
import { buildAgentMemoryPrompt } from '../src/memory-build-agent-memory-prompt';

describe('memory split chunks', () => {
  it('isTextImportPath refuses libatomic.so.1', () => {
    assert.equal(isTextImportPath('libatomic.so.1'), false);
  });
  it('readFileHeadBounded trims to maxLines', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-mem-'));
    try {
      fs.writeFileSync(path.join(tmp, 'f.txt'), 'a\nb\nc');
      assert.equal(readFileHeadBounded(path.join(tmp, 'f.txt'), 2), 'a\nb');
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });
  it('taxonomy keeps explicit-save gate', () => {
    assert.match(WHAT_NOT_TO_SAVE_GUIDANCE, /explicitly asks you to save/);
  });
  it('buildAgentMemoryPrompt includes feedback type', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-mem-'));
    try {
      assert.match(buildAgentMemoryPrompt('r', 'project', tmp, { HOME: tmp }), /<name>feedback<\/name>/);
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });
});
