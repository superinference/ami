// A file's contents and an edit's old/new text reach the tool as the model wrote them.
// The input sanitizer folded every string with NFKC, stripped format characters and
// trimmed it, so a write of "x² … ½ ™ ＡＢＣ 👨‍👩‍👧\n" landed as "x2 ... 1⁄2 TM ABC 👨👩👧"
// (and without its final newline), and an old_string containing "…" never matched the
// file it came from. Commands, paths and the other fields keep the full treatment.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { sanitizeToolInput } from '../src/tools/input-sanitizer';

const TEXT = 'x² … ½ ™ ＡＢＣ 👨‍👩‍👧 café  \nnaïve, ﬁle, ‌‌Persian ZWNJ,  glyph\n';

describe('verbatim text fields', () => {
  it('keeps file contents and edit text exactly, final newline included', () => {
    const out = sanitizeToolInput({ file_path: '/w/a.md', content: TEXT, old_string: TEXT, new_string: TEXT });
    assert.equal(out.content, TEXT);
    assert.equal(out.old_string, TEXT);
    assert.equal(out.new_string, TEXT);
  });

  it('keeps them inside an edits list and in a notebook cell source', () => {
    const out = sanitizeToolInput({ edits: [{ old_string: 'Wait…', new_string: 'Wait… really\n' }], new_source: 'print("½")\n' });
    assert.deepEqual(out.edits, [{ old_string: 'Wait…', new_string: 'Wait… really\n' }]);
    assert.equal(out.new_source, 'print("½")\n');
  });

  it('still removes NUL, bidi controls and TAG characters from them', () => {
    const tag = String.fromCodePoint(0xE0041, 0xE0042);
    const out = sanitizeToolInput({ content: `a\x00b‮c⁦d${tag}e\n` });
    assert.equal(out.content, 'abcde\n');
  });

  it('leaves the other fields to the full sanitizer', () => {
    const out = sanitizeToolInput({ command: '  ｒｍ​ -rf x  ', file_path: ' /w/a.md ' });
    assert.equal(out.command, 'rm -rf x');
    assert.equal(out.file_path, '/w/a.md');
  });
});
