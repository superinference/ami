// validateNewlines: inside a `#` comment, a trailing backslash or a quote is
// comment text, so the newline after it separates commands (bash runs the next
// line on its own).
// Pure checks only; nothing is executed.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { validateNewlines } from '../src/tools/bash-security-strip-heredoc-bodies';

describe('validateNewlines comment continuation', () => {
  it('flags a newline after a comment that ends in a backslash', () => {
    for (const cmd of [
      'echo ok # note \\\ntouch marker',
      '# label \\\ntouch marker',
      'echo ok;# note \\\ntouch marker',
      'echo a \\\n# note \\\ntouch marker',
      "echo hi # it's\ntouch marker #'",
      'echo hi # say "x\ntouch marker #"',
    ]) {
      assert.equal(validateNewlines(cmd).safe, false, JSON.stringify(cmd));
    }
  });

  it('still allows a real word-boundary continuation', () => {
    for (const cmd of [
      'echo a \\\n  b',
      'echo a#b \\\n  c',
      'echo "# not a comment" \\\n  c',
      'echo \\# literal \\\n  c',
      'echo a \\\n',
      "echo 'two\nlines' \"and\nmore\"",
      'echo "a \\\n b"',
    ]) {
      assert.equal(validateNewlines(cmd).safe, true, JSON.stringify(cmd));
    }
  });

  it('flags a mid-word continuation and a blank line after a continuation', () => {
    assert.equal(validateNewlines('tr\\\naceroute').safe, false);
    assert.equal(validateNewlines('echo a \\\n\nb').safe, false);
    assert.equal(validateNewlines('\nb').safe, false);
    assert.equal(validateNewlines('\\\nb').safe, false);
  });
});
