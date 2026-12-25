import { it } from 'node:test';
import assert from 'node:assert/strict';
import { HeadlessTerminalGrid } from '../src/tools/bash/headless-grid';

it('ED and EL without a parameter erase from the cursor', () => {
  const g = new HeadlessTerminalGrid({ cols: 10, rows: 3 });
  g.write('abcdef\x1b[1;3H\x1b[K');
  assert.equal(g.getPlainText().split('\n')[0], 'ab');
  g.write('\x1b[1;1H\x1b[J');
  assert.equal(g.getPlainText(), '');
});

it('scrollback with a cleared screen is printed alone', () => {
  const g = new HeadlessTerminalGrid({ cols: 10, rows: 2 });
  g.write('one\r\ntwo\r\nthree\r\n\x1b[2J');
  const text = g.getPlainText();
  assert.ok(text.startsWith('one'));
  assert.ok(!text.endsWith('\n'));
});
