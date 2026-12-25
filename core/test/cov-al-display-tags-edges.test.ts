import { test } from 'node:test';
import assert from 'node:assert/strict';
import { extractTag, stripDisplayTags, stripDisplayTagsAllowEmpty, stripInjectedContextTags } from '../src/utils/display-tags.js';

test('extractTag: blank inputs return null', () => {
  assert.equal(extractTag('   ', 'a'), null);
  assert.equal(extractTag('<a>x</a>', '  '), null);
});

test('extractTag: an empty block yields null', () => {
  assert.equal(extractTag('<a></a>', 'a'), null);
});

test('extractTag: a match preceded by an unbalanced closing tag is skipped', () => {
  assert.equal(extractTag('</a><a>y</a>', 'a'), null);
});

test('extractTag: attributes, case and metacharacter tag names', () => {
  assert.equal(extractTag('<A k="v">body</A>', 'a'), 'body');
  assert.equal(extractTag('<a.b>z</a.b>', 'a.b'), 'z');
  assert.equal(extractTag('none here', 'a'), null);
});

test('strip helpers', () => {
  assert.equal(stripDisplayTags('<x>y</x>'), '<x>y</x>');
  assert.equal(stripDisplayTags('<x>y</x>\nhi'), 'hi');
  assert.equal(stripDisplayTagsAllowEmpty('<x>y</x>'), '');
  assert.equal(stripInjectedContextTags('<system-reminder>r</system-reminder>\n<code>k</code>'), '<code>k</code>');
});
