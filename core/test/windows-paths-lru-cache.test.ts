import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { memoizeWithLRU, posixPathToWindowsPath, windowsPathToPosixPath, maybePosixToWindows } from '../src/utils/windows-paths';

describe('memoizeWithLRU cache surface', () => {
  it('has/delete/size/clear and LRU eviction', () => {
    let calls = 0;
    const m = memoizeWithLRU((s) => { calls++; return s.length; }, 2);
    m('a'); m('bb'); m('a'); // refresh a
    assert.equal(calls, 2);
    m('ccc'); // evicts bb
    assert.equal(m.cache.has('bb'), false);
    assert.equal(m.cache.has('a'), true);
    assert.equal(m.cache.size(), 2);
    assert.equal(m.cache.delete('a'), true);
    assert.equal(m.cache.delete('a'), false);
    m.cache.clear();
    assert.equal(m.cache.size(), 0);
  });

  it('converters handle drive roots and UNC', () => {
    assert.equal(posixPathToWindowsPath('/cygdrive/d'), 'D:\\');
    assert.equal(posixPathToWindowsPath('/e'), 'E:\\');
    assert.equal(posixPathToWindowsPath('//srv/share'), '\\\\srv\\share');
    assert.equal(posixPathToWindowsPath('rel/x'), 'rel\\x');
    assert.equal(windowsPathToPosixPath('C:\\'), '/c');
    assert.equal(windowsPathToPosixPath('\\\\s\\h'), '//s/h');
    assert.equal(windowsPathToPosixPath('a\\b'), 'a/b');
    assert.equal(maybePosixToWindows('/c/x', 'win32'), 'C:\\x');
    assert.equal(maybePosixToWindows('/c/x', 'linux'), '/c/x');
  });
});
