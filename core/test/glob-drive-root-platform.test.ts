// extractGlobBaseDirectory: the Windows drive-root case, driven through the
// platform parameter so it runs on any host.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { extractGlobBaseDirectory } from '../src/tools/glob';

describe('extractGlobBaseDirectory drive roots', () => {
  it('a bare drive on win32 becomes the drive root', () => {
    assert.deepEqual(extractGlobBaseDirectory('C:/*.txt', 'win32'), { baseDir: 'C:\\', relativePattern: '*.txt' });
  });
  it('a non-drive base on win32 is kept as is', () => {
    assert.deepEqual(extractGlobBaseDirectory('/srv/data/*.txt', 'win32'), { baseDir: '/srv/data', relativePattern: '*.txt' });
  });
  it('a drive-like base on linux is not rewritten', () => {
    assert.deepEqual(extractGlobBaseDirectory('C:/*.txt', 'linux'), { baseDir: 'C:', relativePattern: '*.txt' });
  });
});
