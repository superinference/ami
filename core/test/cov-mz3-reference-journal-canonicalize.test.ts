// canonicalizePath with no resolvable ancestor at all (the process cwd was
// removed, so even '.' fails realpath): it falls back to the NFC input.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { canonicalizePath } from '../src/reference-journal-persist-positive-capability';

describe('canonicalizePath without any existing ancestor', () => {
  it('returns the NFC-normalized relative path', { skip: process.platform === 'win32' }, () => {
    const prev = process.cwd();
    const gone = fs.mkdtempSync(path.join(os.tmpdir(), 'mz3-cwd-'));
    process.chdir(gone);
    fs.rmdirSync(gone);
    try {
      const nfd = 'café/x';
      assert.equal(canonicalizePath(nfd), nfd.normalize('NFC'));
    } finally {
      process.chdir(prev);
    }
  });
});
