import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { leavesFolder } from '../src/utils/path';
import { describeSymlinkTarget, _toolUtilsHooks } from '../src/tools/tool-utils';

const real = { ..._toolUtilsHooks };
afterEach(() => { Object.assign(_toolUtilsHooks, real); });

describe('leavesFolder', () => {
  it('counts a path on another Windows drive as outside', () => {
    assert.equal(leavesFolder('C:\\work', 'D:\\secrets\\key', path.win32), true);
  });

  it('tells a child from a parent, and keeps a name that starts with two dots', () => {
    for (const p of [path.posix, path.win32]) {
      assert.equal(leavesFolder('/work', '/work', p), false);
      assert.equal(leavesFolder('/work', '/work/..notes', p), false);
      assert.equal(leavesFolder('/work', '/other', p), true);
      assert.equal(leavesFolder('/work', '/', p), true);
    }
  });
});

describe('the symlink warning', () => {
  it('says a link to another drive leaves the working directory', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'leaves-'));
    fs.writeFileSync(path.join(dir, 'file'), 'x');
    const link = path.join(dir, 'link');
    fs.symlinkSync(path.join(dir, 'file'), link);
    _toolUtilsHooks.realpathSync = () => 'D:\\secrets\\key';
    _toolUtilsHooks.path = path.win32;
    const seen = describeSymlinkTarget(link, 'C:\\work');
    assert.equal(seen?.isOutsideCwd, true);
    assert.match(seen!.message, /outside working directory/);
  });
});
