import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { linkDirectory } from '../src/utils/path';

/** The link type asked for when linking to `target`. */
function typeFor(target: string): string | undefined {
  let seen: string | undefined;
  linkDirectory(target, 'link', (_t, _l, type) => { seen = type; });
  return seen;
}

describe('linkDirectory', () => {
  it('asks Windows for a junction, which needs no special rights', () => {
    assert.equal(typeFor('C:\\plugins\\mine'), 'junction');
  });

  it('asks for a symlink to a network share, which a junction cannot reach', () => {
    assert.equal(typeFor('\\\\server\\share\\mine'), 'dir');
  });

  it('links a directory on this system', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'link-dir-'));
    fs.mkdirSync(path.join(dir, 'target'));
    fs.writeFileSync(path.join(dir, 'target', 'file'), 'x');
    linkDirectory(path.join(dir, 'target'), path.join(dir, 'link'));
    assert.equal(fs.readFileSync(path.join(dir, 'link', 'file'), 'utf8'), 'x');
  });
});
