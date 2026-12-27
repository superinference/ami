// The sensitive-path guard still protects the account's ~/.ssh (and the other home secrets) when HOME is unset or
// empty, as it is for a service started without a login environment. It used to return early and treat every home
// path as ordinary.
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as os from 'node:os';
import * as path from 'node:path';
import { isSensitivePath } from '../src/tools/tool-utils-resolve-deepest-existing-ancestor';

const saved = { HOME: process.env.HOME, USERPROFILE: process.env.USERPROFILE };
afterEach(() => {
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
});

describe('isSensitivePath with no HOME', () => {
  it('flags the account home ~/.ssh key and leaves an ordinary file alone', () => {
    process.env.HOME = '';
    delete process.env.USERPROFILE;
    const home = os.userInfo().homedir;
    assert.equal(isSensitivePath(path.join(home, '.ssh', 'id_ed25519')), true);
    assert.equal(isSensitivePath(path.join(home, 'notes', 'todo.txt')), false);
  });
});
