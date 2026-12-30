/** Copying a readable system file into the project is a read, not a write to a system folder. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { commandTargetsSystemDir } from '../src/tools/bash-security';

describe('cp out of a system folder', () => {
  it('does not count as writing there', () => {
    for (const command of ['cp /etc/hosts ./hosts.copy', 'cp /usr/share/dict/words .', 'cp -p /usr/share/zeta/a /usr/share/zeta/b notes/']) {
      assert.equal(commandTargetsSystemDir(command), false, command);
    }
  });

  it('still counts for every other shape', () => {
    for (const command of [
      'cp a /etc/a', 'cp /etc/hosts /etc/hosts.bak', 'cp -t /etc a', 'cp -r /usr/share/zeta out', 'cp -s /etc/hosts h',
      'cp -l /etc/hosts h', 'cp /etc/shadow .', 'cp /etc/../etc/shadow .', 'cp /usr/share/zeta/ .', 'cp /etc/* .',
      'cp /etc/hosts h; rm /etc/hosts', 'cp /etc/hosts h && echo x > /etc/hosts', 'mv /etc/hosts .',
      'ln /etc/hosts h', 'sudo cp a /etc/a',
    ]) {
      assert.equal(commandTargetsSystemDir(command), true, command);
    }
  });
});
