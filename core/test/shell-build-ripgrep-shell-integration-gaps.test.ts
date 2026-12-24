import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { buildSnapshotScript } from '../src/utils/shell-build-ripgrep-shell-integration';

describe('buildSnapshotScript edge paths', () => {
  it('zsh without a user config notes the missing file', () => {
    assert.ok(buildSnapshotScript('/bin/zsh', false).includes('# No user config file to source'));
  });
  it('exports an empty PATH when PATH is unset', () => {
    const prev = process.env.PATH;
    delete process.env.PATH;
    try {
      assert.ok(buildSnapshotScript('/bin/bash', true).includes("export PATH=''"));
    } finally {
      process.env.PATH = prev;
    }
  });
});
