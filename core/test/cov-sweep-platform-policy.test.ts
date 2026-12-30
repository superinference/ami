import * as path from 'node:path';
/**
 * Default-seam arms of the platform helpers (real logger / real PATH resolver)
 * and the macOS plist path list when the OS user cannot be resolved.
 */
import { describe, it, mock, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import { syncBuiltinESMExports } from 'node:module';
import { getPlatform, getSystemDirectories, isNpmFromWindowsPath } from '../src/utils/platform';
import { getMacOSManagedPlistPaths } from '../src/managed-policy-source';

describe('platform default seams', () => {
  it('classifies an unknown id through the default logger', () => {
    assert.equal(getPlatform({ platform: 'sweep-os-1' as NodeJS.Platform }), 'unknown');
  });

  it('falls back to default directories for an unknown platform through the default logger', () => {
    const d = getSystemDirectories({ platform: 'unknown', homedir: '/h', env: {} });
    assert.equal(d.DESKTOP, path.join('/h', 'Desktop'));
  });

  it('resolves npm with the default PATH resolver inside WSL', () => {
    assert.equal(isNpmFromWindowsPath({ isWsl: () => true, env: { PATH: '' } }), false);
  });
});

describe('managed plist paths', () => {
  afterEach(() => { mock.restoreAll(); syncBuiltinESMExports(); });

  it('lists only the device plist when the OS user lookup throws', () => {
    mock.method(os, 'userInfo', () => { throw new Error('no passwd entry'); });
    syncBuiltinESMExports();
    const paths = getMacOSManagedPlistPaths();
    assert.equal(paths.length, 1);
    assert.match(paths[0].path, /^\/Library\/Managed Preferences\/[^/]+\.plist$/);
  });
});
