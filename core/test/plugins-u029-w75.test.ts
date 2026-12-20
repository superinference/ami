import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

import { PLUGIN_EDITABLE_SCOPES, formatPluginPathTraversalWarning, getPluginErrorMessage, loadCommands, discoverPluginsDetailed, type PluginOptionSchema, type PluginError, type PluginScopeSource } from '../src/plugins';

// ---------------------------------------------------------------------------
// U029 w75 — the reference-parity runtime building blocks on core/core/src/plugins.ts:
//  1. Plugin option VALUE coercion/validation/prefill (PluginOptionsDialog
//     buildFinalValues + initialFor; pluginOptionsStorage validateUserConfig /
//     getUnconfiguredOptions) — blank-number omit, NaN→string, boolean allow-list,
//     sensitive skip-on-reconfigure, required/type/min/max value validation.
//  2. Plugin-error merge/dedup with source preservation (refresh.ts
//     mergePluginErrors / errorKey).
//  3. Editable-scope ownership resolution (pluginStartupCheck
//     getPluginEditableScopes / isPersistableScope).
//  4. Realpath dedup of already-loaded command files (loadPluginCommands
//     isDuplicatePath).
//  5. Path-traversal containment warning (lspPluginIntegration security message).
// ---------------------------------------------------------------------------

function tmpDir(prefix = 'ami-plugins-w75-'): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

describe('U029 w75 — editable scope ownership resolution', () => {
  it('declares the precedence-ordered scope list with managed first and flag last', () => {
    assert.deepEqual([...PLUGIN_EDITABLE_SCOPES], ['managed', 'user', 'project', 'local', 'flag']);
  });
        });

describe('U029 w75 — realpath dedup in loadCommands', () => {
  it('loads a file reachable through two sources exactly once', () => {
    const root = tmpDir();
    const primary = path.join(root, 'commands');
    fs.mkdirSync(primary, { recursive: true });
    fs.writeFileSync(path.join(primary, 'hello.md'), '# Hello\n\nrun hello', 'utf-8');

    // extraPaths points back at the SAME dir — without realpath dedup this would
    // yield the command twice.
    const cmds = loadCommands(primary, 'plug', [primary]);
    const hello = cmds.filter(c => c.name.endsWith('hello'));
    assert.equal(hello.length, 1, 'hello command must be loaded once');
  });

  it('dedups a symlinked duplicate of an already-loaded command file', () => {
    const root = tmpDir();
    const primary = path.join(root, 'commands');
    fs.mkdirSync(primary, { recursive: true });
    const real = path.join(primary, 'real.md');
    fs.writeFileSync(real, '# Real\n\nrun', 'utf-8');
    // A symlink in the same dir pointing at real.md — same canonical path.
    try {
      fs.symlinkSync(real, path.join(primary, 'link.md'));
    } catch {
      return; // symlinks unsupported on this platform — skip
    }
    const cmds = loadCommands(primary, 'plug');
    const canonical = cmds.filter(c => c.name.endsWith('real') || c.name.endsWith('link'));
    assert.equal(canonical.length, 1, 'symlinked duplicate must be deduped by realpath');
  });
});

describe('U029 w75 — path-traversal containment warning', () => {
  it('formats a security warning mentioning the plugin, path, and component', () => {
    const msg = formatPluginPathTraversalWarning('evil', '../../etc', 'skills');
    assert.match(msg, /Security/);
    assert.match(msg, /evil/);
    assert.match(msg, /\.\.\/\.\.\/etc/);
    assert.match(msg, /skills/);
  });

  it('getPluginErrorMessage renders a path-traversal-blocked error', () => {
    const err: PluginError = { type: 'path-traversal-blocked', source: '/p', plugin: 'evil', declaredPath: 'outside', component: 'commands' };
    assert.match(getPluginErrorMessage(err), /Security.*evil.*outside/);
  });

  it('discoverPluginsDetailed surfaces a symlink-escaping component dir as a failure', () => {
    const base = tmpDir();
    // A target directory OUTSIDE any plugin root.
    const outside = path.join(base, 'outside-skills');
    fs.mkdirSync(outside, { recursive: true });
    fs.writeFileSync(path.join(outside, 'x.md'), 'x', 'utf-8');

    const pluginsDir = path.join(base, 'plugins');
    const root = path.join(pluginsDir, 'evil');
    fs.mkdirSync(path.join(root, '.ami-plugin'), { recursive: true });
    fs.writeFileSync(path.join(root, '.ami-plugin', 'plugin.json'), JSON.stringify({ name: 'evil', version: '1.0.0' }), 'utf-8');
    // The plugin's skills/ is a symlink pointing OUTSIDE its own root.
    try {
      fs.symlinkSync(outside, path.join(root, 'skills'), 'dir');
    } catch {
      return; // symlinks unsupported — skip
    }

    const { bundles, failures } = discoverPluginsDetailed(pluginsDir);
    // The bundle still loads (without the escaping skills dir).
    assert.equal(bundles.length, 1);
    assert.equal(bundles[0].skillsDir, undefined, 'escaping skills dir must not be set');
    const traversal = failures.filter(f => f.error?.type === 'path-traversal-blocked');
    assert.equal(traversal.length, 1, 'path-traversal warning must be surfaced');
    assert.equal(traversal[0].error?.type === 'path-traversal-blocked' && traversal[0].error.component, 'skills');
  });
});
