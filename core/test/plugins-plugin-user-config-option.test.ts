import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  validateComponentPathString, validateComponentPathField, validatePluginRequirements, validatePluginSettings,
  validatePluginAuthor, validateManifestDependencies, validateCommandsMetadata, validateUserConfig,
  isValidUserConfigDefault, PLUGIN_OPTIONS_FILE,
} from '../src/plugins-plugin-user-config-option';
import type { PluginValidationIssue } from '../src/plugins-plugin-user-config-option';

const paths = (fn: (e: PluginValidationIssue[]) => void): string[] => { const e: PluginValidationIssue[] = []; fn(e); return e.map((x) => x.path); };

describe('plugins-plugin-user-config-option', () => {
  it('component paths', () => {
    assert.deepEqual(paths((e) => validateComponentPathString('l', '/abs', e)), ['l']);
    assert.deepEqual(paths((e) => validateComponentPathString('l', 'a\\..\\b', e)), ['l']);
    assert.deepEqual(paths((e) => validateComponentPathString('l', 'a/b', e)), []);
    assert.deepEqual(paths((e) => validateComponentPathField('f', '../x', e)), ['f']);
    const e: PluginValidationIssue[] = [];
    validateComponentPathField('f', ['ok', 1, [], '/abs'], e);
    assert.deepEqual(e.map((x) => x.path), ['f[1]', 'f[2]', 'f[3]']);
    assert.match(e[1]!.message, /got array/);
    assert.deepEqual(paths((e) => validateComponentPathField('f', { a: { source: '../x' }, b: { source: 1 }, c: [], d: null }, e)), ['f.a.source']);
    assert.deepEqual(paths((e) => validateComponentPathField('f', 5, e)), []);
  });

  it('requirements and settings', () => {
    assert.deepEqual(paths((e) => validatePluginRequirements(undefined, e)), []);
    assert.deepEqual(paths((e) => validatePluginRequirements([], e)), ['requires']);
    assert.deepEqual(paths((e) => validatePluginRequirements(null, e)), ['requires']);
    assert.deepEqual(paths((e) => validatePluginRequirements({ platform: ['linux'], env: 'X', bin: [1] }, e)), ['requires.env', 'requires.bin']);
    const w: PluginValidationIssue[] = [];
    assert.deepEqual(paths((e) => validatePluginSettings(undefined, e, w)), []);
    assert.deepEqual(paths((e) => validatePluginSettings('x', e, w)), ['settings']);
    assert.deepEqual(paths((e) => validatePluginSettings({ agent: 1, other: true }, e, w)), ['settings.agent']);
    assert.deepEqual(w.map((x) => x.path), ['settings.other']);
    assert.deepEqual(paths((e) => validatePluginSettings({ agent: 'a' }, e, [])), []);
  });

  it('author', () => {
    assert.deepEqual(paths((e) => validatePluginAuthor(undefined, e)), []);
    assert.deepEqual(paths((e) => validatePluginAuthor(' ', e)), ['author']);
    assert.deepEqual(paths((e) => validatePluginAuthor('me', e)), []);
    assert.deepEqual(paths((e) => validatePluginAuthor([], e)), ['author']);
    assert.deepEqual(paths((e) => validatePluginAuthor({ name: ' ', email: 1, url: 2 }, e)), ['author.name', 'author.email', 'author.url']);
    assert.deepEqual(paths((e) => validatePluginAuthor({ name: 'n', email: 'e', url: 'u' }, e)), []);
  });

  it('dependencies', () => {
    assert.deepEqual(paths((e) => validateManifestDependencies(undefined, e)), []);
    assert.deepEqual(paths((e) => validateManifestDependencies({}, e)), ['dependencies']);
    assert.deepEqual(
      paths((e) => validateManifestDependencies(['a', ' ', null, [], { name: ' ' }, { plugin: 'p', marketplace: 3 }, { name: 'n', marketplace: 'm' }], e)),
      ['dependencies[1]', 'dependencies[2]', 'dependencies[3]', 'dependencies[4]', 'dependencies[5].marketplace'],
    );
  });

  it('commandsMetadata', () => {
    assert.deepEqual(paths((e) => validateCommandsMetadata(undefined, e)), []);
    assert.deepEqual(paths((e) => validateCommandsMetadata([], e)), ['commandsMetadata']);
    assert.deepEqual(paths((e) => validateCommandsMetadata({
      a: null,
      b: { source: 'x', content: 'y' },
      c: { source: '../x', description: 1, argumentHint: 'h', model: 2, allowedTools: 'Bash' },
      d: { content: 'ok', allowedTools: ['Bash'] },
      f: { content: 'ok', allowedTools: [1] },
    }, e)), [
      'commandsMetadata.a', 'commandsMetadata.b', 'commandsMetadata.c.source', 'commandsMetadata.c.description',
      'commandsMetadata.c.model', 'commandsMetadata.c.allowedTools', 'commandsMetadata.f.allowedTools',
    ]);
  });

  it('userConfig', () => {
    assert.deepEqual(paths((e) => validateUserConfig(undefined, e)), []);
    assert.deepEqual(paths((e) => validateUserConfig([], e, 'p')), ['p']);
    assert.deepEqual(paths((e) => validateUserConfig({
      '1bad': null,
      ok: { type: 'string', title: 'T', description: 'D', required: true, min: 1, default: ['a'] },
      bad: { type: 'x', title: ' ', description: 1, multiple: 'y', max: '2', default: {} },
    }, e)), [
      'userConfig.1bad', 'userConfig.1bad', 'userConfig.bad.type', 'userConfig.bad.title', 'userConfig.bad.description',
      'userConfig.bad.multiple', 'userConfig.bad.max', 'userConfig.bad.default',
    ]);
    assert.equal(isValidUserConfigDefault(1), true);
    assert.equal(isValidUserConfigDefault(false), true);
    assert.equal(isValidUserConfigDefault([1]), false);
    assert.equal(PLUGIN_OPTIONS_FILE, '.options.json');
  });
});
