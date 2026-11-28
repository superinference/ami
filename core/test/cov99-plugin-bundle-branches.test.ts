import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { resolvePluginManifestHooks, mcpServerKey, parseCommandsMetadata, binOnPath, parsePluginRequirements } from '../src/plugins-plugin-bundle';
import { readPluginOptionValues, validatePluginOptionValues, safeReaddir, validateMarkdownComponent, getPluginErrorMessage, formatPluginPathTraversalWarning } from '../src/plugins-validate-plugin-option-values';

describe('plugin manifest helpers', () => {
  it('skips blank hook paths', () => {
    const result = resolvePluginManifestHooks('/nonexistent-plugin', { hooks: ['', '   '] });
    assert.deepEqual(result, { hookFiles: [], inlineHooks: [], errors: [] });
  });

  it('keys a server with neither URL, command nor argument list', () => {
    assert.equal(mcpServerKey({} as never), 'cmd:');
    assert.equal(mcpServerKey({ url: ' ', command: ' c ', args: [1] } as never), 'cmd:c 1');
  });

  it('keeps a command model override', () => {
    assert.deepEqual(parseCommandsMetadata({ commandsMetadata: { a: { source: 'a.md', model: 'm' } } })?.a?.model, 'm');
  });

  it('scans PATH entries, ignoring empty ones and a missing PATH', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-path-'));
    try {
      fs.writeFileSync(path.join(dir, 'tool'), '');
      assert.equal(binOnPath('tool', { Path: ['', '/nonexistent', dir].join(path.delimiter) }), true);
      assert.equal(binOnPath('tool', {}), false);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });

  it('records no requirement when every constraint list is empty', () => {
    assert.equal(parsePluginRequirements({ requires: { env: ['', 3], platform: 'linux' } }), undefined);
  });
});

describe('plugin option and component validation', () => {
  it('labels an untitled option by its key', () => {
    const result = validatePluginOptionValues({}, { token: { type: 'string', title: '  ', description: 'd', required: true } } as never);
    assert.match(result.errors.join(), /token/);
  });

  it('reads nothing from missing directories and reports unreadable components', () => {
    assert.deepEqual(safeReaddir('/nonexistent-plugin-dir'), []);
    assert.deepEqual(readPluginOptionValues('/nonexistent-plugin-dir'), {});
    const errors: Array<{ message: string }> = [];
    const warnings: Array<{ message: string }> = [];
    validateMarkdownComponent('/nonexistent-plugin-dir/a.md', 'a', false, errors as never, warnings as never);
    assert.match(errors[0].message, /Failed to read/);
  });

  it('warns about an agent without a description', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-agent-'));
    try {
      const file = path.join(dir, 'a.md');
      fs.writeFileSync(file, '---\nname: a\n---\nbody');
      const warnings: Array<{ message: string }> = [];
      validateMarkdownComponent(file, 'a', false, [], warnings as never);
      assert.match(warnings.map((w) => w.message).join(), /no "description"/);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });

  it('names the traversal source when no plugin is known', () => {
    const message = getPluginErrorMessage({ type: 'path-traversal-blocked', source: 'src', declaredPath: '../x' } as never);
    assert.match(message, /plugin "src": "\.\.\/x" escapes/);
    assert.match(formatPluginPathTraversalWarning('p', '../y', 'hooks' as never), /\(hooks\)/);
  });
});
