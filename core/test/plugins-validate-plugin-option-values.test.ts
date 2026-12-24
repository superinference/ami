import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  readPluginOptionValues, substituteUserConfigValues, buildPluginOptionEnv, validateHookAction,
  validatePluginHooks, safeReaddir, validateMarkdownComponent, resolveManifestPath,
  getPluginErrorMessage, formatPluginPathTraversalWarning,
} from '../src/plugins-validate-plugin-option-values';
import type { PluginValidationIssue } from '../src/plugins-plugin-user-config-option';

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'pvpov-'));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));
const mk = (name: string) => { const d = path.join(tmp, name); fs.mkdirSync(d, { recursive: true }); return d; };

describe('readPluginOptionValues', () => {
  it('returns {} when absent, a directory, unreadable, invalid or non-object', () => {
    assert.deepEqual(readPluginOptionValues(mk('none')), {});
    const d = mk('dir'); fs.mkdirSync(path.join(d, '.options.json'));
    assert.deepEqual(readPluginOptionValues(d), {});
    const bad = mk('bad'); fs.writeFileSync(path.join(bad, '.options.json'), '{nope');
    assert.deepEqual(readPluginOptionValues(bad), {});
    const arr = mk('arr'); fs.writeFileSync(path.join(arr, '.options.json'), '[1]');
    assert.deepEqual(readPluginOptionValues(arr), {});
    if (process.getuid?.() !== 0) {
      const lock = mk('lock'); const f = path.join(lock, '.options.json');
      fs.writeFileSync(f, '{}'); fs.chmodSync(f, 0);
      assert.deepEqual(readPluginOptionValues(lock), {});
    }
  });
  it('keeps only scalar values', () => {
    const d = mk('ok');
    fs.writeFileSync(path.join(d, '.options.json'), JSON.stringify({ a: 's', b: 1, c: true, d: null, e: {} }));
    assert.deepEqual(readPluginOptionValues(d), { a: 's', b: 1, c: true });
  });
});

describe('substitution + env', () => {
  it('substituteUserConfigValues', () => {
    assert.equal(substituteUserConfigValues('', { a: 1 }), '');
    assert.equal(substituteUserConfigValues('x', undefined), 'x');
    assert.equal(substituteUserConfigValues('${user_config.a}-${user_config.b}', { a: 1 }), '1-');
  });
  it('buildPluginOptionEnv', () => {
    assert.deepEqual(buildPluginOptionEnv(undefined), {});
    assert.deepEqual(buildPluginOptionEnv({ 'api-key': true }), {
      CLAUDE_PLUGIN_OPTION_API_KEY: 'true', AMI_PLUGIN_OPTION_API_KEY: 'true',
    });
  });
});

describe('hook validation', () => {
  it('validateHookAction', () => {
    const e: PluginValidationIssue[] = [];
    validateHookAction(null, 'h', e);
    validateHookAction([], 'h', e);
    validateHookAction({ hooks: [{ type: 'bogus' }, { type: 5 }] }, 'h', e);
    validateHookAction({ type: 'command', command: ' ' }, 'h', e);
    validateHookAction({ type: 'command' }, 'h', e);
    validateHookAction({ type: 'command', command: 'ok' }, 'h', e);
    validateHookAction({}, 'h', e);
    assert.deepEqual(e.map((x) => x.path), ['h', 'h', 'h.hooks[0].type', 'h.hooks[1].type', 'h.command', 'h.command']);
  });
  it('validatePluginHooks', () => {
    assert.equal(validatePluginHooks(null).length, 1);
    assert.equal(validatePluginHooks('x').length, 1);
    assert.deepEqual(validatePluginHooks([{ type: 'x' }]).map((x) => x.path), ['hooks[0].type']);
    assert.deepEqual(validatePluginHooks({ hooks: { pre: 'no', post: [{ type: 'command', command: 'a' }] } }).map((x) => x.path), ['hooks.pre']);
    assert.deepEqual(validatePluginHooks({ hooks: [], pre: [{ type: 'bad' }] }).map((x) => x.path), ['hooks.pre[0].type']);
  });
});

describe('filesystem helpers', () => {
  it('safeReaddir', () => {
    assert.deepEqual(safeReaddir(path.join(tmp, 'missing')), []);
    const d = mk('rd'); fs.writeFileSync(path.join(d, 'f'), '');
    assert.deepEqual(safeReaddir(d), ['f']);
  });
  it('validateMarkdownComponent', () => {
    const d = mk('md');
    const run = (name: string, content: string | null, isSkill: boolean) => {
      const f = path.join(d, name);
      if (content !== null) fs.writeFileSync(f, content);
      const errors: PluginValidationIssue[] = []; const warnings: PluginValidationIssue[] = [];
      validateMarkdownComponent(f, 'L', isSkill, errors, warnings);
      return { errors: errors.length, warnings: warnings.length };
    };
    assert.deepEqual(run('gone.md', null, true), { errors: 1, warnings: 0 });
    assert.deepEqual(run('a.md', '---\ndescription: x\n---\n', false), { errors: 1, warnings: 0 });
    assert.deepEqual(run('b.md', 'body', false), { errors: 0, warnings: 1 });
    assert.deepEqual(run('c.md', 'body', true), { errors: 0, warnings: 1 });
    assert.deepEqual(run('SKILL.md', 'body', true), { errors: 0, warnings: 0 });
    assert.deepEqual(run('e.md', '---\nname: e\n---\nbody', true), { errors: 0, warnings: 0 });
  });
  it('resolveManifestPath', () => {
    const d = mk('man');
    assert.equal(resolveManifestPath(d), undefined);
    fs.writeFileSync(path.join(d, 'plugin.json'), '{}');
    assert.equal(resolveManifestPath(d), path.join(d, 'plugin.json'));
    fs.mkdirSync(path.join(d, '.ami-plugin'));
    fs.writeFileSync(path.join(d, '.ami-plugin', 'plugin.json'), '{}');
    assert.equal(resolveManifestPath(d), path.join(d, '.ami-plugin', 'plugin.json'));
  });
});

describe('getPluginErrorMessage', () => {
  it('formats every error type', () => {
    const s = 'src';
    const msgs = [
      getPluginErrorMessage({ type: 'manifest-parse-error', source: s, manifestPath: 'm', parseError: 'pe' }),
      getPluginErrorMessage({ type: 'manifest-validation-error', source: s, manifestPath: 'm', validationErrors: ['a', 'b'] }),
      getPluginErrorMessage({ type: 'path-not-found', source: s, path: 'p', component: 'skills' }),
      getPluginErrorMessage({ type: 'component-load-failed', source: s, plugin: 'x', component: 'agents', path: 'p', reason: 'r' }),
      getPluginErrorMessage({ type: 'lsp-config-invalid', source: s, plugin: 'x', serverName: 'n', validationError: 'v' }),
      getPluginErrorMessage({ type: 'mcp-config-invalid', source: s, plugin: 'x', serverName: 'n', validationError: 'v' }),
      getPluginErrorMessage({ type: 'mcp-server-suppressed-duplicate', source: s, plugin: 'x', serverName: 'n', duplicateOf: 'plugin:other' }),
      getPluginErrorMessage({ type: 'mcp-server-suppressed-duplicate', source: s, plugin: 'x', serverName: 'n', duplicateOf: 'user' }),
      getPluginErrorMessage({ type: 'hook-load-failed', source: s, plugin: 'x', hookPath: 'h', reason: 'r' }),
      getPluginErrorMessage({ type: 'path-traversal-blocked', source: s, plugin: 'pl', declaredPath: '../x', component: 'hooks' }),
      getPluginErrorMessage({ type: 'path-traversal-blocked', source: s, declaredPath: '../x', component: 'hooks' }),
      getPluginErrorMessage({ type: 'generic-error', source: s, error: 'g' }),
    ];
    assert.equal(msgs[0], 'Manifest parse error: pe');
    assert.equal(msgs[1], 'Manifest validation failed: a, b');
    assert.equal(msgs[2], 'Path not found: p (skills)');
    assert.equal(msgs[3], 'agents load failed from p: r');
    assert.match(msgs[4]!, /invalid LSP/);
    assert.match(msgs[5]!, /invalid MCP/);
    assert.match(msgs[6]!, /provided by plugin "other"/);
    assert.match(msgs[7]!, /already-configured "user"/);
    assert.equal(msgs[8], 'Hook load failed: r');
    assert.match(msgs[9]!, /plugin "pl"/);
    assert.match(msgs[10]!, /plugin "src"/);
    assert.equal(msgs[11], 'g');
    assert.doesNotMatch(formatPluginPathTraversalWarning('p', 'd'), /\(/);
  });
});

describe('validateMarkdownComponent non-Error read failure', () => {
  it('stringifies a thrown non-Error value', async () => {
    const { mock } = await import('node:test');
    const nodeFs = (await import('node:fs')).default;
    const { syncBuiltinESMExports } = await import('node:module');
    const m = mock.method(nodeFs, 'readFileSync', () => { throw 'boom'; });
    syncBuiltinESMExports();
    try {
      const errors: PluginValidationIssue[] = [];
      validateMarkdownComponent('/nope.md', 'L', false, errors, []);
      assert.deepEqual(errors, [{ path: 'L', message: 'Failed to read: boom' }]);
    } finally {
      m.mock.restore();
      syncBuiltinESMExports();
    }
  });
});
