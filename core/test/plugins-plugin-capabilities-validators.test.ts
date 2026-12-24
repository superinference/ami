import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  validateServerDeclarations, validateManifestHooks, inlineMcpServerNames, validatePluginChannels,
  parseChannelUserConfig, parsePluginChannels, parseInlineMcpServers,
} from '../src/plugins-plugin-capabilities';
import type { PluginValidationIssue } from '../src/plugins-plugin-user-config-option';

const paths = (fn: (e: PluginValidationIssue[]) => void): string[] => { const e: PluginValidationIssue[] = []; fn(e); return e.map((x) => x.path); };

describe('validateServerDeclarations', () => {
  it('checks path strings, arrays and inline LSP records', () => {
    assert.deepEqual(paths((e) => validateServerDeclarations('mcpServers', undefined, e)), []);
    assert.deepEqual(paths((e) => validateServerDeclarations('mcpServers', '../x', e)), ['mcpServers']);
    assert.deepEqual(paths((e) => validateServerDeclarations('mcpServers', ['ok.json', '/abs', { a: {} }], e)), ['mcpServers[1]']);
    assert.deepEqual(paths((e) => validateServerDeclarations('lspServers', ['../x', { bad: {} }, 5], e)), ['lspServers[0]', 'lspServers[1].bad']);
    assert.deepEqual(paths((e) => validateServerDeclarations('lspServers', { bad: {} }, e)), ['lspServers.bad']);
    assert.deepEqual(paths((e) => validateServerDeclarations('mcpServers', { a: {} }, e)), []);
  });
});

describe('validateManifestHooks', () => {
  it('accepts paths and inline objects, flags everything else', () => {
    assert.deepEqual(paths((e) => validateManifestHooks(undefined, e)), []);
    assert.deepEqual(paths((e) => validateManifestHooks('../h.json', e)), ['hooks']);
    const e: PluginValidationIssue[] = [];
    validateManifestHooks(['h.json', '/abs', {}, [], 3], e);
    assert.deepEqual(e.map((x) => x.path), ['hooks[1]', 'hooks[3]', 'hooks[4]']);
    assert.match(e[1]!.message, /got array/);
    assert.match(e[2]!.message, /got number/);
    assert.deepEqual(paths((e) => validateManifestHooks({ pre: [] }, e)), []);
    assert.deepEqual(paths((e) => validateManifestHooks(7, e)), ['hooks']);
  });
});

describe('inlineMcpServerNames', () => {
  it('returns names only for inline declarations', () => {
    assert.equal(inlineMcpServerNames({ mcpServers: 'x.json' }), undefined);
    assert.equal(inlineMcpServerNames({}), undefined);
    assert.deepEqual([...inlineMcpServerNames({ mcpServers: { a: {}, b: 1 } })!], ['a']);
    assert.equal(inlineMcpServerNames({ mcpServers: ['f.json', { a: {} }] }), undefined);
    assert.deepEqual([...inlineMcpServerNames({ mcpServers: [{ a: {} }, 5, { c: {} }] })!], ['a', 'c']);
  });
});

describe('validatePluginChannels', () => {
  it('validates channel entries against inline servers', () => {
    const m = { mcpServers: { tg: {} } };
    assert.deepEqual(paths((e) => validatePluginChannels(undefined, m, e)), []);
    assert.deepEqual(paths((e) => validatePluginChannels({}, m, e)), ['channels']);
    const e: PluginValidationIssue[] = [];
    validatePluginChannels([null, { server: ' ' }, { server: 'other', displayName: 3 }, { server: 'tg', userConfig: [] }], m, e);
    assert.deepEqual(e.map((x) => x.path), ['channels[0]', 'channels[1].server', 'channels[2].server', 'channels[2].displayName', 'channels[3].userConfig']);
    assert.match(e[2]!.message, /declared: tg/);
    const none: PluginValidationIssue[] = [];
    validatePluginChannels([{ server: 'x' }], { mcpServers: {} }, none);
    assert.match(none[0]!.message, /declared: none/);
    assert.deepEqual(paths((e) => validatePluginChannels([{ server: 'any' }], { mcpServers: 'f.json' }, e)), []);
  });
});

describe('channel parsing', () => {
  it('parseChannelUserConfig keeps well-formed options', () => {
    assert.equal(parseChannelUserConfig(null), undefined);
    const r = parseChannelUserConfig({
      a: { type: 'string', title: 't', description: 'd', required: true, multiple: false, sensitive: true, min: 1, max: 2, default: 'x' },
      b: 5, c: { type: 'bogus', title: 't', description: 'd' }, d: { type: 'string', title: 1, description: 'd' },
    })!;
    assert.deepEqual(Object.keys(r), ['a']);
    assert.equal(r.a!.sensitive, true);
    assert.equal(parseChannelUserConfig({ x: { type: 'string', title: 't', description: 'd', default: {} } })!.x!.default, undefined);
    assert.equal(parseChannelUserConfig({ b: 1 }), undefined);
  });
  it('parsePluginChannels / parseInlineMcpServers', () => {
    assert.equal(parsePluginChannels({}), undefined);
    assert.equal(parsePluginChannels({ channels: [1, { server: '' }] }), undefined);
    assert.deepEqual(parsePluginChannels({ channels: [{ server: 's', displayName: 'S', userConfig: { k: { type: 'file', title: 't', description: 'd' } } }, { server: 'q' }] }), [
      { server: 's', displayName: 'S', userConfig: { k: { type: 'file', title: 't', description: 'd' } } },
      { server: 'q' },
    ]);
    assert.deepEqual(parseInlineMcpServers({ mcpServers: ['f', { a: { command: 'c' } }, 3] }), { a: { command: 'c' } });
    assert.equal(parseInlineMcpServers({ mcpServers: 'f' }), undefined);
  });
});

describe('parseManifestLspServers lenient discovery', () => {
  it('drops an invalid inline LSP config', async () => {
    const { parseManifestLspServers } = await import('../src/plugins-plugin-capabilities');
    assert.deepEqual(parseManifestLspServers('/nonexistent-root', { lspServers: { bad: {} } }), { file: undefined, servers: undefined });
  });
});

describe('loadPluginSettings with a corrupt settings.json', () => {
  it('falls back to the manifest settings', async () => {
    const fs = await import('node:fs');
    const os = await import('node:os');
    const path = await import('node:path');
    const { loadPluginSettings } = await import('../src/plugins-plugin-capabilities');
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'pset-'));
    try {
      fs.writeFileSync(path.join(root, 'settings.json'), '{oops');
      assert.deepEqual(loadPluginSettings(root, { settings: { agent: 'a' } }), { agent: 'a' });
    } finally {
      fs.rmSync(root, { recursive: true, force: true });
    }
  });
});
