import { describe, it, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import nodeOs from 'node:os';
import { syncBuiltinESMExports } from 'node:module';
import {
  substitutePluginMcpVars, scopePluginMcpServers, remapMcpAutoAllowPatterns, stripJsonBom, hashMcpServerEntry,
  stableStringifyForHash, findMcpConfigScopes, resolveMcpServerNameCollision, detectWsl, defaultDesktopImportEnv,
} from '../src/mcp/manager-find-mcp-config-scopes';

const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'mcpscopes-')));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));

const withEnv = (vars: Record<string, string | undefined>, fn: () => void) => {
  const prev = Object.fromEntries(Object.keys(vars).map((k) => [k, process.env[k]]));
  for (const [k, v] of Object.entries(vars)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  try { fn(); } finally {
    for (const [k, v] of Object.entries(prev)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  }
};

describe('plugin var substitution', () => {
  it('substitutes root, data and user_config values', () => {
    const s = '${CLAUDE_PLUGIN_ROOT}|${CLAUDE_PLUGIN_DATA}|${user_config.k}|${user_config.missing}';
    assert.equal(substitutePluginMcpVars(s, { pluginRoot: '/r', pluginDataDir: '/d', userConfig: { k: 'v' } }), '/r|/d|v|');
    assert.equal(substitutePluginMcpVars(s, {}), '|||');
  });
  it('flips backslashes on win32', () => {
    const orig = Object.getOwnPropertyDescriptor(process, 'platform')!;
    Object.defineProperty(process, 'platform', { value: 'win32' });
    try {
      assert.equal(substitutePluginMcpVars('${CLAUDE_PLUGIN_ROOT}', { pluginRoot: 'C:\\p\\q' }), 'C:/p/q');
    } finally {
      Object.defineProperty(process, 'platform', orig);
    }
  });
});

describe('scoping helpers', () => {
  it('scopePluginMcpServers + remapMcpAutoAllowPatterns', () => {
    const { scoped, nameMap } = scopePluginMcpServers({ srv: { command: 'x' } }, 'pl', 'src');
    assert.deepEqual(Object.keys(scoped), ['plugin:pl:srv']);
    assert.equal((scoped['plugin:pl:srv'] as { pluginSource?: string }).pluginSource, 'src');
    const out = remapMcpAutoAllowPatterns(['mcp__srv__tool', 'mcp__srv', 'mcp__srv*', 'mcp__other__x'], nameMap);
    assert.ok(out[0]!.endsWith('__tool') && out[0] !== 'mcp__srv__tool');
    assert.notEqual(out[1], 'mcp__srv');
    assert.ok(out[2]!.endsWith('*'));
    assert.equal(out[3], 'mcp__other__x');
  });
  it('stripJsonBom / hashing', () => {
    assert.equal(stripJsonBom('\uFEFF{}'), '{}');
    assert.equal(stripJsonBom('{}'), '{}');
    assert.equal(stableStringifyForHash({ b: [1, null], a: undefined }), '{"a":null,"b":[1,null]}');
    assert.equal(hashMcpServerEntry({ a: 1, b: 2 }), hashMcpServerEntry({ b: 2, a: 1 }));
  });
  it('resolveMcpServerNameCollision', () => {
    assert.deepEqual(resolveMcpServerNameCollision('a', new Set()).name, 'a');
    const used = new Set([resolveMcpServerNameCollision('a', new Set()).normalized]);
    used.add(resolveMcpServerNameCollision('a (2)', new Set()).normalized);
    assert.equal(resolveMcpServerNameCollision('a', used).name, 'a (3)');
  });
});

describe('findMcpConfigScopes', () => {
  it('finds local, project, ancestor and user configs', () => {
    const home = path.join(tmp, 'home');
    fs.mkdirSync(path.join(home, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(home, '.ami', 'mcp.json'), '{}');
    const proj = path.join(tmp, 'proj', 'sub');
    fs.mkdirSync(path.join(proj, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(proj, '.ami', 'mcp.local.json'), '{}');
    fs.writeFileSync(path.join(proj, '.ami', 'mcp.json'), '{}');
    fs.writeFileSync(path.join(tmp, 'proj', '.mcp.json'), '{}');
    withEnv({ HOME: home, USERPROFILE: undefined }, () => {
      assert.deepEqual(findMcpConfigScopes(proj).map((e) => e.scope), ['local', 'project', 'project', 'user']);
    });
    withEnv({ HOME: undefined, USERPROFILE: home }, () => {
      assert.equal(findMcpConfigScopes(proj).at(-1)!.scope, 'user');
    });
    withEnv({ HOME: undefined, USERPROFILE: undefined }, () => {
      assert.ok(findMcpConfigScopes(path.join(tmp, 'proj')).length >= 1);
    });
  });
});

describe('WSL detection', () => {
  it('env vars, release string and a throwing release', () => {
    withEnv({ WSL_DISTRO_NAME: 'Ubuntu', WSL_INTEROP: undefined }, () => assert.equal(detectWsl(), true));
    withEnv({ WSL_DISTRO_NAME: undefined, WSL_INTEROP: undefined }, () => {
      const r = mock.method(nodeOs, 'release', () => '5.15-microsoft-standard');
      syncBuiltinESMExports();
      try { assert.equal(detectWsl(), true); } finally { r.mock.restore(); syncBuiltinESMExports(); }
      const t = mock.method(nodeOs, 'release', () => { throw new Error('x'); });
      syncBuiltinESMExports();
      try { assert.equal(detectWsl(), false); } finally { t.mock.restore(); syncBuiltinESMExports(); }
    });
  });
  it('defaultDesktopImportEnv wires the real filesystem', () => {
    const e = defaultDesktopImportEnv();
    assert.equal(e.platform, process.platform);
    assert.equal(e.exists(tmp), true);
    assert.ok(Array.isArray(e.readdir(tmp)));
  });
});
