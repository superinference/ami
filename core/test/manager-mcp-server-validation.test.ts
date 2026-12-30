import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  isSupportedIdeTerminal, shouldAutoConnectIde, inferMcpTransportFromUrl, isValidMcpUrl,
  validateMcpServerConfigShape, resolveDesktopMcpConfigPath, readDesktopMcpServers,
} from '../src/mcp/manager-mcp-server-validation';
import type { DesktopImportEnv } from '../src/mcp/manager-find-mcp-config-scopes';

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mcpval-'));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));

const denv = (o: Partial<DesktopImportEnv>): DesktopImportEnv => ({
  platform: 'linux', isWsl: false, env: {}, homedir: tmp, exists: () => false, readdir: () => [], ...o,
});

describe('IDE auto-connect', () => {
  it('isSupportedIdeTerminal', () => {
    assert.equal(isSupportedIdeTerminal({ TERM_PROGRAM: 'VSCode' }), true);
    assert.equal(isSupportedIdeTerminal({ TERM_PROGRAM: 'xterm' }), false);
    assert.equal(isSupportedIdeTerminal({}), false);
    assert.equal(typeof isSupportedIdeTerminal(), 'boolean');
  });
  it('shouldAutoConnectIde', () => {
    assert.equal(shouldAutoConnectIde({ env: { AMI_AUTO_CONNECT_IDE: '0' }, flag: true }), false);
    assert.equal(shouldAutoConnectIde({ env: {} }), false);
    assert.equal(shouldAutoConnectIde({ env: {}, configEnabled: true }), true);
    assert.equal(shouldAutoConnectIde({ env: {}, flag: true }), true);
    assert.equal(shouldAutoConnectIde({ env: { TERM_PROGRAM: 'cursor' } }), true);
    assert.equal(shouldAutoConnectIde({ env: { AMI_SSE_PORT: '1' } }), true);
    assert.equal(shouldAutoConnectIde({ env: {}, ideToInstall: 'x' } as never), true);
    assert.equal(shouldAutoConnectIde({ env: { AMI_AUTO_CONNECT_IDE: '1' } }), true);
    assert.equal(typeof shouldAutoConnectIde(), 'boolean');
  });
});

describe('URLs', () => {
  it('inferMcpTransportFromUrl', () => {
    assert.equal(inferMcpTransportFromUrl(undefined), undefined);
    assert.equal(inferMcpTransportFromUrl('ws://h'), 'ws');
    assert.equal(inferMcpTransportFromUrl('wss://h'), 'wss');
    assert.equal(inferMcpTransportFromUrl(' https://h '), 'http');
    assert.equal(inferMcpTransportFromUrl('http://h'), 'http');
    assert.equal(inferMcpTransportFromUrl('ftp://h'), undefined);
    assert.equal(inferMcpTransportFromUrl('not a url'), undefined);
  });
  it('isValidMcpUrl', () => {
    assert.equal(isValidMcpUrl('wss://h'), true);
    assert.equal(isValidMcpUrl('file:///x'), false);
    assert.equal(isValidMcpUrl('nope'), false);
  });
});

describe('validateMcpServerConfigShape', () => {
  it('rejects non-objects', () => {
    for (const v of [null, [], 'x']) assert.deepEqual(validateMcpServerConfigShape(v), ['server config must be a JSON object']);
  });
  it('reports every field problem', () => {
    const issues = validateMcpServerConfigShape({
      command: 1, url: 2, args: [1], env: { a: 1 }, headers: [], userConfig: null,
      pluginRoot: 1, pluginDataDir: 2, ideName: 3, transport: 'smoke', oauth: [],
    });
    assert.equal(issues.length, 11);
    assert.deepEqual(validateMcpServerConfigShape({ args: 'x' }), ['`args` must be an array of strings']);
    assert.deepEqual(validateMcpServerConfigShape({ oauth: { authServerMetadataUrl: 'http://x', callbackPort: 0 } }), [
      '`oauth.authServerMetadataUrl` must be an https:// URL',
      '`oauth.callbackPort` must be a positive integer (1..65535)',
    ]);
    assert.equal(validateMcpServerConfigShape({ oauth: { authServerMetadataUrl: 5 } }).length, 1);
    assert.equal(validateMcpServerConfigShape({ oauth: { authServerMetadataUrl: 'bad url' } }).length, 1);
    assert.deepEqual(validateMcpServerConfigShape({
      command: 'c', url: 'u', args: ['a'], env: { a: 'b' }, transport: 'stdio',
      oauth: { authServerMetadataUrl: 'https://x', callbackPort: 8080 }, pluginRoot: 'r',
    }), []);
    assert.deepEqual(validateMcpServerConfigShape({ oauth: {} }), []);
  });
});

describe('desktop config import', () => {
  it('resolveDesktopMcpConfigPath per platform', () => {
    assert.equal(resolveDesktopMcpConfigPath(denv({ platform: 'darwin' })),
      path.join(tmp, 'Library', 'Application Support', 'Claude', 'claude_desktop_config.json'));
    assert.equal(resolveDesktopMcpConfigPath(denv({})), null);
    const prof = '/mnt/c/Users/me/AppData/Roaming/Claude/claude_desktop_config.json';
    assert.equal(resolveDesktopMcpConfigPath(denv({ isWsl: true, env: { USERPROFILE: 'C:\\Users\\me' }, exists: (p) => p === prof })), prof);
    const other = path.posix.join('/mnt/c/Users', 'bob', 'AppData', 'Roaming', 'Claude', 'claude_desktop_config.json');
    assert.equal(resolveDesktopMcpConfigPath(denv({
      isWsl: true, env: { USERPROFILE: 'C:\\Users\\me' }, readdir: () => ['Public', 'bob'], exists: (p) => p === other,
    })), other);
    assert.equal(resolveDesktopMcpConfigPath(denv({ isWsl: true, readdir: () => { throw new Error('x'); } })), null);
    assert.equal(resolveDesktopMcpConfigPath(denv({ isWsl: true, readdir: () => ['carl'] })), null);
    assert.ok(resolveDesktopMcpConfigPath() === null || typeof resolveDesktopMcpConfigPath() === 'string');
  });

  it('readDesktopMcpServers', () => {
    const mac = denv({ platform: 'darwin' });
    assert.deepEqual(readDesktopMcpServers({ env: denv({}) }), {});
    assert.deepEqual(readDesktopMcpServers({ env: mac }), {}); // default reader, file absent
    const read = (s: string) => readDesktopMcpServers({ env: mac, readFile: () => s });
    assert.deepEqual(read('{bad'), {});
    assert.deepEqual(read('[]'), {});
    assert.deepEqual(read('{"mcpServers": []}'), {});
    assert.deepEqual(read('\uFEFF// comment\n{"mcpServers": {"a": {"command": "x", "type": "stdio"}, "b": {"command": 1}, "c": {"url": "http://h"}}}'), {
      a: { command: 'x', transport: 'stdio' },
    });
    assert.equal(typeof readDesktopMcpServers(), 'object');
  });
});
