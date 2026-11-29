/**
 * Paths that previously ran only when something about the machine happened to
 * trigger them, so coverage differed between machines. Each is forced here.
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { MemoryManager } from '../src/memory';
import { deriveSecurityFlags } from '../src/tools/powershell-parser';
import { wrapWithSandbox, resolveSandboxMethod, SANDBOX_ENCODE_COMMAND_ENV } from '../src/tools/bash-sandbox';
import { bashTool, _bashHooks } from '../src/tools/bash';
import { unescapeXml } from '../src/xml-escape';

describe('deriveSecurityFlags: nested commands', () => {
  it('flags a script block that appears only in a nested command', () => {
    const flags = deriveSecurityFlags({
      hasStopParsing: false,
      variables: [],
      statements: [{
        statementType: 'IfStatementAst',
        commands: [],
        redirections: [],
        nestedCommands: [{ name: 'Invoke-Thing', elementTypes: ['ScriptBlock'] }],
      }],
    } as never);
    assert.equal(flags.hasScriptBlocks, true);
  });
});

describe('wrapWithSandbox: command encoding from the environment', () => {
  const command = 'echo marker-for-encoding';
  const wrapped = (value: string | undefined) => {
    const saved = process.env[SANDBOX_ENCODE_COMMAND_ENV];
    if (value === undefined) delete process.env[SANDBOX_ENCODE_COMMAND_ENV];
    else process.env[SANDBOX_ENCODE_COMMAND_ENV] = value;
    try {
      return wrapWithSandbox(command, os.tmpdir());
    } finally {
      if (saved === undefined) delete process.env[SANDBOX_ENCODE_COMMAND_ENV];
      else process.env[SANDBOX_ENCODE_COMMAND_ENV] = saved;
    }
  };

  it('encodes the command only when the variable turns it on and namespaces are in use', () => {
    assert.ok(wrapped(undefined).includes('marker-for-encoding'));
    // Only the namespace sandbox passes the command through another shell, so
    // only there is there something to encode; resource limits run it as typed.
    assert.equal(wrapped('1').includes('marker-for-encoding'), resolveSandboxMethod() !== 'unshare');
  });
});

describe('bash: the file holding complete output cannot be read or removed', () => {
  it('still returns the output that was kept in memory', async (t) => {
    t.mock.method(_bashHooks, 'execCommand', async () => ({
      stdout: 'kept output', stderr: '', exitCode: 0, fullOutputPath: '/nonexistent/full-output',
    }));
    const read = t.mock.method(_bashHooks, 'readFileSync', () => { throw new Error('ENOENT'); });
    const unlink = t.mock.method(_bashHooks, 'unlinkSync', () => { throw new Error('ENOENT'); });
    const result = await bashTool.execute({ command: 'echo kept' }, { cwd: os.tmpdir() } as never);
    assert.equal(result.isError, false, result.output);
    assert.match(result.output, /kept output/);
    assert.deepEqual([read.mock.callCount(), unlink.mock.callCount()], [1, 1]);
  });
});

describe('buildMemoryDiagnostics: an instruction file that cannot be read', () => {
  // Root can read any file, so the case cannot be produced for it.
  const skip = process.platform === 'win32' || process.getuid?.() === 0;

  it('warns that the file will be skipped', { skip }, () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'unreadable-instructions-'));
    const file = path.join(dir, 'AGENTS.md');
    try {
      fs.mkdirSync(path.join(dir, '.git'));
      fs.writeFileSync(file, 'rules');
      fs.chmodSync(file, 0o000);
      const found = new MemoryManager(dir).buildMemoryDiagnostics().filter((d) => d.file === file);
      assert.deepEqual(found.map((d) => /Cannot read instruction file .*\(EACCES\)/.test(d.message)), [true]);
    } finally {
      fs.chmodSync(file, 0o600);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('unescapeXml: numeric references', () => {
  it('decodes the whole range and keeps what is outside it', () => {
    assert.equal(unescapeXml('&#x10FFFF;'), String.fromCodePoint(0x10ffff));
    assert.equal(unescapeXml('&#x110000;&#99999999999999999999;&#xZZ;'), '&#x110000;&#99999999999999999999;&#xZZ;');
    assert.equal(unescapeXml('&#xD800;').charCodeAt(0), 0xd800);
  });
});
