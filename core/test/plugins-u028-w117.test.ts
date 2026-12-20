import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import {
  loadCommands,
  parseCommandShell,
  COMMAND_SHELLS,
  type CommandShell,
} from '../src/plugins';

// ---------------------------------------------------------------------------
// U028 w117 — two CommandDefinition parity knobs missing from plugins.ts:
//
//   1. `shell` (the reference parity: parseShellFrontmatter / loadPluginCommands L298):
//      a command may declare the shell its embedded `!`-block execution runs in
//      (`bash` | `powershell`). Validated to the enum — an unrecognized value
//      degrades to undefined (caller defaults to bash), matching how `effort`
//      degrades. Carried on CommandDefinition so the common in-prompt executor,
//      scoped to the command's `allowedTools` (alwaysAllowRules.command), can
//      pick the shell.
//
//   2. `immediate` (the reference parity: Command.immediate, commands/bridge/index.ts
//      L22): a command flagged `immediate` runs without the normal defer/confirm
//      path. Declarative boolean, read via isImmediateCommand(); default false.
// ---------------------------------------------------------------------------

let dir: string;
beforeEach(() => { dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-u028-w117-')); });
afterEach(() => { try { fs.rmSync(dir, { recursive: true, force: true }); } catch { /* best effort */ } });

describe('parseCommandShell — validated shell selector', () => {
  it('accepts the recognized shells (case/space-insensitive)', () => {
    assert.equal(parseCommandShell('bash'), 'bash');
    assert.equal(parseCommandShell('powershell'), 'powershell');
    assert.equal(parseCommandShell('  PowerShell  '), 'powershell');
    assert.equal(parseCommandShell('BASH'), 'bash');
  });

  it('degrades an unrecognized / empty / non-string value to undefined', () => {
    assert.equal(parseCommandShell('zsh'), undefined);
    assert.equal(parseCommandShell(''), undefined);
    assert.equal(parseCommandShell('   '), undefined);
    assert.equal(parseCommandShell(undefined), undefined);
    assert.equal(parseCommandShell(null), undefined);
    assert.equal(parseCommandShell(42 as unknown as string), undefined);
  });

  it('exposes the canonical shell list', () => {
    assert.deepEqual([...COMMAND_SHELLS], ['bash', 'powershell']);
    const s: CommandShell = 'bash';
    assert.equal(s, 'bash');
  });
});

describe('loadCommands — shell field', () => {
  it('TOML: parses a valid shell declaration', () => {
    fs.writeFileSync(path.join(dir, 'deploy.toml'), [
      'description = "Deploy"',
      'prompt = "Run !`uname -a`"',
      'shell = "powershell"',
    ].join('\n'));
    const [cmd] = loadCommands(dir);
    assert.equal(cmd.shell, 'powershell');
  });

  it('markdown: parses a valid shell declaration from frontmatter', () => {
    fs.writeFileSync(path.join(dir, 'probe.md'), '---\ndescription: Probe\nshell: bash\n---\nRun !`echo hi`\n');
    const [cmd] = loadCommands(dir);
    assert.equal(cmd.shell, 'bash');
  });

  it('omits shell when absent, and degrades an invalid value to undefined', () => {
    fs.writeFileSync(path.join(dir, 'min.toml'), 'description = "d"\nprompt = "p"\n');
    fs.writeFileSync(path.join(dir, 'bad.toml'), 'description = "d"\nprompt = "p"\nshell = "fish"\n');
    const cmds = loadCommands(dir);
    const min = cmds.find(c => c.name === 'min')!;
    const bad = cmds.find(c => c.name === 'bad')!;
    assert.equal(min.shell, undefined);
    assert.equal(bad.shell, undefined); // unrecognized → caller defaults to bash
  });
});

