import { describe, it, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import nodeFs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import {
  loadCommands, validatePluginContents, errMessage, manifestAuthorName,
} from '../src/plugins-validate-plugin-contents';

const tmp = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'pvpc-')));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));

describe('loadCommands extra file without a plugin name', () => {
  it('names the command by its base name only', () => {
    const dir = path.join(tmp, 'cmds'); fs.mkdirSync(dir);
    const extra = path.join(tmp, 'solo.md'); fs.writeFileSync(extra, '---\ndescription: d\n---\nbody');
    const cmds = loadCommands(dir, '  ', [extra]);
    assert.deepEqual(cmds.map((c) => c.name), ['solo']);
    assert.equal(cmds[0]!.pluginName, undefined);
  });
});

describe('validatePluginContents edge entries', () => {
  it('skips broken skill links, warns on SKILL.md-less dirs, ignores non-md agents, reports unreadable commands', () => {
    const p = path.join(tmp, 'plug'); fs.mkdirSync(p);
    fs.mkdirSync(path.join(p, 'skills', 'empty'), { recursive: true });
    fs.symlinkSync(path.join(p, 'nowhere'), path.join(p, 'skills', 'broken'));
    fs.mkdirSync(path.join(p, 'agents'));
    fs.writeFileSync(path.join(p, 'agents', 'notes.txt'), 'x');
    fs.mkdirSync(path.join(p, 'commands', 'dir.md'), { recursive: true });
    const r = validatePluginContents(p);
    assert.deepEqual(r.warnings.map((w) => w.path).sort(), ['commands', 'skills/empty']);
    assert.equal(r.errors.length, 1);
    assert.equal(r.errors[0]!.path, 'commands/dir.md');
    assert.match(r.errors[0]!.message, /^Failed to read: /);
  });

  it('stringifies non-Error read failures for commands, hooks and .mcp.json', () => {
    const p = path.join(tmp, 'plug2'); fs.mkdirSync(path.join(p, 'commands'), { recursive: true });
    fs.writeFileSync(path.join(p, 'commands', 'c.toml'), 'description = "d"\nprompt = "p"\n');
    fs.writeFileSync(path.join(p, 'hooks.json'), '{}');
    fs.writeFileSync(path.join(p, '.mcp.json'), '{}');
    const real = nodeFs.readFileSync;
    const m = mock.method(nodeFs, 'readFileSync', ((f: fs.PathOrFileDescriptor, o?: unknown) => {
      if (typeof f === 'string' && f.startsWith(p) && !f.endsWith('plugin.json')) throw 'nope';
      return (real as (...a: unknown[]) => unknown)(f, o);
    }) as typeof fs.readFileSync);
    syncBuiltinESMExports();
    let r;
    try { r = validatePluginContents(p); } finally { m.mock.restore(); syncBuiltinESMExports(); }
    const msgs = r.errors.map((e) => e.message);
    assert.ok(msgs.includes('Failed to read: nope'));
    assert.ok(msgs.includes('Invalid hooks JSON: nope'));
    assert.ok(msgs.includes('Invalid MCP servers JSON: nope'));
  });
});

describe('small helpers', () => {
  it('errMessage and manifestAuthorName', () => {
    assert.equal(errMessage(new Error('e')), 'e');
    assert.equal(errMessage(7), '7');
    assert.equal(manifestAuthorName('  '), undefined);
    assert.equal(manifestAuthorName(' a '), 'a');
  });
});
