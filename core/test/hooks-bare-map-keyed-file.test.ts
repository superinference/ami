/**
 * Red/green reproducer: a standalone hooks.json file whose top level IS the
 * map-keyed hooks object itself, with no "hooks" wrapper key (e.g.
 * `{"PreToolUse": [...]}`), must register and actually fire its hooks.
 *
 * This is the shape every hooks.json in this repo's own skills/plugin
 * templates (and a plugin bundle's own hooks.json) ships as — it differs from
 * `.claude/settings.json`'s shape, which nests the SAME map under a top-level
 * "hooks" key alongside other settings ({ "env": {...}, "hooks": {...} }).
 * loadFromFile previously read `config.hooks` unconditionally, so a bare file
 * (where `config.hooks` is undefined) silently registered zero hooks — a
 * project/user `.ami/hooks.json` or a plugin's hooks.json written this way
 * never fired, with no error anywhere.
 */

import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { HookManager } from '../src/hooks';

describe('HookManager — bare map-keyed hooks.json (no "hooks" wrapper key)', () => {
  let tmp: string;
  let home: string;
  let origHome: string | undefined;

  beforeEach(() => {
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-barehooks-proj-'));
    home = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-barehooks-home-'));
    origHome = process.env.HOME;
    process.env.HOME = home;
  });

  afterEach(() => {
    if (origHome === undefined) delete process.env.HOME; else process.env.HOME = origHome;
    for (const d of [tmp, home]) { try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* ignore */ } }
  });

  function writeBareProjectHooks(obj: unknown): void {
    fs.mkdirSync(path.join(tmp, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(tmp, '.ami', 'hooks.json'), JSON.stringify(obj));
  }

  it('registers a PreToolUse hook from a bare map-keyed project hooks.json', () => {
    writeBareProjectHooks({
      PreToolUse: [{ matcher: 'Bash', hooks: [{ type: 'command', command: 'echo hi' }] }],
    });
    const hm = new HookManager();
    hm.setWorkspaceTrusted(true);
    hm.loadFromFile(tmp);
    assert.equal(hm.getSummary().preToolUse, 1, 'the bare-map PreToolUse entry must register');
  });

  it('actually RUNS a bare map-keyed PreToolUse hook on a matching tool call', async () => {
    const marker = path.join(tmp, 'fired.marker');
    writeBareProjectHooks({
      PreToolUse: [{ matcher: 'Bash', hooks: [{ type: 'command', command: `echo fired >> ${marker}` }] }],
    });
    const hm = new HookManager();
    hm.setWorkspaceTrusted(true);
    hm.loadFromFile(tmp);

    const result = await hm.executePreToolUse({
      messages: [],
      turnCount: 0,
      toolName: 'bash',
      toolInput: { command: 'ls' },
    });
    assert.equal(result.action, 'allow');
    assert.ok(fs.existsSync(marker), 'the hook command must actually have run and left its marker file');
  });

  it('matcher translation (Claude-Code "Bash" -> AMI "bash") still applies to a bare-map file', async () => {
    const marker = path.join(tmp, 'fired2.marker');
    writeBareProjectHooks({
      PreToolUse: [{ matcher: 'Bash', hooks: [{ type: 'command', command: `echo fired >> ${marker}` }] }],
    });
    const hm = new HookManager();
    hm.setWorkspaceTrusted(true);
    hm.loadFromFile(tmp);
    await hm.executePreToolUse({ messages: [], turnCount: 0, toolName: 'file_edit', toolInput: {} });
    assert.ok(!fs.existsSync(marker), 'a non-matching tool must not fire the Bash-scoped hook');
    await hm.executePreToolUse({ messages: [], turnCount: 0, toolName: 'bash', toolInput: { command: 'ls' } });
    assert.ok(fs.existsSync(marker), 'a matching tool must fire it');
  });

  it('a user-tier bare map-keyed ~/.ami/hooks.json also registers', () => {
    fs.mkdirSync(path.join(home, '.ami'), { recursive: true });
    fs.writeFileSync(
      path.join(home, '.ami', 'hooks.json'),
      JSON.stringify({ SessionStart: [{ hooks: [{ type: 'command', command: 'echo hi' }] }] }),
    );
    const hm = new HookManager();
    hm.setWorkspaceTrusted(true);
    hm.loadFromFile(tmp);
    assert.equal(hm.getSummary().sessionStart, 1, 'the user-tier bare-map SessionStart entry must register');
  });

  // Regression guard: the settings.json shape (map nested UNDER a top-level
  // "hooks" key, alongside other settings) must keep working exactly as before.
  it('still parses the nested .claude/settings.json shape ({ hooks: { PreToolUse: [...] } })', () => {
    fs.mkdirSync(path.join(tmp, '.claude'), { recursive: true });
    fs.writeFileSync(
      path.join(tmp, '.claude', 'settings.json'),
      JSON.stringify({ env: { FOO: 'bar' }, hooks: { PreToolUse: [{ hooks: [{ type: 'command', command: 'echo hi' }] }] } }),
    );
    const hm = new HookManager();
    hm.setWorkspaceTrusted(true);
    hm.loadFromFile(tmp);
    assert.equal(hm.getSummary().preToolUse, 1, 'the nested settings.json shape must still register');
  });

  // Regression guard: AMI's own native array form must keep working.
  it('still parses AMI\'s own native array form ({ hooks: [...] })', () => {
    writeBareProjectHooks({ hooks: [{ event: 'preToolUse', hook: { type: 'command', command: 'echo hi' } }] });
    const hm = new HookManager();
    hm.setWorkspaceTrusted(true);
    hm.loadFromFile(tmp);
    assert.equal(hm.getSummary().preToolUse, 1, 'the native array form must still register');
  });
});
