import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Profiler } from '../src/profiler';
import { snapshotConfigFile, createArgv0ShellFunction, buildRipgrepShellIntegration } from '../src/utils/shell-build-ripgrep-shell-integration';
import { expandIPv6Groups, isPrivateIP, fromCodePointSafe, stripHtml, delay } from '../src/tools/web-utils-strip-html';
import { createComputerUseExecutor } from '../src/tools/computer-use';

describe('profiler views', () => {
  it('keeps per-label slow thresholds and reports empty views', () => {
    const profiler = new Profiler();
    profiler.setSlowThreshold(5, 'tool');
    profiler.setSlowThreshold(10);
    assert.equal(profiler.getSetSize('nothing'), 0);
    profiler.addToSet('files', 'a');
    profiler.addToSet('files', 'a');
    assert.equal(profiler.getSetSize('files'), 1);
    assert.deepEqual(profiler.toTraceEvents(), []);
    assert.equal(profiler.getSpan('missing'), undefined);
  });
});

describe('shell snapshot helpers', () => {
  it('picks the start-up file for each shell family', () => {
    assert.match(snapshotConfigFile('/bin/zsh'), /\.zshrc$/);
    assert.match(snapshotConfigFile('/bin/bash'), /\.bashrc$/);
    assert.match(snapshotConfigFile('/bin/sh'), /\.profile$/);
  });

  it('forwards arguments with or without prepended flags', () => {
    assert.match(createArgv0ShellFunction('rg', 'rg', '/opt/rg'), /"\$@"/);
    assert.match(createArgv0ShellFunction('rg', 'rg', '/opt/rg', ['--x']), /--x "\$@"/);
    assert.match(buildRipgrepShellIntegration({ mode: 'embedded', argv0: 'rg', command: '/opt/ami' } as never)!, /\/opt\/ami/);
    assert.match(buildRipgrepShellIntegration({ mode: 'embedded', command: '/opt/rg' } as never)!, /\/opt\/rg/);
    assert.equal(buildRipgrepShellIntegration({ mode: 'system' } as never), null);
  });
});

describe('address and markup helpers', () => {
  it('rejects impossible IPv6 spellings', () => {
    assert.equal(expandIPv6Groups('1:2:3:4:5:6:7::8'), null);
    assert.equal(isPrivateIP('169.254.169.254'), true);
    assert.equal(fromCodePointSafe(-1), '');
    assert.equal(fromCodePointSafe(65), 'A');
  });

  it('keeps links with any quoting style', () => {
    const text = stripHtml('<a href="u1">one</a> <a href=\'u2\'>two</a> <a href=u3>three</a> <a href="">four</a>');
    for (const link of ['[one](u1)', '[two](u2)', '[three](u3)']) assert.ok(text.includes(link), text);
  });

  it('rejects a delay for an already-cancelled signal', async () => {
    await assert.rejects(delay(60_000, AbortSignal.abort()), /Aborted/);
  });
});

describe('desktop control executor', () => {
  it('names the frontmost app by bundle id when it has no display name', async () => {
    let info: unknown = { bundleId: 'org.example.app' };
    const executor = createComputerUseExecutor({
      input: { getFrontmostAppInfo: () => info } as never,
      clipboard: { readText: async () => '', writeText: async () => {} } as never,
    });
    assert.deepEqual(await executor.getFrontmostApp(), { bundleId: 'org.example.app', displayName: 'org.example.app' });
    info = null;
    assert.equal(await executor.getFrontmostApp(), null);
  });
});
