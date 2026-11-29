import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { buildUnifiedDiff, buildStructuredPatch } from '../src/tools/tool-utils';
import { firstChangedLine, validateAmiSettingsSchema, collectPermissionRuleWarnings, validatePermissionSettingsEdit, isTeamMemoryTarget } from '../src/tools/file-edit-edit-modes';
import {
  enqueueWorkerSandboxRequest, resolveWorkerSandboxRequest, setPendingSandboxRequest, getPendingSandboxRequest,
  clearSandboxPermissionGrants, persistSandboxHostGrant, isSandboxHostGranted, getWorkerSandboxRequestQueue,
} from '../src/tools/sandbox-permission-registry';
import { configTool } from '../src/tools/config-tool';
import { grepTool } from '../src/tools/grep';
import { configLockHooks } from '../src/config';
import type { ToolContext } from '../src/types';

let root = '';
let saved: Record<string, string | undefined> = {};
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-tool-helpers-'));
  saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = path.join(root, 'home');
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
});
afterEach(() => {
  mock.restoreAll();
  clearSandboxPermissionGrants();
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(root, { recursive: true, force: true });
});
const ctx = () => ({ cwd: root, abortSignal: new AbortController().signal }) as unknown as ToolContext;

describe('unified diffs', () => {
  it('reports a pure deletion tail and zero-length sides', () => {
    assert.match(buildUnifiedDiff('a\nb\nc', 'a', 'f', { ignoreWhitespace: false }), /-b\n-c/);
    const added = buildStructuredPatch('', 'x\ny');
    assert.deepEqual(added[0].lines, ['-', '+x', '+y']);
  });

  it('uses the linear differ for huge inputs and sees identical ones', () => {
    const big = Array.from({ length: 6000 }, (_, i) => `line ${i}`).join('\n');
    assert.equal(buildUnifiedDiff(big, big, 'f'), '(no changes detected)');
    assert.match(buildUnifiedDiff(big, big.replace('line 3000', 'changed'), 'f'), /\+changed/);
  });

  it('truncates even when no line boundary fits the byte budget', () => {
    const out = buildUnifiedDiff('a', 'b', 'f', { maxBytes: 1 });
    assert.match(out, /lines truncated/);
  });
});

describe('edit validation helpers', () => {
  it('finds the first changed line past leading context', () => {
    assert.equal(firstChangedLine([]), undefined);
    assert.equal(firstChangedLine([{ oldStart: 4, lines: [' a', '-b'] } as never]), 5);
    assert.equal(firstChangedLine([{ oldStart: 4, lines: [' a'] } as never]), 4);
  });

  it('leaves non-settings content, non-objects and broken baselines editable', () => {
    const file = path.join(root, '.ami', 'config.json');
    assert.equal(validateAmiSettingsSchema(file, '{}', [1]), undefined);
    assert.equal(validateAmiSettingsSchema(file, 'not json', { model: 5 }), undefined);
    assert.equal(validateAmiSettingsSchema(file, '[1]', { model: 5 }), undefined);
    assert.match(validateAmiSettingsSchema(file, '{}', { modle: 'x' })!.output, /unknown key "modle"/);
    assert.deepEqual(collectPermissionRuleWarnings({ permissions: [] }), []);
    assert.equal(validatePermissionSettingsEdit(path.join(root, '.claude', 'settings.json'), 'nope', { permissions: { allow: ['('] } }), undefined);
    assert.equal(isTeamMemoryTarget(undefined as never, root), false);
  });
});

describe('sandbox egress requests', () => {
  it('rejects incomplete requests and unknown ids', () => {
    assert.equal(enqueueWorkerSandboxRequest({} as never), false);
    assert.equal(enqueueWorkerSandboxRequest({ requestId: 'r' } as never), false);
    assert.equal(enqueueWorkerSandboxRequest({ requestId: 'r', host: 'a.test' } as never), true);
    assert.equal(resolveWorkerSandboxRequest(undefined as never), undefined);
    assert.equal(getWorkerSandboxRequestQueue().length, 1);
  });

  it('clears the pending marker when either half is missing', () => {
    setPendingSandboxRequest('r', 'a.test');
    setPendingSandboxRequest(undefined as never, 'a.test');
    assert.equal(getPendingSandboxRequest(), null);
    setPendingSandboxRequest('r', undefined as never);
    assert.equal(getPendingSandboxRequest(), null);
  });

  it('keeps the grant for this run when it cannot be written down', () => {
    fs.writeFileSync(path.join(root, 'data'), 'a file, not a directory');
    assert.doesNotThrow(() => persistSandboxHostGrant('a.test'));
    assert.equal(isSandboxHostGranted('a.test'), true);
  });
});

describe('config tool', () => {
  const file = () => path.join(root, '.ami', 'config.json');
  const write = (text: string) => { fs.mkdirSync(path.dirname(file()), { recursive: true }); fs.writeFileSync(file(), text); };
  const run = (input: Record<string, unknown>) => configTool.execute(input, ctx());

  it('validates global and project files that do not exist yet', async () => {
    assert.match((await run({ action: 'validate', scope: 'global' })).output, /No global config/);
    assert.match((await run({ action: 'validate' })).output, /No project config/);
  });

  it('refuses a named pipe in place of the config', { skip: process.platform === 'win32' }, async () => {
    fs.mkdirSync(path.dirname(file()), { recursive: true });
    execFileSync('mkfifo', [file()]);
    assert.match((await run({ action: 'validate' })).output, /not a regular file/);
  });

  it('ignores a byte-order mark and lists unknown keys with and without suggestions', async () => {
    write('﻿{"modle":"x","zzzzzzzzzzzzzzzzzzzz":1}');
    const result = await run({ action: 'validate' });
    assert.match(result.output, /unknown key "modle" \(did you mean/);
    assert.match(result.output, /unknown key "zzzzzzzzzzzzzzzzzzzz"\n/);
    write('{ broken');
    assert.match((await run({ action: 'validate' })).output, /invalid/);
  });

  it('reports a write failure', async () => {
    mock.method(configLockHooks, 'withFileLockSync', () => { throw new Error('lock unavailable'); });
    const result = await run({ action: 'set', key: 'model', value: 'x' });
    assert.match(result.output, /lock unavailable/);
    assert.equal(result.isError, true);
  });
});

describe('grep input', () => {
  it('requires a pattern', async () => {
    const result = await grepTool.execute({ pattern: '', path: root }, ctx());
    assert.equal(result.isError, true);
  });
});
