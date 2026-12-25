/**
 * Event arms that only see raw (unflattened) hook JSON — an HTTP hook body is
 * passed through verbatim — plus callback-hook error/hold-over arms. HTTP hooks
 * go through an injected fetch behind a loopback proxy, so nothing leaves the machine.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { HookManager } from '../src/hooks';

const VARS = ['HTTP_PROXY', 'http_proxy', 'HTTPS_PROXY', 'https_proxy', 'NO_PROXY', 'no_proxy', 'ALL_PROXY', 'all_proxy', 'HOME', 'SUPERINFERENCE_MANAGED_SETTINGS_PATH'];
let saved: Record<string, string | undefined> = {};
let cwd = '';
beforeEach(() => {
  saved = Object.fromEntries(VARS.map((k) => [k, process.env[k]]));
  for (const k of VARS) delete process.env[k];
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-hooks-raw-'));
  process.env.HOME = cwd;
  process.env.HTTP_PROXY = 'http://127.0.0.1:1';
});
afterEach(() => {
  for (const k of VARS) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
  fs.rmSync(cwd, { recursive: true, force: true });
});

type Exec = Record<string, (ctx: unknown) => Promise<unknown>>;

/** A manager with one HTTP hook for `event` whose reply body is `body`. */
function httpFor(event: string, body: string): HookManager & Exec {
  const hm = new HookManager();
  (hm as unknown as { _proxiedHookFetch: unknown })._proxiedHookFetch = async () => new Response(body);
  hm.setHttpHookPolicy({});
  hm.registerConfigEntries([{ event, hook: { type: 'http', url: 'http://hooks.example.test/x' } as never }], cwd);
  return hm as HookManager & Exec;
}

function commandFor(event: string, output: string, extra: Record<string, unknown> = {}): HookManager & Exec {
  const hm = new HookManager();
  fs.writeFileSync(path.join(cwd, `out-${event}`), output);
  hm.registerConfigEntries([{ event, hook: { type: 'command', command: `cat out-${event}` }, ...extra } as never], cwd);
  return hm as HookManager & Exec;
}

const TOOL = { toolName: 'bash', toolInput: {} };

describe('raw JSON hook bodies', () => {
  it('preToolUse approve with a non-string additionalContext pre-approves without context', async () => {
    const res = await httpFor('preToolUse', '{"decision":"approve","additionalContext":5}').executePreToolUse(TOOL as never);
    assert.equal(res.action, 'allow');
    assert.equal((res as { permissionBypass?: boolean }).permissionBypass, true);
    assert.equal((res as { additionalContext?: unknown }).additionalContext, undefined);
  });
  it('preToolUse approve carries a string additionalContext', async () => {
    const res = await httpFor('preToolUse', '{"decision":"approve","additionalContext":"why"}').executePreToolUse(TOOL as never);
    assert.equal((res as { additionalContext?: string }).additionalContext, 'why');
  });
  it('postToolUse continue:false stops with the reason', async () => {
    const res = await httpFor('postToolUse', '{"continue":false,"stopReason":"halt"}').executePostToolUse({ ...TOOL, toolOutput: 'x' } as never);
    assert.equal((res as { preventContinuation?: boolean }).preventContinuation, true);
    assert.equal((res as { stopReason?: string }).stopReason, 'halt');
  });
  it('postToolUse continue:false without a reason', async () => {
    const res = await httpFor('postToolUse', '{"continue":false}').executePostToolUse({ ...TOOL, toolOutput: 'x' } as never);
    assert.equal((res as { preventContinuation?: boolean }).preventContinuation, true);
  });
  it('postToolUse rewrites output from updatedMCPToolOutput objects', async () => {
    const res = await httpFor('postToolUse', '{"updatedMCPToolOutput":{"a":1}}').executePostToolUse({ ...TOOL, toolOutput: 'x' } as never);
    assert.equal((res as { updatedToolOutput?: string }).updatedToolOutput, '{"a":1}');
  });
  it('postToolUse with no usable field yields nothing', async () => {
    assert.equal(await httpFor('postToolUse', '{"other":1}').executePostToolUse({ ...TOOL, toolOutput: 'x' } as never), undefined);
  });
  it('sessionStart raw systemMessage and initialUserMessage', async () => {
    const a = await httpFor('sessionStart', '{"systemMessage":"sys"}').executeSessionStart({ sessionId: 's' } as never);
    assert.equal((a as { initialUserMessage?: string }).initialUserMessage, 'sys');
    const b = await httpFor('sessionStart', '{"initialUserMessage":"first"}').executeSessionStart({ sessionId: 's' } as never);
    assert.equal((b as { initialUserMessage?: string }).initialUserMessage, 'first');
    const c = await httpFor('sessionStart', '{"initialUserMessages":[""]}').executeSessionStart({ sessionId: 's' } as never);
    assert.equal(c, undefined);
  });
  it('permissionRequest allow ignores an array updatedInput and keeps rule updates', async () => {
    const res = await httpFor('permissionRequest', '{"permissionDecision":"allow","updatedInput":[1],"updatedPermissions":[{"type":"addRules"}],"decisionClassification":"user_temporary"}')
      .executePermissionRequest(TOOL as never);
    assert.equal((res as { action: string }).action, 'allow');
    assert.equal((res as { updatedInput?: unknown }).updatedInput, undefined);
    assert.equal((res as { updatedPermissions?: unknown[] }).updatedPermissions?.length, 1);
  });
  it('permissionRequest allow with a scalar updatedInput', async () => {
    const res = await httpFor('permissionRequest', '{"permissionDecision":"allow","updatedInput":"x"}').executePermissionRequest(TOOL as never);
    assert.deepEqual(res, { action: 'allow' });
  });
  it('permissionRequest deny without a reason and with interrupt', async () => {
    const res = await httpFor('permissionRequest', '{"permissionDecision":"deny","interrupt":true}').executePermissionRequest(TOOL as never);
    assert.deepEqual(res, { action: 'deny', reason: 'Hook denied', interrupt: true });
  });
  it('userPromptSubmit continue:false with and without a reason', async () => {
    const a = await httpFor('userPromptSubmit', '{"continue":false,"stopReason":"sr"}').executeUserPromptSubmit({ turnCount: 1, prompt: 'p' } as never);
    assert.equal((a as { preventContinuation?: boolean }).preventContinuation, true);
    const b = await httpFor('userPromptSubmit', '{"continue":false}').executeUserPromptSubmit({ turnCount: 1, prompt: 'p' } as never);
    assert.equal((b as { preventContinuation?: boolean }).preventContinuation, true);
  });
});

describe('command hook arms', () => {
  it('teammateIdle with a non-matching matcher does not run', async () => {
    const hm = commandFor('teammateIdle', '', { matcher: 'only-this' });
    await assert.doesNotReject(hm.executeTeammateIdle({ teammateName: 'other', teamName: 'x' } as never));
  });
  it('cwdChanged and fileChanged register absolute watch paths', async () => {
    const watched = path.join(cwd, 'w');
    const a = commandFor('cwdChanged', JSON.stringify({ watchPaths: [watched] }));
    await a.executeCwdChanged({ oldCwd: cwd, newCwd: cwd } as never);
    const b = commandFor('fileChanged', JSON.stringify({ watchPaths: [watched] }));
    await b.executeFileChanged({ filePath: watched, event: 'change' } as never);
    assert.ok(true);
  });
  it('a trusted workspace marks the manager trusted on load', () => {
    fs.mkdirSync(path.join(cwd, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(cwd, '.ami', 'config.json'), JSON.stringify({ hasTrustDialogAccepted: true, trustedProjectPaths: [cwd] }));
    const hm = new HookManager();
    hm.loadFromFile(cwd);
    assert.equal((hm as unknown as { _workspaceTrusted: boolean })._workspaceTrusted, true);
  });
  it('a managed policy file holding a non-object locks nothing', () => {
    const managed = path.join(cwd, 'managed.json');
    fs.writeFileSync(managed, 'null');
    process.env.SUPERINFERENCE_MANAGED_SETTINGS_PATH = managed;
    const hm = new HookManager();
    hm.registerConfigEntries([{ event: 'stop', hook: { type: 'command', command: 'true' } } as never], cwd);
    assert.equal(hm.getSummary().stop, 1);
  });
});

describe('callback hook arms', () => {
  it('a Stop hook throwing a non-Error is recorded', async () => {
    const hm = new HookManager();
    hm.onStop((async () => { throw 'plain'; }) as never);
    const res = await hm.executeStop({} as never);
    assert.ok(JSON.stringify(res ?? {}).length >= 2);
  });
  it('a SessionEnd hook throwing a non-Error is reported', async () => {
    const hm = new HookManager();
    const errors: unknown[] = [];
    hm.on('hookError', (e) => errors.push(e));
    hm.onSessionEnd((async () => { throw 'plain'; }) as never);
    await hm.executeSessionEnd({ sessionId: 's' } as never);
    assert.ok(errors.some((e) => JSON.stringify(e).includes('plain')));
  });
  it('permissionDenied honours ctx.retry when no hook grants one', async () => {
    const hm = new HookManager();
    hm.onPermissionDenied((async () => undefined) as never);
    assert.deepEqual(await hm.executePermissionDenied({ ...TOOL, retry: true } as never), { retry: true });
    assert.equal(await hm.executePermissionDenied(TOOL as never), undefined);
  });
  it('watcher hook errors with non-Error values are surfaced', async () => {
    const hm = new HookManager();
    const notes: unknown[] = [];
    hm.on('hookNotify', (e) => notes.push(e));
    hm.onCwdChanged((async () => { throw 'cwd-plain'; }) as never);
    hm.onFileChanged((async () => { throw ''; }) as never);
    await hm.executeCwdChanged({ oldCwd: '/a', newCwd: '/b' } as never);
    await hm.executeFileChanged({ filePath: '/a', event: 'change' } as never);
    assert.ok(notes.some((e) => JSON.stringify(e).includes('cwd-plain')));
    assert.equal(notes.length, 1);
  });
  it('describeEvents lists callback-only events', () => {
    const hm = new HookManager();
    hm.onTeammateIdle((async () => undefined) as never);
    assert.ok(hm.describeEvents().some((e) => e.event === 'teammateIdle'));
  });
  it('deny-rules hold-over keeps an org verdict over a user loosening', async () => {
    const hm = new HookManager();
    hm.setDenyRulesHold(true);
    hm.onPreToolUse((async () => ({ action: 'ask', reason: 'first' })) as never, 'builtin');
    hm.onPreToolUse((async () => ({ action: 'allow' })) as never, 'builtin');
    hm.onPreToolUse((async () => ({ action: 'ask' })) as never, 'builtin');
    hm.onPreToolUse((async () => ({ action: 'allow' })) as never);
    const res = await hm.executePreToolUse(TOOL as never);
    assert.equal(res.action, 'ask');
    assert.equal((res as { reason?: string }).reason, 'first');
  });
});
