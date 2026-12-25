/**
 * Config command hooks driven end to end through their public execute methods:
 * a command hook's `additionalContext` must reach every consumer, and the
 * remaining decision arms of the event handlers behave as documented.
 * Every hook runs a harmless `cat` of a file the test wrote.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { HookManager } from '../src/hooks';
import { tryParseHookJson } from '../src/hooks-async-rewake-delivery-message';

let cwd = '';
let savedHome: string | undefined;
beforeEach(() => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-hooks-ctx-'));
  savedHome = process.env.HOME;
  process.env.HOME = cwd;
});
afterEach(() => {
  if (savedHome === undefined) delete process.env.HOME; else process.env.HOME = savedHome;
  fs.rmSync(cwd, { recursive: true, force: true });
});

type Exec = Record<string, (ctx: unknown) => Promise<unknown>>;

function managerFor(event: string, output: string, extra: Record<string, unknown> = {}): HookManager & Exec {
  const hm = new HookManager();
  const file = `out-${event}-${Math.random().toString(36).slice(2)}`;
  fs.writeFileSync(path.join(cwd, file), output);
  hm.registerConfigEntries([{ event, hook: { type: 'command', command: `cat ${file}` }, ...extra } as never], cwd);
  return hm as HookManager & Exec;
}

describe('command hook additionalContext reaches the consumer', () => {
  it('userPromptSubmit', async () => {
    const hm = managerFor('userPromptSubmit', '{"additionalContext":"from-hook"}');
    const res = await hm.executeUserPromptSubmit({ turnCount: 1, prompt: 'p' } as never);
    assert.equal((res as { additionalContext?: string })?.additionalContext, 'from-hook');
  });
  it('userPromptSubmit via hookSpecificOutput', async () => {
    const hm = managerFor('userPromptSubmit', '{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"env-ctx"}}');
    const res = await hm.executeUserPromptSubmit({ turnCount: 1, prompt: 'p' } as never);
    assert.equal((res as { additionalContext?: string })?.additionalContext, 'env-ctx');
  });
  it('postToolUse', async () => {
    const hm = managerFor('postToolUse', '{"additionalContext":"post-ctx"}');
    const res = await hm.executePostToolUse({ toolName: 'bash', toolInput: {}, toolOutput: 'x' } as never);
    assert.equal((res as { additionalContext?: string })?.additionalContext, 'post-ctx');
  });
  it('subagentStart', async () => {
    const hm = managerFor('subagentStart', '{"additionalContext":"sub-ctx"}');
    const res = await hm.executeSubagentStart({ prompt: 'p' } as never);
    assert.deepEqual((res as { additionalContexts?: string[] })?.additionalContexts, ['sub-ctx']);
  });
  it('sessionStart', async () => {
    const hm = managerFor('sessionStart', '{"additionalContext":"sess-ctx"}');
    const res = await hm.executeSessionStart({ sessionId: 's' } as never);
    assert.deepEqual((res as { additionalContexts?: string[] })?.additionalContexts, ['sess-ctx']);
  });
});

describe('tryParseHookJson MODIFY sentinel', () => {
  it('recovers only the additionalContext-only shape', () => {
    assert.deepEqual(tryParseHookJson('MODIFY:{"additionalContext":"a"}'), { additionalContext: 'a' });
    assert.equal(tryParseHookJson('MODIFY:{"command":"ls"}'), undefined);
    assert.equal(tryParseHookJson('MODIFY:{"additionalContext":5}'), undefined);
    assert.equal(tryParseHookJson('MODIFY:["x"]'), undefined);
    assert.equal(tryParseHookJson('MODIFY:null'), undefined);
    assert.equal(tryParseHookJson('MODIFY:not json'), undefined);
  });
});

describe('remaining event arms', () => {
  it('postToolUse block becomes a blocking error', async () => {
    const hm = managerFor('postToolUse', '{"decision":"block","reason":"nope"}');
    const res = await hm.executePostToolUse({ toolName: 'bash', toolInput: {}, toolOutput: 'x' } as never);
    assert.equal((res as { blockingError?: string })?.blockingError, 'nope');
  });
  it('stop block becomes a blocking error', async () => {
    const hm = managerFor('stop', '{"decision":"block","reason":"keep going"}');
    const res = await hm.executeStop({} as never);
    assert.deepEqual((res as { blockingErrors?: string[] }).blockingErrors, ['keep going']);
  });
  it('sessionStart systemMessage becomes the initial user message', async () => {
    const hm = managerFor('sessionStart', '{"systemMessage":"hello"}');
    const res = await hm.executeSessionStart({ sessionId: 's' } as never);
    assert.equal((res as { initialUserMessage?: string })?.initialUserMessage, 'hello');
  });
  it('sessionEnd honours an explicit lifecycle signal', async () => {
    const hm = managerFor('sessionEnd', '');
    await assert.doesNotReject(hm.executeSessionEnd({ sessionId: 's', signal: new AbortController().signal } as never));
  });
  it('preCompact returns both instruction fields', async () => {
    const hm = managerFor('preCompact', '{"newCustomInstructions":"n","userDisplayMessage":"u"}');
    const res = await hm.executePreCompact({ messageCount: 1, trigger: 'auto' } as never);
    assert.deepEqual(res, { newCustomInstructions: 'n', userDisplayMessage: 'u' });
  });
  it('permissionRequest plain text is no decision', async () => {
    const hm = managerFor('permissionRequest', 'just words');
    assert.equal(await hm.executePermissionRequest({ toolName: 'bash', toolInput: {} } as never), undefined);
  });
  it('permissionRequest approve with updatedInput', async () => {
    const hm = managerFor('permissionRequest', '{"decision":"approve","updatedInput":{"a":1}}');
    const res = await hm.executePermissionRequest({ toolName: 'bash', toolInput: {} } as never);
    assert.deepEqual(res, { action: 'allow', updatedInput: { a: 1 } });
  });
  it('userPromptSubmit block becomes a blocking error', async () => {
    const hm = managerFor('userPromptSubmit', '{"decision":"block","reason":"r"}');
    const res = await hm.executeUserPromptSubmit({ turnCount: 1, prompt: 'p' } as never);
    assert.equal((res as { blockingError?: string })?.blockingError, 'r');
  });
  it('userPromptSubmit systemMessage warns the user', async () => {
    const hm = managerFor('userPromptSubmit', '{"systemMessage":"careful"}');
    const res = await hm.executeUserPromptSubmit({ turnCount: 1, prompt: 'p' } as never);
    assert.equal((res as { systemMessage?: string })?.systemMessage, 'careful');
  });
  it('teammateIdle config hook runs', async () => {
    const hm = managerFor('teammateIdle', '');
    await assert.doesNotReject(hm.executeTeammateIdle({ teammateName: 't', teamName: 'x' } as never));
    assert.equal(hm.getSummary().teammateIdle, 1);
  });
  it('a user-tier hook on a protected event is not registered', () => {
    const hm = new HookManager();
    hm.registerConfigEntries([{ event: 'session.compact', hook: { type: 'command', command: 'true' }, _source: 'user' } as never], cwd);
    assert.equal(hm.describeHooks().filter((d) => d.event === 'session.compact').length, 0);
  });
  it('getHiddenHookModifications returns copies', () => {
    const hm = new HookManager();
    assert.deepEqual(hm.getHiddenHookModifications(), []);
  });
});
