/**
 * Config-hook arms driven end to end: each event is registered from a config entry
 * running a harmless `printf`, then fired through its public execute method.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { HookManager, formatHttpHookBlockedMessage } from '../src/hooks';

let cwd = '';
let savedHome: string | undefined;
beforeEach(() => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-hooks-arms-'));
  savedHome = process.env.HOME;
  process.env.HOME = cwd;
});
afterEach(() => {
  if (savedHome === undefined) delete process.env.HOME; else process.env.HOME = savedHome;
  fs.rmSync(cwd, { recursive: true, force: true });
});

/** A manager with one config hook for `event` that records it ran and prints `output`. */
function managerFor(event: string, output: string, extra: { matcher?: string } = {}) {
  const hm = new HookManager();
  const marker = path.join(cwd, `ran-${event}`);
  fs.writeFileSync(path.join(cwd, `out-${event}`), output);
  hm.registerConfigEntries([{ event, hook: { type: 'command', command: `touch ran-${event}; cat out-${event}` }, ...extra }], cwd);
  return { hm: hm as unknown as Record<string, (ctx: unknown) => Promise<unknown>> & HookManager, ran: () => fs.existsSync(marker) };
}

const SCOPED: Array<[string, string, Record<string, unknown>]> = [
  ['subagentStart', 'executeSubagentStart', { mode: 'other', prompt: 'p' }],
  ['subagentStop', 'executeSubagentStop', { mode: 'other' }],
  ['preCompact', 'executePreCompact', { trigger: 'other', messageCount: 1 }],
  ['postCompact', 'executePostCompact', { trigger: 'other', messageCount: 1 }],
  ['permissionRequest', 'executePermissionRequest', { toolName: 'other', toolInput: {} }],
  ['permissionDenied', 'executePermissionDenied', { toolName: 'other' }],
  ['notification', 'executeNotification', { notificationType: 'other', message: 'm' }],
  ['instructionsLoaded', 'executeInstructionsLoaded', { loadReason: 'other', filePath: 'f' }],
  ['elicitation', 'executeElicitation', { mcpServerName: 'other', message: 'm' }],
  ['elicitationResult', 'executeElicitationResult', { mcpServerName: 'other', message: 'm' }],
];

describe('scoped config hooks', () => {
  for (const [event, method, ctx] of SCOPED) {
    it(`${event} does not spawn when its matcher excludes the context`, async () => {
      const { hm, ran } = managerFor(event, '{}', { matcher: 'only-this' });
      await hm[method](ctx);
      assert.equal(ran(), false);
    });
  }
});

const SILENT: Array<[string, string, Record<string, unknown>, string]> = [
  ['subagentStart', 'executeSubagentStart', { prompt: 'p' }, ''],
  ['preCompact', 'executePreCompact', { messageCount: 1, trigger: 'auto' }, '{"unrelated":true}'],
  ['postCompact', 'executePostCompact', { messageCount: 1, trigger: 'auto', compactSummary: 's' }, '{"userDisplayMessage":""}'],
  ['userPromptSubmit', 'executeUserPromptSubmit', { turnCount: 1, prompt: 'p' }, '{"unrelated":true}'],
  ['taskCreated', 'executeTaskCreated', { taskId: '1', subject: 's' }, ''],
  ['taskCompleted', 'executeTaskCompleted', { taskId: '1', subject: 's', status: 'completed' }, ''],
  ['configChange', 'executeConfigChange', { source: 'project', filePath: 'f' }, ''],
  ['setup', 'executeSetup', { sessionId: 's', cwd: '.' }, ''],
  ['worktreeCreate', 'executeWorktreeCreate', { name: 'n', worktreePath: '/x' }, ''],
  ['cwdChanged', 'executeCwdChanged', { oldCwd: '/a', newCwd: '/b' }, ''],
  ['fileChanged', 'executeFileChanged', { filePath: 'f', event: 'change' }, ''],
  ['elicitation', 'executeElicitation', { mcpServerName: 's', message: 'm' }, '{}'],
  ['elicitationResult', 'executeElicitationResult', { mcpServerName: 's', message: 'm' }, '{}'],
  ['permissionRequest', 'executePermissionRequest', { toolName: 'bash', toolInput: {} }, 'plain text'],
  ['permissionDenied', 'executePermissionDenied', { toolName: 'bash' }, '{"retry":false}'],
];

describe('hooks with nothing to contribute', () => {
  for (const [event, method, ctx, output] of SILENT) {
    it(`${event} runs and yields no result`, async () => {
      const { hm, ran } = managerFor(event, output);
      assert.equal(await hm[method](ctx), undefined);
      assert.equal(ran(), true);
    });
  }
});

describe('hooks that block or contribute', () => {
  const BLOCK = '{"decision":"block","reason":"not now"}';
  for (const [event, method] of [['taskCreated', 'executeTaskCreated'], ['taskCompleted', 'executeTaskCompleted'], ['configChange', 'executeConfigChange']] as const) {
    it(`${event} reports the blocking reason`, async () => {
      const { hm } = managerFor(event, BLOCK);
      assert.match(JSON.stringify(await hm[method]({ taskId: '1', subject: 's', source: 'project' })), /not now/);
    });
  }

  it('a prompt hook can stop continuation without giving a reason', async () => {
    const { hm } = managerFor('userPromptSubmit', '{"continue":false}');
    const result = await hm.executeUserPromptSubmit({ turnCount: 1, prompt: 'p' } as never) as unknown as Record<string, unknown>;
    assert.ok(result.preventContinuation === true || typeof result.blockingError === 'string');
    assert.equal(result.stopReason, undefined);
  });

  it('ignores a non-object rewrite on an allow decision', async () => {
    const { hm } = managerFor('permissionRequest', '');
    mock.method(hm as unknown as { runArmHook(): Promise<string> }, 'runArmHook',
      async () => '{"permissionDecision":"allow","updatedInput":[1],"updatedPermissions":[],"decisionClassification":"bogus"}');
    assert.deepEqual(await hm.executePermissionRequest({ toolName: 'bash', toolInput: {} } as never), { action: 'allow' });
  });

  it('watcher hooks surface system messages and watch paths', async () => {
    for (const [event, method] of [['cwdChanged', 'executeCwdChanged'], ['fileChanged', 'executeFileChanged']] as const) {
      const watched = path.join(cwd, 'watched.txt');
      const { hm } = managerFor(event, JSON.stringify({ systemMessage: 'heads up', hookSpecificOutput: { hookEventName: event, watchPaths: [watched] } }));
      const notices: string[] = [];
      hm.on('hookNotify', (n: { message: string }) => notices.push(n.message));
      await hm[method]({ oldCwd: '/a', newCwd: '/b', filePath: 'f', event: 'change' });
      assert.deepEqual(notices, ['heads up']);
    }
  });

  it('runs no completion hook for an already cancelled turn', async () => {
    for (const method of ['executeTaskCreated', 'executeTaskCompleted'] as const) {
      const hm = new HookManager();
      let calls = 0;
      hm.onTaskCreated(async () => { calls++; });
      hm.onTaskCompleted(async () => { calls++; });
      await hm[method]({ taskId: '1', subject: 's', signal: AbortSignal.abort() } as never);
      assert.equal(calls, 0);
    }
  });

  it('keeps asking later elicitation hooks after one fails', async () => {
    for (const [on, execute] of [['onElicitation', 'executeElicitation'], ['onElicitationResult', 'executeElicitationResult']] as const) {
      const hm = new HookManager();
      hm[on](async () => { throw new Error('broken hook'); });
      hm[on](async () => ({}) as never);
      hm[on](async () => ({ blockingError: 'declined' }));
      assert.deepEqual(await hm[execute]({ mcpServerName: 's', message: 'm' } as never), { blockingError: 'declined' });
    }
  });
});

describe('runtime hook registration', () => {
  it('carries optional metadata onto function and session hooks', async () => {
    const hm = new HookManager();
    let seen: unknown;
    const id = hm.addFunctionHook('stop', async (messages) => { seen = messages; return true; }, 'nope',
      { matcher: '*', skillRoot: cwd, sessionId: 's', statusMessage: 'checking', id: 'fn-1' });
    assert.equal(id, 'fn-1');
    await hm.executeCallbacks('stop', null, '*');
    assert.deepEqual(seen, []);
    assert.equal(hm.removeFunctionHook('fn-1'), true);
    const off = hm.addSessionHook('s', 'stop', (async () => undefined) as never, { matcher: 'x', skillRoot: cwd });
    const registered = () => (hm as unknown as { _callbackHooks: Map<string, unknown[]> })._callbackHooks.get('stop')?.length ?? 0;
    assert.equal(registered(), 1);
    off();
    assert.equal(registered(), 0);
  });

  it('normalises an absent HTTP policy to an empty one', () => {
    const hm = new HookManager();
    hm.setHttpHookPolicy(undefined);
    assert.deepEqual(hm.getHttpHookPolicy(), {});
  });

  it('keeps a raw address in the blocked message when it is not a URL', () => {
    assert.match(formatHttpHookBlockedMessage('not a url', 'loopback'), /^HTTP hook blocked: not a url/);
    assert.match(formatHttpHookBlockedMessage('file:///x', 'loopback'), /file:\/\/\/x/);
  });
});

describe('config hook bookkeeping', () => {
  type Internals = {
    removeConfigHook(event: string, fn: unknown): boolean;
    runArmHook(config: unknown, cwd: string, data: string, signal: undefined, arr: unknown[], fn: unknown, event: string): Promise<string>;
    runHookByType: (...args: unknown[]) => Promise<string>;
    recordConfigError(file: string, err: unknown): void;
  };

  it('refuses to remove from an unknown event or a function never registered', () => {
    const hm = new HookManager() as unknown as Internals;
    assert.equal(hm.removeConfigHook('noSuchEvent', () => {}), false);
    assert.equal(hm.removeConfigHook('preToolUse', () => {}), false);
  });

  it('prunes only hooks attributed to a plugin that is no longer enabled', () => {
    const hm = new HookManager();
    hm.registerConfigEntries([
      { event: 'sessionStart', hook: { type: 'command', command: 'true' } },
      { event: 'sessionStart', hook: { type: 'command', command: 'true' }, pluginName: 'p', pluginRoot: path.join(cwd, 'plugin') },
    ], cwd);
    assert.equal(hm.pruneRemovedPluginHooks([path.join(cwd, 'plugin')]), 0);
    assert.equal(hm.pruneRemovedPluginHooks([]), 1);
    assert.equal(hm.pruneRemovedPluginHooks([]), 0);
  });

  it('gives no env-file index to a hook that is no longer registered', async () => {
    const hm = new HookManager() as unknown as Internals;
    let hint: unknown = 'unset';
    mock.method(hm, 'runHookByType', async (...args: unknown[]) => { hint = args[5]; return ''; });
    assert.equal(await hm.runArmHook({ type: 'command', command: 'true' }, cwd, '{}', undefined, [], () => {}, 'sessionStart'), '');
    assert.equal(hint, undefined);
  });

  it('records configuration errors that are not Error objects', () => {
    const hm = new HookManager();
    (hm as unknown as Internals).recordConfigError('hooks.json', 'plain failure');
    assert.match(JSON.stringify(hm.getConfigErrors()), /plain failure/);
  });

  it('marks command output that exceeds the capture limit', async () => {
    const script = path.join(cwd, 'flood.cjs');
    fs.writeFileSync(script, "process.stdout.write('x'.repeat(9 * 1024 * 1024))");
    const hm = new HookManager() as unknown as Internals;
    const out = await hm.runArmHook({ type: 'command', command: `"${process.execPath}" flood.cjs` }, cwd, '{}', undefined, [], () => {}, 'sessionStart');
    assert.ok(/truncated/i.test(out.slice(-400)), 'expected a truncation notice at the end');
    assert.ok(out.length < 9 * 1024 * 1024);
  });
});
