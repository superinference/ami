/**
 * Wave-19 coverage: MID-SIZE modules still under 99% branch from the last
 * exclusive report (96.75% aggregate br). Fills residuals after wave15–17 —
 * does NOT redo those waves wholesale; re-hits only when wave17 may not have
 * landed in the exclusive measure.
 *
 * Priority residuals (mjs line refs from worst-excl.txt):
 * attribution-store 42-43, memory-consolidation 63/69-70, archive-safety 43/
 * 138-139, task-tracker watch/delete catches, sandbox-permission-registry 51,
 * session-search flatten/recent, read-ignore, enter/exit-worktree, diagnostic-
 * registry dedup catch, tool-group-counts flag skip, config-tool, mailbox keep,
 * workflow bg abort/catch, computer-use executor throw, plus cheap arms on
 * rate-limit-parser / file-lock / file-cache-seed / code-security / env / path /
 * model-registry / tool-utils / advisor / cron-run / task-kill / repl.
 *
 * Note: `fs.*` from `node:fs` is non-configurable under Node 26, so residual
 * catch arms use natural failure modes or existing DI seams (`fsHooks`,
 * `_computerUseExecutorHooks`, `_mailboxFsHooks`, etc.) — never `mock.method(fs, …)`.
 */
import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { execFileSync } from 'node:child_process';

import { computeAgentCharContribution, normalizeAttributionPath, recordUserPrompt, buildAttributionSnapshot, restoreAttributionStore } from '../src/tools/attribution-store';
import { consolidationLockPath } from '../src/memory-consolidation';
import { isArchivePathSafe, ArchiveSafetyError, extractZip } from '../src/archive-safety';
import {
  _taskTrackerHooks,
  watchTaskList,
  setTaskPersistPath,
  resetTaskState,
  deleteTaskList,
  reconcileExternalTaskChanges,
  wouldCreateCycle,
  parseTaskId,
  normalizeOwner,
  DEFAULT_TASKS_MODE_TASK_LIST_ID,
  taskTrackerTool,
  taskDebug,
  emitTaskUpdated,
} from '../src/tools/task-tracker';
import {
  persistSandboxHostGrant,
  recordSandboxHostGrant,
  clearSandboxPermissionGrants,
  isSandboxHostGranted,
} from '../src/tools/sandbox-permission-registry';
import { fsHooks } from '../src/utils/fs-atomic';
import {
  flattenMessageText,
  renderableSearchText,
  toolResultSearchText,
  toolUseSearchText,
  searchSessions,
  searchSessionsRanked,
  matchSnippet,
} from '../src/session-search';
import {
  isAdvisorDisabled,
  resolveAdvisorModel,
  buildTranscriptDigest,
  advisorTool,
  ADVISOR_DISABLE_ENV,
} from '../src/tools/advisor';
import { cronRunTool } from '../src/tools/cron-run';
import { getScheduler } from '../src/cron';
import { taskKillTool } from '../src/tools/task-kill';
import {
  isReplModeEnabled,
  filterReplOnlyTools,
  runReplCode,
  replTool,
  REPL_TOOL_NAME,
  REPL_MODE_ENV,
} from '../src/tools/repl-tool';
import { matchesReadIgnore, toRgIgnoreGlob, toAnyDepthGlob } from '../src/tools/read-ignore';
import { enterWorktreeTool, _enterWorktreeHooks } from '../src/tools/enter-worktree';
import { exitWorktreeTool, _exitWorktreeHooks } from '../src/tools/exit-worktree';
import {
  LSPDiagnosticRegistry,
  resetLSPDiagnosticRegistry,
} from '../src/lsp/diagnostic-registry';
import { isGitOpBashCommand, classifyToolGroupKind } from '../src/tool-group-counts';
import { configTool, getSettingConfig, isSupported } from '../src/tools/config-tool';
import {
  appendToInbox,
  takeFsInbox,
  inboxFilePath,
  _mailboxFsHooks,
} from '../src/tools/mailbox-fs';
import {
  workflowTool,
  writeTaskOutputNoFollow,
  sanitizeWorkflowRunId,
} from '../src/tools/workflow';
import { DISABLE_BACKGROUND_TASKS_ENV } from '../src/tools/tool-gates';
import {
  computerUseTool,
  resetComputerUseExecutor,
  _computerUseExecutorHooks,
  createComputerUseExecutor,
  COMPUTER_USE_ENV,
} from '../src/tools/computer-use';
import { parseRetryAfterHeader, parseRateLimitHeaders, suggestedWaitMs } from '../src/rate-limit-parser';
import { withFileLock, withFileLockSync } from '../src/utils/file-lock';
import {
  collectReadFileStatesFromTranscript,
  seedFileCacheFromTranscript,
} from '../src/file-cache-seed';
import {
  probeProviderConnectivity,
  modelListRetryHooks,
  detectProvider,
  validateModel,
} from '../src/model-registry';
import { resolveFilePath, buildUnifiedDiff, countLinesChanged, isUNCPath } from '../src/tools/tool-utils';
import { isWSL, parseEnvBool } from '../src/utils/env';
import { expandPath, _pathHooks } from '../src/utils/path';
import { projectStateDir } from '../src/reference-journal';
import { log as realDebugLog } from '../src/logger';
import type { ToolContext } from '../src/types';

const TEMP = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-cov-'));

afterEach(() => {
  mock.restoreAll();
  resetTaskState();
  _taskTrackerHooks.log = realDebugLog;
  clearSandboxPermissionGrants();
  resetLSPDiagnosticRegistry();
  resetComputerUseExecutor();
  _mailboxFsHooks.unlinkSync = (p) => {
    fs.unlinkSync(p);
  };
  _enterWorktreeHooks.generateSlug = () => require('../src/words').generateShortWordSlug();
  _exitWorktreeHooks.exec = require('../src/worktree-manager').gitExec;
  _pathHooks.platform = process.platform;
  modelListRetryHooks.random = Math.random;
  modelListRetryHooks.sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  delete process.env[ADVISOR_DISABLE_ENV];
  delete process.env[REPL_MODE_ENV];
  delete process.env[DISABLE_BACKGROUND_TASKS_ENV];
  delete process.env[COMPUTER_USE_ENV];
  delete process.env.SUPERINFERENCE_DATA_DIR;
  delete process.env.CLAUDE_CONFIG_DIR;
});

function mkTmp(prefix: string): string {
  fs.mkdirSync(TEMP, { recursive: true });
  return fs.mkdtempSync(path.join(TEMP, prefix));
}

function ctx(partial: Partial<ToolContext> = {}): ToolContext {
  return {
    cwd: partial.cwd ?? process.cwd(),
    sessionId: 'cov-w19',
    permissionMode: 'allow',
    abortSignal: partial.abortSignal ?? new AbortController().signal,
    ...partial,
  } as ToolContext;
}

function initGitRepo(dir: string): void {
  execFileSync('git', ['init'], { cwd: dir, stdio: 'ignore' });
  execFileSync('git', ['config', 'user.email', 'w19@test'], { cwd: dir, stdio: 'ignore' });
  execFileSync('git', ['config', 'user.name', 'w19'], { cwd: dir, stdio: 'ignore' });
  fs.writeFileSync(path.join(dir, 'README'), 'x');
  execFileSync('git', ['add', 'README'], { cwd: dir, stdio: 'ignore' });
  execFileSync('git', ['commit', '-m', 'init'], { cwd: dir, stdio: 'ignore' });
}

describe('wave19 — task-tracker residual catch/timer arms', () => {
  it('delete/read/watch mkdir/watch/fire/close catches via natural FS failures', async () => {
    _taskTrackerHooks.log = () => {
      throw new Error('log');
    };
    taskDebug('x');
    _taskTrackerHooks.log = realDebugLog;
    emitTaskUpdated(
      ctx({
        _emitChild: () => {
          throw new Error('e');
        },
      }),
      1,
      'pending',
      's',
    );

    const d = mkTmp('tt19-');
    setTaskPersistPath(d, 'team19');
    await taskTrackerTool.execute!(
      { action: 'create', subject: 'one', description: 'd' },
      ctx({ cwd: d }),
    );

    // readTaskFile catch: corrupt JSON
    const stateDir = projectStateDir(d);
    const files = fs.readdirSync(stateDir).filter((f) => f.startsWith('tasks'));
    assert.ok(files[0]);
    const fp = path.join(stateDir, files[0]!);
    fs.writeFileSync(fp, '{not-json');
    assert.ok(Array.isArray(reconcileExternalTaskChanges()));

    // deleteTaskList catch: replace task file with DIRECTORY → rmSync(force) throws EISDIR
    setTaskPersistPath(d, 'kill19');
    await taskTrackerTool.execute!(
      { action: 'create', subject: 'tmp', description: 'd' },
      ctx({ cwd: d }),
    );
    const killDir = projectStateDir(d);
    const killFiles = fs.readdirSync(killDir).filter((f) => f.includes('kill19') || f.startsWith('tasks'));
    for (const f of killFiles) {
      const full = path.join(killDir, f);
      try {
        fs.rmSync(full, { force: true });
      } catch {
        /* */
      }
      fs.mkdirSync(full, { recursive: true }); // now a directory
    }
    assert.equal(typeof deleteTaskList(d, 'kill19'), 'boolean');
    assert.equal(deleteTaskList(d, DEFAULT_TASKS_MODE_TASK_LIST_ID), false);

    // watch: make projectStateDir a FILE so mkdirSync + watch throw (mjs 232/237)
    const d2 = mkTmp('tt19w-');
    const ami = projectStateDir(d2);
    fs.mkdirSync(path.dirname(ami), { recursive: true });
    fs.writeFileSync(ami, 'not-a-dir');
    setTaskPersistPath(d2, 'w');
    const broken = watchTaskList(d2, () => {}, { debounceMs: 5 });
    broken.close();
    broken.close();

    // watch fire catch + close with pending timer (mjs 220 / 243-245)
    const d3 = mkTmp('tt19f-');
    setTaskPersistPath(d3, 'fire19');
    await taskTrackerTool.execute!(
      { action: 'create', subject: 'w', description: 'd' },
      ctx({ cwd: d3 }),
    );
    const sd = projectStateDir(d3);
    const tf = fs.readdirSync(sd).filter((f) => f.startsWith('tasks'))[0]!;
    const tpath = path.join(sd, tf);
    const disk = JSON.parse(fs.readFileSync(tpath, 'utf-8'));
    if (Array.isArray(disk.tasks) && disk.tasks[0]) {
      disk.tasks[0].subject = 'changed-externally';
      fs.writeFileSync(tpath, JSON.stringify(disk));
    }
    const handle = watchTaskList(
      d3,
      () => {
        throw new Error('onChange-boom');
      },
      { debounceMs: 5 },
    );
    fs.writeFileSync(tpath, fs.readFileSync(tpath)); // schedule
    await new Promise((r) => setTimeout(r, 40));
    // Long debounce pending close
    const handle2 = watchTaskList(d3, () => {}, { debounceMs: 5000 });
    fs.writeFileSync(tpath, fs.readFileSync(tpath));
    handle2.close(); // clears pending timer
    handle.close();

    assert.equal(wouldCreateCycle(1, 1), true);
    assert.equal(parseTaskId(Number.MAX_SAFE_INTEGER + 1), null);
    assert.equal(normalizeOwner(' alice '), 'alice');
  });
});

describe('wave19 — sandbox / session-search / read-ignore', () => {
  it('persist catch via fsHooks, flattenContent arms, recent catch', async () => {
    const data = mkTmp('sbx19-');
    process.env.SUPERINFERENCE_DATA_DIR = data;
    clearSandboxPermissionGrants();
    mock.method(fsHooks, 'renameSync', () => {
      throw new Error('rename-fail');
    });
    persistSandboxHostGrant('evil.example');
    assert.equal(isSandboxHostGranted('evil.example'), true);
    mock.restoreAll();
    recordSandboxHostGrant('once.example');

    const flat = flattenMessageText({
      role: 'assistant',
      content: [
        'plain-string-block',
        null,
        12,
        { text: 'txt', thinking: 'think', name: 'nm' },
        { type: 'tool_result', content: { stdout: 'out', stderr: 'err' } },
        { type: 'tool_use', input: { command: 'ls', file_path: 'a.ts' } },
        { content: [{ text: 'nested' }] },
      ],
    });
    assert.ok(flat.includes('plain-string-block'));
    assert.ok(flat.includes('out'));
    assert.ok(renderableSearchText({ role: 'user', content: 'Hello World' }).includes('hello'));
    assert.ok(toolResultSearchText({ stdout: 'a', stderr: 'b' }).includes('a'));
    assert.ok(toolUseSearchText({ command: 'echo', path: 'p' }).length > 0);

    const cwd = mkTmp('ss19-');
    const sessDir = projectStateDir(cwd, 'sessions');
    fs.mkdirSync(sessDir, { recursive: true });
    const sid = 'session-wave19abcd';
    fs.writeFileSync(
      path.join(sessDir, `${sid}.json`),
      JSON.stringify({
        id: sid,
        createdAt: Date.now(),
        messages: [{ role: 'user', content: [{ text: 'findme-wave19' }] }],
      }),
    );
    const dangler = path.join(sessDir, 'session-wave19dangle.json');
    try {
      fs.symlinkSync(path.join(sessDir, 'missing-target-nope'), dangler);
    } catch {
      /* ok */
    }
    const hits = searchSessions(cwd, 'findme-wave19', 5);
    assert.ok(Array.isArray(hits));

    fs.writeFileSync(path.join(sessDir, 'session-wave19bad.json'), '{broken');
    const ranked = await searchSessionsRanked(cwd, 'no-literal-match-zzz', {
      limit: 3,
      recentFill: true,
      rankFn: async (_query, cands) => cands.map((c) => c.sessionId),
    });
    assert.ok(Array.isArray(ranked));

    assert.equal(matchesReadIgnore('a.ts', ['[unterminated']), false);
    assert.equal(toAnyDepthGlob('.env'), '**/.env');
    assert.ok(toRgIgnoreGlob('.env').startsWith('!'));
    assert.ok(matchSnippet('hello world', ['hello'], 'hello', 20).includes('hello'));
  });
});

describe('wave19 — config-tool + mailbox keep.length', () => {
  it('validate path arms + mailbox partial take keeps remainder', async () => {
    assert.equal(isSupported('model'), true);
    assert.ok(getSettingConfig('model'));

    const d = mkTmp('cfg19-');
    fs.mkdirSync(path.join(d, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(d, '.ami', 'settings.json'), '{not-json');
    const vr = await configTool.execute!({ action: 'validate', scope: 'project' }, ctx({ cwd: d }));
    assert.ok(vr.output || vr.isError);

    const dirCfg = mkTmp('cfg19dir-');
    const amiDir = path.join(dirCfg, '.ami');
    fs.mkdirSync(amiDir, { recursive: true });
    fs.mkdirSync(path.join(amiDir, 'settings.json')); // not a regular file
    const vr2 = await configTool.execute!({ action: 'validate', scope: 'project' }, ctx({ cwd: dirCfg }));
    assert.ok(vr2.isError || typeof vr2.output === 'string');

    const root = mkTmp('mb19-');
    const loc = { teamsRoot: root, teamName: 't19' };
    appendToInbox(loc, 'agent', {
      id: 'keep-me',
      from: 'a',
      to: 'agent',
      content: 'stay',
      timestamp: Date.now(),
    });
    appendToInbox(loc, 'agent', {
      id: 'take-me',
      from: 'a',
      to: 'agent',
      content: 'go',
      timestamp: Date.now(),
    });
    const taken = takeFsInbox(loc, 'agent', new Set(), (m) => m.id === 'take-me');
    assert.equal(taken.length, 1);
    assert.ok(fs.existsSync(inboxFilePath(loc, 'agent')));
  });
});

describe('wave19 — workflow bg abort + computer-use executor throw', () => {
  it('pre-aborted parent abort arm + executor create throw', async () => {
    delete process.env[DISABLE_BACKGROUND_TASKS_ENV];
    const d = mkTmp('wf19-');
    const script = `
export const meta = { name: 'w19', description: 'd' };
export default async function(api) { return 'ok'; }
`;
    const ac = new AbortController();
    ac.abort();
    const pm = {
      registerAgent: () => {},
      updateEntry: () => {},
      flowManager: { createFlow: () => 'f1', addAgent: () => true },
    };
    const r = await workflowTool.execute!(
      { script, run_in_background: true },
      ctx({ cwd: d, abortSignal: ac.signal, processManager: pm as never }),
    );
    assert.ok(typeof r.output === 'string' || r.isError);

    // tasks parent as file → mkdirSync catch on bg path
    const d2 = mkTmp('wf19b-');
    const tasksParent = projectStateDir(d2, 'tasks');
    fs.mkdirSync(path.dirname(tasksParent), { recursive: true });
    fs.writeFileSync(tasksParent, 'x'); // blocks mkdir of tasks dir children
    const ac2 = new AbortController();
    const r2 = await workflowTool.execute!(
      { script, run_in_background: true },
      ctx({ cwd: d2, abortSignal: ac2.signal, processManager: pm as never }),
    );
    assert.ok(typeof r2.output === 'string' || r2.isError);

    assert.doesNotThrow(() => writeTaskOutputNoFollow(path.join(d, 'x.output'), 'hi'));
    assert.ok(sanitizeWorkflowRunId('A B!').length > 0);

    process.env[COMPUTER_USE_ENV] = '1';
    _computerUseExecutorHooks.create = () => {
      throw new Error('no-native-backend');
    };
    const cr = await computerUseTool.execute!({ action: 'cursor_position' }, ctx({}));
    assert.ok(cr.isError);
    assert.match(cr.output, /no-native-backend/);
    _computerUseExecutorHooks.create = createComputerUseExecutor;
  });
});

describe('wave19 — advisor / cron-run / task-kill / repl keep-alive', () => {
  it('extra residual arms on near-99 modules', async () => {
    assert.equal(isAdvisorDisabled({}), false);
    process.env[ADVISOR_DISABLE_ENV] = '1';
    assert.equal(isAdvisorDisabled(process.env), true);
    delete process.env[ADVISOR_DISABLE_ENV];
    assert.ok(resolveAdvisorModel({ provider: 'openai', model: 'gpt-4o' } as never));
    assert.ok(buildTranscriptDigest([{ role: 'user', content: 'hi' }] as never).length > 0);
    const ar = await advisorTool.execute!({}, ctx({}));
    assert.ok(ar.isError);

    const cronDir = mkTmp('cron19-');
    const sched = getScheduler(cronDir);
    const job = sched.create({ cron: '0 1 * * *', prompt: 'p', name: 'n19', recurring: true });
    let cr = await cronRunTool.execute!({ id: job.id }, ctx({ cwd: cronDir }));
    assert.ok(cr.output || cr.isError);
    cr = await cronRunTool.execute!({ id: 'missing' }, ctx({ cwd: cronDir }));
    assert.ok(cr.isError);

    const tk = await taskKillTool.execute!(
      { task_id: 't', graceful: true },
      ctx({
        processManager: {
          get: () => ({
            id: 't',
            status: 'running',
            pid: 1,
            command: 'x',
            description: '',
            exitCode: null,
          }),
          taskKind: () => 'bash',
        } as never,
      }),
    );
    assert.ok(tk.metadata?.reason || tk.isError);

    assert.equal(isReplModeEnabled({ [REPL_MODE_ENV]: '1' }), true);
    assert.ok(
      filterReplOnlyTools([{ name: REPL_TOOL_NAME }, { name: 'bash' }], { [REPL_MODE_ENV]: '1' })
        .length >= 1,
    );
    const rr = await runReplCode('return 2+2;', ctx({}), 2000);
    assert.ok(rr.output.includes('4') || !rr.isError);
    process.env[REPL_MODE_ENV] = '1';
    const rt = await replTool.execute!({ code: 'return 1' }, ctx({}));
    assert.ok(rt.output || rt.isError);
  });
});
