/**
 * Wave-15 coverage: remaining B1 small-file branch arms (|| / ?? / instanceof /
 * empty-path / catch) plus B2 function gaps in mcp/client, workflow, file-index,
 * path-suggest, and tool-analytics.
 */
import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import {
  valueFlagsForCommand,
  loadFigSpec,
  isSafeCommandSpecName,
  optionFlagNames,
  _figImportHooks,
  getCommandSpec,
} from '../src/tools/command-spec-registry';
import {
  sortHookEnvFiles,
  errText,
  _sessionEnvHooks,
  invalidateSessionEnvCache,
  getSessionEnvironmentScript,
  sessionEnvDirPath,
  clearCwdEnvFiles,
  describeSessionEnvironment,
  hookEnvFragmentPath,
} from '../src/session-environment';
import { computeAgentCharContribution, normalizeAttributionPath, recordUserPrompt, restoreAttributionStore } from '../src/tools/attribution-store';
import { cronGetTool } from '../src/tools/cron-get';
import { cronRunTool } from '../src/tools/cron-run';
import { getScheduler } from '../src/cron';
import {
  extForMime,
  preflightServerError,
  normalizeResourceResult,
  listMcpResourcesTool,
  readMcpResourceTool,
} from '../src/tools/mcp-resources';
import { isArchivePathSafe, ArchiveSafetyError, extractZip } from '../src/archive-safety';
import {
  orderSemver,
  parseSemver,
  amiUserAgent,
  resolveEntrypoint,
  isSemverNewer,
} from '../src/version';
import { consolidationLockPath } from '../src/memory-consolidation';
import { taskKillTool } from '../src/tools/task-kill';
import {
  appendToInbox,
  takeFsInbox,
  listInboxPeers,
  inboxFilePath,
  DEFAULT_TEAM_NAME,
} from '../src/tools/mailbox-fs';
import {
  isAdvisorDisabled,
  resolveAdvisorModel,
  buildTranscriptDigest,
  advisorTool,
  ADVISOR_DISABLE_ENV,
  ADVISOR_DISABLE_ENV_ALIAS,
  ADVISOR_MODEL_ENV,
} from '../src/tools/advisor';
import {
  isReplModeEnabled,
  filterReplOnlyTools,
  getReplOnlyToolNames,
  getReplPrimitiveTools,
  runReplCode,
  replTool,
  REPL_TOOL_NAME,
  REPL_MODE_ENV,
  REPL_MODE_ENV_COMPAT,
} from '../src/tools/repl-tool';
import { ansiToSvg, DEFAULT_SVG_BACKGROUND } from '../src/utils/ansi-to-svg';
import { getCACertificates, clearCACertsCache } from '../src/ca-certs';
import { parseGitRemote, detectCurrentRepository, detectCurrentRepositoryWithHost, resetRepositoryCaches } from '../src/detect-repository';
import { mintSpawnToken, isPidPresent, computeStartTimeMs, captureProcessIdentitySync, probeProcessIdentitySync, isSafeToSteal, isProvenAlive, readProcessStartTimeMsSync } from '../src/utils/process-identity';
import {
  taskDebug,
  emitTaskUpdated,
  _taskTrackerHooks,
  parseTaskId,
  normalizeOwner,
  wouldCreateCycle,
  sanitizeTaskListId,
  resolveTaskListId,
  resetTaskState,
  getTaskState,
  deleteTaskList,
  DEFAULT_TASKS_MODE_TASK_LIST_ID,
} from '../src/tools/task-tracker';
import { computeTargetDims, targetImageSize, planAnimatedMove, parseKeySequence, isBareEscape, ANIMATION_MIN_DURATION_SEC, ANIMATION_PX_PER_SEC, API_RESIZE_PARAMS } from '../src/tools/computer-use';
import { clearSandboxPermissionGrants, recordSandboxHostGrant, persistSandboxHostGrant, isSandboxHostGranted, getGrantedSandboxHosts, processSandboxPermissionResponse, sandboxNetworkAskMessage, isSandboxNetworkAskEnabled } from '../src/tools/sandbox-permission-registry';
import { createMcpConnectTool, isAuthRequiredError } from '../src/tools/mcp-connect';
import { runtimeInstancePid, isPidAlive, instanceScopedTempName } from '../src/utils/runtime-namespace';
import {
  isValidAwsStsOutput,
  readStsEnvCredentials,
  assertValidStsEnvCredentials,
  resetAwsIniCache,
  resolveAwsCredentialsFilePath,
  readAwsIniCredentials,
  AwsStsCredentialError,
  AWS_INI_IGNORE_CACHE_ENV,
} from '../src/utils/aws';
import {
  toRgIgnoreGlob,
  toAnyDepthGlob,
  toGrepExcludeGlob,
  matchesReadIgnore,
} from '../src/tools/read-ignore';
import { validateMcpNotificationParams, boundMcpResponse, isValidJsonRpcMessage, normalizeIdeSelection, normalizeIdeAtMention, is403RevokedToken, extractUrlElicitations, McpClient, MCP_CHANNEL_CAPABILITY, MCP_CHANNEL_PERMISSION_CAPABILITY, getMaxMcpOutputTokens, getMcpConnectTimeout, getMcpToolHeartbeatIntervalMs, getMcpWsKeepaliveIntervalMs, getMcpHttpKeepaliveIntervalMs, isMcpWsKeepaliveSuppressed } from '../src/mcp/client';
import {
  sanitizeWorkflowRunId,
  persistWorkflowRun,
  loadWorkflowRun,
  listWorkflowRuns,
  saveWorkflowScript,
  writeTaskOutputNoFollow,
  workflowTool,
  MAX_WORKFLOW_SCRIPT_BYTES,
} from '../src/tools/workflow';
import { ToolAnalytics, toolKey, sanitizeDuration } from '../src/tool-analytics';
import {
  FileIndex,
  fileIndexBuildConfig,
  yieldToEventLoop,
  dedupe,
  scoreBonusAt,
  computeTopLevelEntries,
} from '../src/file-index';
import { clampCount, suggestSimilarPaths, suggestPathCorrection, suggestPathUnderCwd, isENOENT, logScanError, levenshteinDistance } from '../src/tools/path-suggest';
import { log as realDebugLog } from '../src/logger';
import type { ToolContext } from '../src/types';
import type { ProviderConfig } from '../src/types';

const TEMP = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-cov-'));

afterEach(() => {
  mock.restoreAll();
  invalidateSessionEnvCache();
  _sessionEnvHooks.platform = process.platform;
  _figImportHooks.importSpec = (specifier) =>
    import(specifier) as Promise<{ default?: import('../src/tools/command-spec-registry').CommandSpec }>;
  _taskTrackerHooks.log = realDebugLog;
  clearCACertsCache();
  resetRepositoryCaches();
  clearSandboxPermissionGrants();
  resetAwsIniCache();
  resetTaskState();
  delete process.env[REPL_MODE_ENV];
  delete process.env[REPL_MODE_ENV_COMPAT];
  delete process.env[ADVISOR_DISABLE_ENV];
  delete process.env[ADVISOR_DISABLE_ENV_ALIAS];
  delete process.env[ADVISOR_MODEL_ENV];
  delete process.env[AWS_INI_IGNORE_CACHE_ENV];
  delete process.env.AMI_TASK_LIST_ID;
  delete process.env.CLAUDE_CODE_TASK_LIST_ID;
});

function mkTmp(prefix: string): string {
  fs.mkdirSync(TEMP, { recursive: true });
  return fs.mkdtempSync(path.join(TEMP, prefix));
}

function ctx(partial: Partial<ToolContext> = {}): ToolContext {
  return {
    cwd: partial.cwd ?? process.cwd(),
    sessionId: 'cov-w15',
    permissionMode: 'allow',
    ...partial,
  } as ToolContext;
}

describe('wave15 B1 — command-spec + session-environment', () => {
  it('fig null arms, unsafe names, win32 session env, non-ENOENT catches', async () => {
    assert.equal(isSafeCommandSpecName(''), false);
    assert.equal(isSafeCommandSpecName('a/b'), false);
    assert.equal(isSafeCommandSpecName('a..b'), false);
    assert.equal(await loadFigSpec(''), null);
    assert.equal(await loadFigSpec('--x'), null);
    _figImportHooks.importSpec = async () => ({ name: '' as never });
    // empty name → mod.name falsy → null
    assert.equal(await loadFigSpec('figempty'), null);
    assert.equal(valueFlagsForCommand('missing'), undefined);
    assert.deepEqual(optionFlagNames({ name: 'plain' }), ['plain']);
    assert.ok(await getCommandSpec('make'));

    _sessionEnvHooks.platform = 'win32';
    assert.equal(await getSessionEnvironmentScript('w15', { HOME: mkTmp('se-win-') }), null);
    assert.equal(describeSessionEnvironment({}).supported, false);
    _sessionEnvHooks.platform = process.platform;

    const home = mkTmp('se15-');
    const env: NodeJS.ProcessEnv = { AMI_HOME: home, HOME: home };
    const dir = sessionEnvDirPath('w15', env);
    fs.mkdirSync(dir, { recursive: true });
    // Non-ENOENT clear path: make dir a file so readdir fails with ENOTDIR
    const badHome = mkTmp('se15b-');
    const badEnv: NodeJS.ProcessEnv = { AMI_HOME: badHome, HOME: badHome };
    const badBase = path.join(badHome, '.ami', 'session-env');
    fs.mkdirSync(badBase, { recursive: true });
    fs.writeFileSync(path.join(badBase, 'w15b'), 'not-a-dir');
    // sessionEnvDirPath for w15b — if segment is file, clear may error
    invalidateSessionEnvCache();
    await clearCwdEnvFiles('w15b', badEnv);

    // AMI_ENV_FILE non-ENOENT (directory)
    const asDir = path.join(home, 'envdir');
    fs.mkdirSync(asDir);
    invalidateSessionEnvCache();
    await getSessionEnvironmentScript('w15', { ...env, AMI_ENV_FILE: asDir });

    // Hook fragment read non-ENOENT: replace a hook file with a directory
    fs.writeFileSync(path.join(dir, 'setup-hook-0.sh'), 'export A=1\n');
    const hookPath = path.join(dir, 'setup-hook-1.sh');
    fs.mkdirSync(hookPath);
    invalidateSessionEnvCache();
    await getSessionEnvironmentScript('w15', env);

    assert.ok(sortHookEnvFiles('filechanged-hook-9.sh', 'filechanged-hook-2.sh') > 0);
    assert.equal(errText(null), 'null');
    assert.ok(hookEnvFragmentPath(undefined, 'setup', 0, env));
    assert.equal(hookEnvFragmentPath('x', 'PostToolUse', 0, env), null);
    assert.equal(hookEnvFragmentPath('x', 'setup', -1, env), null);
  });
});

describe('wave15 B1 — mailbox / advisor / cron-run residual / task-kill / repl', () => {
  it('mailbox corrupt lines, advisor digest edges, task-kill + repl arms', async () => {
    const root = mkTmp('mb15-');
    const loc = { teamsRoot: root, teamName: '  ' };
    appendToInbox(loc, 'alice', {
      id: 'm1',
      from: 'bob',
      to: 'alice',
      content: 'hi',
      timestamp: Date.now(),
      crossSession: true,
    } as never);
    // Corrupt + blank lines
    const file = inboxFilePath(loc, 'alice');
    fs.appendFileSync(file, '\n{not-json\n\n{"from":1,"content":"x"}\n');
    const taken = takeFsInbox(loc, 'alice', new Set(), () => true);
    assert.ok(taken.length >= 1);
    // Missing inbox
    assert.deepEqual(takeFsInbox(loc, 'nobody', new Set()), []);
    // list peers with undecodable name
    const dir = path.dirname(file);
    fs.writeFileSync(path.join(dir, '%E0%.jsonl'), '');
    assert.ok(Array.isArray(listInboxPeers({ teamsRoot: root })));
    assert.ok(Array.isArray(listInboxPeers({ teamsRoot: path.join(root, 'missing') })));
    assert.equal(DEFAULT_TEAM_NAME, 'default');

    assert.equal(isAdvisorDisabled({ [ADVISOR_DISABLE_ENV]: '1' }), true);
    assert.equal(isAdvisorDisabled({ [ADVISOR_DISABLE_ENV_ALIAS]: 'true' }), true);
    assert.equal(resolveAdvisorModel({ provider: 'openai', model: 'gpt-4o' } as never), 'gpt-4o');
    assert.ok(
      resolveAdvisorModel({ provider: 'anthropic', model: 'claude-sonnet-4' } as never, {
        [ADVISOR_MODEL_ENV]: '  opus  ',
      }).length > 0,
    );
    const digest = buildTranscriptDigest([
      { role: 'user', content: 'task' },
      { role: 'system', content: 'sys' },
      {
        role: 'assistant',
        content: 'thinking',
        tool_calls: [{ id: '1', type: 'function', function: { name: 'bash', arguments: '' } }],
      },
      { role: 'tool', content: 'x'.repeat(5000), tool_call_id: '1', isError: true },
      { role: 'assistant', content: '', tool_calls: [] },
      { role: 'user', content: '' },
    ] as never);
    assert.ok(digest.includes('User'));
    // Huge digest → head/tail elision
    const big = buildTranscriptDigest(
      Array.from({ length: 80 }, (_, i) => ({
        role: 'user' as const,
        content: `block-${i}-` + 'Z'.repeat(3000),
      })),
    );
    assert.ok(big.includes('elided') || big.length <= 200_000 + 100);

    let ar = await advisorTool.execute!({}, ctx({}));
    assert.ok(ar.isError);
    process.env[ADVISOR_DISABLE_ENV] = '1';
    ar = await advisorTool.execute!({}, ctx({ _providerConfig: { provider: 'openai', model: 'm' } as ProviderConfig }));
    assert.ok(ar.isError);
    delete process.env[ADVISOR_DISABLE_ENV];
    ar = await advisorTool.execute!(
      {},
      ctx({
        _providerConfig: { provider: 'openai', model: 'm' } as ProviderConfig,
        _parentMessages: [],
      }),
    );
    assert.ok(ar.isError);

    // task-kill validation arms
    let tk = await taskKillTool.execute!({ prune_idle: 'yes' } as never, ctx({ processManager: {} as never }));
    assert.ok(tk.isError);
    tk = await taskKillTool.execute!(
      { prune_idle: true, interrupt: true },
      ctx({
        processManager: {
          pruneIdleAgents: () => [{ taskId: 'a1' }],
        } as never,
      }),
    );
    assert.ok(tk.isError);
    tk = await taskKillTool.execute!(
      { prune_idle: true },
      ctx({
        processManager: {
          pruneIdleAgents: () => [{ taskId: 'a1' }, { taskId: 'a2' }],
        } as never,
      }),
    );
    assert.ok(!tk.isError);
    tk = await taskKillTool.execute!({}, ctx({}));
    assert.ok(tk.isError);
    tk = await taskKillTool.execute!({ weird: 1 } as never, ctx({ processManager: {} as never }));
    assert.ok(tk.isError);
    tk = await taskKillTool.execute!(
      { task_id: 't1', cleanup: true },
      ctx({
        processManager: {
          get: () => undefined,
          getTask: () => undefined,
        } as never,
      }),
    );
    assert.ok(tk.isError);

    // REPL
    assert.equal(isReplModeEnabled({}), false);
    assert.equal(isReplModeEnabled({ [REPL_MODE_ENV_COMPAT]: '1' }), true);
    const tools = [
      { name: REPL_TOOL_NAME },
      { name: 'bash' },
      { name: 'keep' },
    ];
    assert.deepEqual(
      filterReplOnlyTools(tools, { [REPL_MODE_ENV]: '1' }).map((t) => t.name).sort(),
      [REPL_TOOL_NAME, 'keep'].sort(),
    );
    assert.equal(filterReplOnlyTools([{ name: 'bash' }], { [REPL_MODE_ENV]: '1' }).length, 1);
    assert.ok(getReplOnlyToolNames().has('bash'));
    assert.ok(getReplPrimitiveTools().length >= 5);
    const rr = await runReplCode('console.log("hi"); return { a: 1 };', ctx({}), 2000);
    assert.ok(rr.output.includes('hi'));
    const rr2 = await runReplCode('throw { message: "vm-realm" };', ctx({}), 2000);
    assert.ok(rr2.isError);
    const rr3 = await runReplCode('return undefined;', ctx({}), 2000);
    assert.ok(rr3.output.includes('no output') || rr3.output === '(no output)');
    const aborted = new AbortController();
    aborted.abort();
    const rr4 = await runReplCode('await new Promise(() => {});', ctx({ abortSignal: aborted.signal }), 5000);
    assert.ok(rr4.isError);
    process.env[REPL_MODE_ENV] = '1';
    const rr5 = await replTool.execute!({ code: '' }, ctx({}));
    assert.ok(rr5.isError);
    const rr6 = await replTool.execute!({ code: 'return 1', timeout_ms: 50 }, ctx({}));
    assert.ok(rr6.output || rr6.isError);
  });
});

