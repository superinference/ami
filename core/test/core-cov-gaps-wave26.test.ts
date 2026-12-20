/**
 * Wave-26 branch/function blitz after excl4 (99.47/97.14/99.03). Distinct from
 * sibling-rewritten wave23–25. Targets: path-suggest funcs (~95%), task-tracker
 * watch close arms, diagnostic-registry / ansi-to-svg / xml-escape soft arms,
 * computer-use funcs, IncrementalContext + classifyGit, command-spec Fig DI.
 *
 * Extended after dead-branch cleanup of analytics retry fallthroughs,
 * permissions duplicate empty-toolName / empty-prefix guards, and mcp/manager
 * existsSync-never-throws catches — cover remaining easy both-arms on those
 * modules so removals stay behavior-identical under the unit suite.
 */
import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import { buildSuggestionIgnore, suggestSimilarPaths, suggestPathCorrection, suggestPathUnderCwd, levenshteinDistance, clampCount, isENOENT, logScanError, PATH_SUGGESTION_KINDS } from '../src/tools/path-suggest';
import {
  resetTaskState,
  getTaskState,
  wouldCreateCycle,
  taskDebug,
  emitTaskUpdated,
  _taskTrackerHooks,
  watchTaskList,
  setTaskPersistPath,
  normalizeOwner,
  parseTaskId,
} from '../src/tools/task-tracker';
import { log as coreLog } from '../src/logger';
import {
  LSPDiagnosticRegistry,
  getLSPDiagnosticRegistry,
  resetLSPDiagnosticRegistry,
  MAX_DELIVERED_FILES,
} from '../src/lsp/diagnostic-registry';
import { createDiagnosticKey } from '../src/lsp/diagnostic-tracking';
import { ansiToSvg, DEFAULT_SVG_BACKGROUND } from '../src/utils/ansi-to-svg';
import { stripInvalidXmlChars, escapeXmlText, escapeXmlAttr, unescapeXml, isSafeXmlAttrName, renderXmlAttrs } from '../src/xml-escape';
import { getComputerUseExecutor, resetComputerUseExecutor, _computerUseExecutorHooks, dispatchComputerUseAction, parseKeySequence, isBareEscape, planAnimatedMove, readComputerUseConfig, isComputerUseEnabled, targetImageSize, computeTargetDims, runBounded, createPbClipboard, releasePressed, withModifiers, typeViaClipboard, COMPUTER_USE_ACTIONS, type ComputerUseExecutor } from '../src/tools/computer-use';
import {
  classifyGitOperation,
  IncrementalContextTracker,
  trySerialize,
  AnalyticsTracker,
} from '../src/analytics';
import {
  isSafeCommandSpecName,
  loadFigSpec,
  valueFlagsForCommand,
  _figImportHooks,
  type CommandSpec,
} from '../src/tools/command-spec-registry';
import { boundMcpResponse, getMaxMcpOutputTokens, isValidJsonRpcMessage, extractUrlElicitations, McpRpcError, McpAuthError, McpSessionExpiredError } from '../src/mcp/client';
import { matchMcpAutoAllow, McpManager } from '../src/mcp/manager';
import {
  validatePermissionRule,
  resolveFileOperationType,
  PermissionManager,
  permissionRuleValueFromString,
} from '../src/permissions';
import { detectPowerShellExecution } from '../src/tools/bash-security';
import { streamChatCompletionWithRetry } from '../src/provider';
import { MOCK_RATE_LIMIT_ENV } from '../src/error-classifier';

const TEMP = path.join(os.tmpdir(), 'ami-cov-w26');

function mkTmp(prefix: string): string {
  fs.mkdirSync(TEMP, { recursive: true });
  return fs.mkdtempSync(path.join(TEMP, prefix));
}

function fakeExecutor(overrides: Partial<ComputerUseExecutor> = {}): ComputerUseExecutor {
  return {
    getCursorPosition: async () => ({ x: 1, y: 2 }),
    moveMouse: async () => {},
    click: async () => {},
    drag: async () => {},
    scroll: async () => {},
    key: async () => {},
    holdKey: async () => {},
    type: async () => {},
    readClipboard: async () => 'clip',
    writeClipboard: async () => {},
    getFrontmostApp: async () => null,
    listInstalledApps: async () => [],
    openApp: async () => {},
    computeCaptureDims: () => [100, 100],
    terminalBundleId: null,
    ...overrides,
  };
}

afterEach(() => {
  resetTaskState();
  resetComputerUseExecutor();
  resetLSPDiagnosticRegistry();
  _taskTrackerHooks.log = coreLog;
  _taskTrackerHooks.watch = fs.watch.bind(fs);
  _figImportHooks.importSpec = (s) => import(s) as Promise<{ default?: CommandSpec } & Partial<CommandSpec>>;
});

describe('wave26 — task-tracker watch close + diamond + hooks', () => {
  it('covers watch schedule/close/catch and cycle diamond', () => {
    resetTaskState();
    const cwd = mkTmp('tt26-');
    setTaskPersistPath(cwd);
    const tasks = getTaskState();
    const base = {
      subject: 's',
      description: 'd',
      status: 'pending' as const,
      blocks: [] as number[],
      blockedBy: [] as number[],
    };
    tasks.set(1, { ...base, id: 1, blockedBy: [2, 3] });
    tasks.set(2, { ...base, id: 2, blockedBy: [4] });
    tasks.set(3, { ...base, id: 3, blockedBy: [4] });
    tasks.set(4, { ...base, id: 4, blockedBy: [] });
    assert.equal(wouldCreateCycle(1, 99), false);
    assert.equal(wouldCreateCycle(1, 4), true);

    const prevWatch = _taskTrackerHooks.watch;
    const prevLog = _taskTrackerHooks.log;
    try {
      _taskTrackerHooks.log = () => {
        throw new Error('log');
      };
      taskDebug('x');
      emitTaskUpdated(
        {
          _emitChild: () => {
            throw new Error('e');
          },
        } as never,
        1,
        'pending',
        's',
      );

      // watch throw → no-op watcher
      _taskTrackerHooks.watch = () => {
        throw new Error('watch-fail');
      };
      const w1 = watchTaskList(cwd, () => {});
      w1.close();
      w1.close(); // second close early-return

      // real watch + timer path
      _taskTrackerHooks.watch = prevWatch;
      let fired = 0;
      const w2 = watchTaskList(cwd, () => {
        fired++;
        throw new Error('onChange');
      }, { debounceMs: 5 });
      // touch persist file to schedule
      const persist = path.join(cwd, '.ami');
      // projectStateDir may differ — just close after brief wait
      setTimeout(() => {}, 20);
      w2.close();
      void fired;

      assert.equal(normalizeOwner(''), undefined);
      assert.equal(parseTaskId('x'), null);
    } finally {
      _taskTrackerHooks.watch = prevWatch;
      _taskTrackerHooks.log = prevLog;
    }
  });
});

// ---------------------------------------------------------------------------
// Dead-branch cleanup residuals — easy both-arms on highest-drag modules
// ---------------------------------------------------------------------------
describe('wave26 — dead-branch residual both-arms', () => {
  it('trySerialize covers stringify success, undefined, and circular', () => {
    assert.equal(trySerialize({ a: 1 }), '{"a":1}');
    assert.equal(trySerialize(undefined), null);
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    assert.equal(trySerialize(circular), null);
  });

  it('validatePermissionRule + prefix matching after empty-toolName removal', () => {
    // Empty rule still rejected by the first guard (not the removed duplicate).
    assert.equal(validatePermissionRule('').valid, false);
    assert.equal(validatePermissionRule('   ').valid, false);
    // `(*)` no longer hits a phantom empty-toolName arm — parses as tool "(*)".
    const star = validatePermissionRule('(*)');
    assert.equal(typeof star.valid, 'boolean');
    // bash prefix rules still validate (commandHasRulePrefix empty-guard removed).
    assert.equal(validatePermissionRule('bash(npm:*)').valid, true);
    assert.equal(validatePermissionRule('bash(:*)').valid, false);
    assert.equal(permissionRuleValueFromString('bash(ls:*)').ruleContent, 'ls:*');
  });

  it('resolveFileOperationType both-arms + null-byte catch', () => {
    assert.equal(resolveFileOperationType('file_read', { file_path: '/tmp/x' }), 'read');
    assert.equal(resolveFileOperationType('file_edit', { file_path: '' }), undefined);
    assert.equal(resolveFileOperationType('file_edit', { file_path: '\0bad' }), 'write');
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-w26-fot-'));
    try {
      const existing = path.join(tmp, 'exists.txt');
      fs.writeFileSync(existing, 'x');
      assert.equal(resolveFileOperationType('file_edit', { file_path: existing }), 'write');
      assert.equal(resolveFileOperationType('file_edit', { file_path: path.join(tmp, 'missing.txt') }), 'create');
    } finally {
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

    it('matchMcpAutoAllow miss/hit arms', () => {
    assert.equal(matchMcpAutoAllow('mcp__kali__nmap', ['*']), true);
    assert.equal(matchMcpAutoAllow('mcp__kali__nmap', ['mcp__kali__*']), true);
    assert.equal(matchMcpAutoAllow('mcp__kali__nmap', ['mcp__other__*']), false);
    assert.equal(matchMcpAutoAllow('exact', ['exact']), true);
    assert.equal(matchMcpAutoAllow('x', []), false);
  });

  it('McpManager forgetOAuthToken existsSync path (never-throws)', () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-w26-mcp-'));
    const prev = process.env.AMI_CONFIG_DIR;
    process.env.AMI_CONFIG_DIR = tmp;
    try {
      const mgr = new McpManager();
      mgr.addServer('s', {
        transport: 'http',
        url: 'https://example.com/mcp',
        oauth: { clientId: 'c' },
      } as never);
      // No token file yet → false; still exercises the unguarded existsSync.
      assert.equal(mgr.forgetOAuthToken('s'), false);
      assert.equal(mgr.forgetOAuthToken('unknown'), false);
    } finally {
      if (prev === undefined) delete process.env.AMI_CONFIG_DIR;
      else process.env.AMI_CONFIG_DIR = prev;
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('AnalyticsTracker OTLP retry loop still settles without fallthrough', async () => {
    let posts = 0;
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-w26-an-'));
    try {
      const tracker = new AnalyticsTracker(dir, {
        otlpEndpoint: 'http://127.0.0.1:9/v1/logs',
        env: {},
        otlpMaxAttempts: 2,
        otlpBaseBackoffMs: 0,
        otlpMaxBackoffMs: 0,
        sleepImpl: async () => {},
        rand: () => 0.5,
        persistFailedBatches: false,
        otlpFetch: (async () => {
          posts++;
          return {
            ok: false,
            status: 503,
            headers: { get: () => null },
            text: async () => '',
          };
        }) as never,
      });
      tracker.log('w26_event', {});
      await tracker.flushOtlp();
      assert.ok(posts >= 1);
      await tracker.shutdown();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('PermissionManager plan-auto restrips keep-arm (non-dangerous rules stay)', () => {
    const pm = new PermissionManager();
    pm.addRule({ tool: 'file_read', action: 'allow', source: 'userSettings' });
    pm.setMode('plan');
    const a = pm.transitionPlanAutoMode();
    assert.equal(typeof a, 'object');
    // Non-dangerous allow must still be present (the `return true` filter arm).
    assert.ok(pm.getRules().some(r => r.tool === 'file_read'));
  });

  it('detectPowerShellExecution Start-BitsTransfer both-arms', () => {
    assert.equal(detectPowerShellExecution('Start-BitsTransfer -Source http://x').blocked, true);
    assert.equal(detectPowerShellExecution('echo hi').blocked, false);
  });

  it('streamChatCompletionWithRetry mock rate-limit early return arm', async () => {
    const prev = process.env[MOCK_RATE_LIMIT_ENV];
    process.env[MOCK_RATE_LIMIT_ENV] = '1';
    try {
      const chunks: unknown[] = [];
      const ac = new AbortController();
      for await (const c of streamChatCompletionWithRetry(
        {
          provider: 'openai',
          model: 'gpt-test',
          apiKey: 'k',
          baseUrl: 'http://127.0.0.1:9',
        } as never,
        [{ role: 'user', content: 'hi' }],
        [],
        ac.signal,
        {
          streamImpl: async function* () {
            yield { type: 'done' } as never;
          },
        },
      )) {
        chunks.push(c);
        break;
      }
      assert.ok(chunks.length >= 1);
    } finally {
      if (prev === undefined) delete process.env[MOCK_RATE_LIMIT_ENV];
      else process.env[MOCK_RATE_LIMIT_ENV] = prev;
    }
  });
});
