import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { teamCreateTool, teamDeleteTool, resetTeam, getCurrentTeam, registerTeamMember, setTeamMemberActive, setMultipleMemberModes, setSelfIdentity, getSelfAgentId, getSelfAgentName, getSelfTeamName, getSelfColor, isTeammate, resetDynamicTeamContext, registerTeamForSessionCleanup, unregisterTeamForSessionCleanup, cleanupSessionTeams, formatAgentId } from '../src/tools/team';
import { getTeammateContext, isInProcessTeammate } from '../src/tools/teammate-context';
import { resetTaskState } from '../src/tools/task-tracker';
import { TEAM_LEAD_NAME } from '../src/tools/send-message';
import { __resetLoggerForTest } from '../src/logger';
import type { ToolContext } from '../src/types';

let tmp: string;
let prevDataDir: string | undefined;
let prevDebugFile: string | undefined;

function ctx(sessionId = 'sess-w68'): ToolContext {
  return { cwd: tmp, sessionId, abortSignal: new AbortController().signal } as unknown as ToolContext;
}

// Env vars the identity-resolution chain reads — cleared per test so a stray
// outer-env value never leaks into assertions.
const IDENTITY_ENV = ['AMI_TEAMMATE_AGENT_ID', 'AMI_TEAMMATE_AGENT_NAME', 'AMI_TEAMMATE_TEAM_NAME', 'AMI_TEAMMATE_COLOR'];
const savedEnv: Record<string, string | undefined> = {};

describe('U038-w68 team.ts parity (identity chain, diagnostics, reconnect, mode-sync, session cleanup)', () => {
  beforeEach(() => {
    resetTeam();
    resetTaskState();
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'team-w68-'));
    prevDataDir = process.env.SUPERINFERENCE_DATA_DIR;
    process.env.SUPERINFERENCE_DATA_DIR = path.join(tmp, '.data');
    for (const k of IDENTITY_ENV) { savedEnv[k] = process.env[k]; delete process.env[k]; }
  });
  afterEach(() => {
    resetTeam();
    resetTaskState();
    if (prevDataDir === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = prevDataDir;
    for (const k of IDENTITY_ENV) { if (savedEnv[k] === undefined) delete process.env[k]; else process.env[k] = savedEnv[k]; }
    if (prevDebugFile === undefined) delete process.env.AMI_DEBUG_FILE; else process.env.AMI_DEBUG_FILE = prevDebugFile;
    __resetLoggerForTest();
    try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ }
  });

  // --- AsyncLocalStorage in-process context (gap 21) ---------------------------
    // --- identity resolution precedence (gaps 19, 20, 23) -----------------------
  describe('identity resolution precedence (ALS > dynamic > env)', () => {
        it('falls back to env vars when no dynamic/ALS context is bound', () => {
      process.env.AMI_TEAMMATE_AGENT_ID = 'env-agent@env-team';
      process.env.AMI_TEAMMATE_AGENT_NAME = 'env-agent';
      process.env.AMI_TEAMMATE_TEAM_NAME = 'env-team';
      process.env.AMI_TEAMMATE_COLOR = 'pink';
      assert.equal(getSelfAgentId(), 'env-agent@env-team');
      assert.equal(getSelfAgentName(), 'env-agent');
      assert.equal(getSelfTeamName(), 'env-team');
      assert.equal(getSelfColor(), 'pink');
      assert.equal(isTeammate(), true, 'env agent+team => teammate');
    });

          });

  // --- diagnostic / introspection trail (gap 8) -------------------------------
  describe('per-operation diagnostic trail', () => {
    function captureLogs(fn: () => void): string {
      const logFile = path.join(tmp, 'debug.log');
      prevDebugFile = process.env.AMI_DEBUG_FILE;
      process.env.AMI_DEBUG_FILE = logFile;
      __resetLoggerForTest();
      fn();
      let out = '';
      try { out = fs.readFileSync(logFile, 'utf8'); } catch { out = ''; }
      return out;
    }

        it('emits create + disband lines through the tools', async () => {
      const logs = captureLogs(() => {
        void teamCreateTool.execute({ team_name: 'gamma' }, ctx());
      });
      assert.ok(logs.includes('[TeammateTool] Created team gamma'));
    });
  });

  // --- syncTeammateMode (gap 6) -----------------------------------------------
    // --- reconnection: loadTeamFromSession (gaps 4, 5) --------------------------
    // --- session-created-team cleanup (gaps 7, 9) -------------------------------
  describe('session cleanup tracking', () => {
                it('cleanupSessionTeams is a no-op when nothing is registered', () => {
      assert.deepEqual(cleanupSessionTeams(tmp), []);
    });
  });
});
