// Split from bash.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import { execCommand } from '../utils/shell';
import { detectDataExfiltration } from './bash-security';
import { shouldUseSandbox, wrapWithSandbox, describeSandboxFallbackWarning } from './bash-sandbox';

export const _pluginHintSession = new Set<string>();

/**
 * Test-only reset of the per-session plugin-hint dedup set (parity: the reference's
 * `resetHintSessionForTest`, hintRecommendation.ts L94-96), so a test can exercise
 * the first-surface path again without a fresh process.
 */
export function _resetPluginHintSessionForTest(): void {
  _pluginHintSession.clear();
}

let _cachedPermissionManager: InstanceType<typeof import('../permissions').PermissionManager> | null = null;

/**
 * Dependency seams for tests (mirrors the _enterWorktreeHooks pattern). Each
 * default is the real implementation, so production behaviour is unchanged.
 * Tests use node:test `mock.method` on this object to drive otherwise
 * unreachable arms: a fork-storm that never recovers (execCommand + sleep),
 * a command classifier that throws, and a statSync race during a git-checkout
 * discard check.
 */
export const _bashHooks = {
  execCommand: execCommand as typeof execCommand,
  sleep: (ms: number): Promise<void> => new Promise(r => setTimeout(r, ms)),
  classify: (command: string): string => {
    if (!_cachedPermissionManager) {
      const { PermissionManager } = require('../permissions');
      _cachedPermissionManager = new PermissionManager();
    }
    return _cachedPermissionManager!.classifyBashCommand(command);
  },
  existsSync: fs.existsSync as typeof fs.existsSync,
  statSync: fs.statSync as typeof fs.statSync,
  // Read back / clean up the shell layer's persisted full-stdout temp file so a
  // large command's complete output is spilled (not just the in-memory head+tail).
  readFileSync: fs.readFileSync as typeof fs.readFileSync,
  unlinkSync: fs.unlinkSync as typeof fs.unlinkSync,
  // realpath seam for the working-directory resolver (TOCTOU-safe resolve +
  // delete-recovery). Default is the real fs.realpathSync; tests drive the
  // not-found / recovery-exhausted branches through this seam.
  realpathSync: ((p: fs.PathLike): string => fs.realpathSync(p, 'utf8')) as (p: fs.PathLike) => string,
  // Defense-in-depth exfiltration re-check. validateBashSecurity already runs
  // detectDataExfiltration, so this standalone guard only fires if that upstream
  // check is ever narrowed; the seam lets tests exercise this safety net.
  detectDataExfiltration: detectDataExfiltration as typeof detectDataExfiltration,
  // Sandbox-decision seams: let tests drive the non-container sandbox path
  // (force shouldUseSandbox true, assert wrapWithSandbox is/ISN'T invoked) so the
  // dangerouslyDisableSandbox coercion is red-green verifiable without a real
  // namespace. Defaults are the real implementations — production is unchanged.
  shouldUseSandbox: shouldUseSandbox as typeof shouldUseSandbox,
  wrapWithSandbox: wrapWithSandbox as typeof wrapWithSandbox,
  // Weaker-fallback warning seam: lets tests drive the degraded-isolation advisory
  // (host sandbox fell back to ulimits-only while a carve-out was requested)
  // deterministically without a host that actually lacks `unshare`. Default is the
  // real pure helper — production surfaces the live backend decision.
  describeSandboxFallbackWarning: describeSandboxFallbackWarning as typeof describeSandboxFallbackWarning,
};
