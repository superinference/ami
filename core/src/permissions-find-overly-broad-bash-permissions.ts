// Split from permissions.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as path from 'path';
import { extractCommandPaths } from './tools/bash-security';
import { permissionRuleSourceDisplayString } from './permissions-permission-mode-aliases';
import type { PermissionRule } from './permissions-permission-mode-aliases';
import { WINDOWS_DRIVE_ROOT_REGEX, isDangerousRemovalPath } from './permissions-get-paths-for-permission-check';
import { splitCompoundCommand } from './permissions-strip-output-redirections';
import type { DangerousPermissionInfo, PermissionRuleValue } from './permissions-validate-permission-update';
import { stripEnvVarPrefix, normalizeToolName, permissionRuleValueFromString } from './permissions-bash-rule-matching';
import { userHomeDir } from './utils/path';

/**
 * The SINGLE canonical "is this an overly-broad bash allow?" predicate (shared by
 * core {@link PermissionManager}'s load-time strip and cli config-resolver's
 * warning/opt-in strip — no second definition, cf. No-Duplication Rule). True when
 * a bash (or all-tools `*`) `allow` rule has NO content restriction and therefore
 * auto-approves EVERY bash command — the YOLO / bypass-permissions equivalent:
 * `rule.pattern ? … : true` in {@link PermissionManager.check} matches a
 * pattern-less rule against every command, as does an empty or `*` pattern, and a
 * `*`-tool allow spans bash too. A param-scoped rule is NOT broad (it still
 * constrains the input), nor is any deny / non-bash-and-non-`*` rule. Mirrors
 * the reference's `isOverlyBroadBashAllowRule` (utils/permissions/permissionSetup.ts
 * L349-355 — `Bash`, `Bash(*)`, `Bash()` all parse to a Bash allow with no
 * ruleContent). Interpreter-prefix forms (`python:*`, `node*`) are a SEPARATE,
 * broader hazard class handled by the cli detector on top of this predicate.
 */
export function isOverlyBroadBashAllowRule(rule: PermissionRule): boolean {
  if (rule.action !== 'allow') return false;
  if (rule.paramPattern && Object.keys(rule.paramPattern).length > 0) return false;
  const targetsBash = normalizeToolName(rule.tool) === 'bash' || rule.tool === '*';
  if (!targetsBash) return false;
  const p = rule.pattern;
  return p === undefined || p === '' || p.trim() === '*';
}

/** True when a PARSED rule value (a `Tool(content)` spec, as from a `--allow`
 *  flag) is an overly-broad bash allow — the value-level twin of
 *  {@link isOverlyBroadBashAllowRule}, which takes a loaded {@link PermissionRule}.
 *  A pattern-less / empty / `*` bash (or all-tools `*`) spec auto-approves every
 *  bash command. */
export function isOverlyBroadBashAllowRuleValue(value: PermissionRuleValue): boolean {
  const targetsBash = normalizeToolName(value.toolName) === 'bash' || value.toolName === '*';
  if (!targetsBash) return false;
  const c = value.ruleContent;
  return c === undefined || c === '' || c.trim() === '*';
}

/**
 * Scan loaded `allow` rules AND raw CLI `--allow` tool specs for overly-broad bash
 * grants (the YOLO / bypass-permissions equivalent) and return a structured
 * {@link DangerousPermissionInfo} per hit, so a UI / `/permissions` surface can
 * warn the user that a rule silently grants full shell autonomy. Mirrors the reference's
 * `findOverlyBroadBashPermissions` (utils/permissions/permissionSetup.ts
 * L376-412): it checks both persisted rules and the ephemeral `--allow` flag list,
 * tagging the latter with the `cliArg` source and `--allow` display. Uses the
 * single canonical breadth detector ({@link isOverlyBroadBashAllowRule} /
 * {@link isOverlyBroadBashAllowRuleValue}) — no second classifier.
 */
export function findOverlyBroadBashPermissions(
  rules: readonly PermissionRule[],
  cliAllowedTools: readonly string[] = [],
): DangerousPermissionInfo[] {
  const found: DangerousPermissionInfo[] = [];
  for (const rule of rules) {
    if (isOverlyBroadBashAllowRule(rule)) {
      found.push({
        ruleValue: { toolName: rule.tool, ruleContent: rule.pattern },
        source: rule.source ?? 'session',
        ruleDisplay: 'bash(*)',
        sourceDisplay: permissionRuleSourceDisplayString(rule.source),
      });
    }
  }
  for (const spec of cliAllowedTools) {
    const parsed = permissionRuleValueFromString(spec);
    if (isOverlyBroadBashAllowRuleValue(parsed)) {
      found.push({
        ruleValue: parsed,
        source: 'cliArg',
        ruleDisplay: 'bash(*)',
        sourceDisplay: '--allow',
      });
    }
  }
  return found;
}

/**
 * True when `command` contains an `rm`/`rmdir` invocation whose target resolves
 * to a catastrophic path ({@link isDangerousRemovalPath}). Such a removal must
 * ALWAYS confirm explicitly — it can never be silently auto-allowed by a wildcard
 * allow rule or by a blanket auto-allow mode. Compound-command aware (each
 * `&&`/`||`/`;`/`|` segment is inspected independently) and tilde-aware (`~`
 * expands to the home directory; relative operands resolve against `cwd`), so
 * `rm -rf ~`, `rm -rf /srv`, `rm -rf *` and `rm -rf C:\` are all caught even
 * where the enumerated system-directory hardline list is not. Mirrors the reference's
 * BashTool `checkDangerousRemovalPaths` (tools/BashTool/pathValidation.ts).
 */
export function commandHasDangerousRemoval(command: string, cwd: string = process.cwd()): boolean {
  for (const segment of splitCompoundCommand(command)) {
    const trimmed = stripEnvVarPrefix(segment, /* safeEnvOnly */ false).trim();
    const base = trimmed.split(/\s+/)[0];
    if (base !== 'rm' && base !== 'rmdir') continue;
    for (const rawPath of extractCommandPaths(trimmed)) {
      // Strip surrounding quotes, then expand a leading `~` / resolve relatives —
      // mirroring the reference's expandTilde + resolve(cwd, …) before the predicate.
      const cleaned = rawPath.replace(/^['"]|['"]$/g, '');
      let resolved: string;
      if (cleaned === '~' || cleaned.startsWith('~/')) {
        resolved = path.join(userHomeDir(), cleaned.slice(1));
      } else if (path.isAbsolute(cleaned) || WINDOWS_DRIVE_ROOT_REGEX.test(cleaned.replace(/\\/g, '/'))) {
        resolved = cleaned;
      } else {
        resolved = path.resolve(cwd, cleaned);
      }
      if (isDangerousRemovalPath(resolved)) return true;
    }
  }
  return false;
}
