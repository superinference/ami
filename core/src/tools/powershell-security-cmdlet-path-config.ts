// Split from powershell-security.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import type { ParsedCommandElement } from './powershell-parser';
import type { CmdletPathConfig } from './powershell-security-powershell-readonly-config';

// ---------------------------------------------------------------------------
// AST-based PowerShell security validator.
//
// Mirrors the reference's PowerShellTool/powershellSecurity.ts
// `powershellCommandIsSafe(command, parsed)`: the ordered validator chain that
// consumes a native-parsed `ParsedPowerShellCommand` AST (from
// powershell-parser.ts's `parsePowerShellCommand`) and, crucially, FAILS SAFE —
// a command whose AST could not be parsed (`valid === false`) returns `ask`,
// never `allow`.
//
// This complements the textual `detectDangerousPowerShellCommand` /
// `detectPowerShellExecution` guards used in the synchronous bash-security path:
// those run over EVERY shell command (no pwsh spawn) and therefore must keep the
// broad AST-only signals OFF to avoid over-flagging POSIX. When a REAL pwsh AST
// is available, this function adds the structural checks the textual path cannot
// safely do (dynamic command name via the StringConstant allowlist; subexpression
// / expandable-string / splatting / member-invocation signals; positional
// -FilePath/-MemberName binding; script-block injection triage; CLM type-literal
// allowlist; env: scope manipulation; AST-alias-aware Invoke-Expression) and
// DELEGATES the cmdlet/type-name hazards to the one canonical textual detector so
// there is no second, parallel implementation of them.
// ---------------------------------------------------------------------------

/** Result of the AST-based validator (parity with the reference's shape). */
export type PowerShellSecurityResult = {
  behavior: 'passthrough' | 'ask';
  message?: string;
};

