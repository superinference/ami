// Split from powershell-parser.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { execFile } from 'node:child_process';
import { whichSync } from '../utils/which';
import type { CommandElementChild, CommandElementType, ParsedCommandElement, ParsedPowerShellCommand, ParsedRedirection, ParsedStatement, PipelineElementType, RawParsedOutput, RawPipelineElement, RawRedirection, RawStatement, RedirectionOperator, StatementType } from './powershell-parser-parse-script-body';

/** Map raw .NET AST type name to our CommandElementType union. */
export function mapElementType(
  rawType: string,
  expressionType?: string,
): CommandElementType {
  switch (rawType) {
    case 'ScriptBlockExpressionAst':
      return 'ScriptBlock';
    case 'SubExpressionAst':
    case 'ArrayExpressionAst':
      // SECURITY: @() (ArrayExpressionAst) is a sibling of $() not a subclass,
      // but both evaluate arbitrary pipelines with side effects, e.g.
      // `Get-ChildItem @(Remove-Item ./data)`. Map both to SubExpression so
      // hasSubExpressions fires.
      return 'SubExpression';
    case 'ExpandableStringExpressionAst':
      return 'ExpandableString';
    case 'InvokeMemberExpressionAst':
    case 'MemberExpressionAst':
      return 'MemberInvocation';
    case 'VariableExpressionAst':
      return 'Variable';
    case 'StringConstantExpressionAst':
    case 'ConstantExpressionAst':
      // Numeric literals (ConstantExpressionAst) are inert values, not code —
      // treat like string constants so `-Seconds:5` is not a false positive.
      return 'StringConstant';
    case 'CommandParameterAst':
      return 'Parameter';
    case 'ParenExpressionAst':
      return 'SubExpression';
    case 'CommandExpressionAst':
      // Delegate to the wrapped expression type so nested SubExpression /
      // ExpandableString / ScriptBlock are caught without a manual list.
      if (expressionType) return mapElementType(expressionType);
      return 'Other';
    default:
      return 'Other';
  }
}

/**
 * Strip a module prefix (`Module\Cmdlet` → `Cmdlet`) but NOT drive letters
 * (`C:\`), UNC (`\\server`), or relative (`.\`, `..\`) paths, so file-path
 * commands stay classified as applications.
 */
export function stripModulePrefix(name: string): string {
  const idx = name.lastIndexOf('\\');
  if (idx < 0) return name;
  if (
    /^[A-Za-z]:/.test(name) ||
    name.startsWith('\\\\') ||
    name.startsWith('.\\') ||
    name.startsWith('..\\')
  )
    return name;
  return name.substring(idx + 1);
}

// ---------------------------------------------------------------------------
// Spawn runtime — injectable so the full parse pipeline is testable without a
// real pwsh. Default resolves pwsh/powershell via whichSync and runs it with
// execFile under a timeout.
// ---------------------------------------------------------------------------

export type PwshSpawnResult = {
  stdout: string;
  stderr: string;
  timedOut: boolean;
  failed: boolean;
  exitCode: number | null;
};

export type PwshRuntime = {
  /** Resolve the pwsh/powershell executable path, or null if unavailable. */
  resolvePwshPath: () => string | null;
  /** Spawn pwsh with the given args under a timeout. Never rejects. */
  spawn: (
    pwshPath: string,
    args: string[],
    timeoutMs: number,
  ) => Promise<PwshSpawnResult>;
};

/** Windows executable extensions stripped from bare (path-free) names. */
export const WINDOWS_PATHEXT = /\.(exe|cmd|bat|com)$/;

// ---------------------------------------------------------------------------
// Analysis helpers — derived from the parsed AST structure.
// ---------------------------------------------------------------------------

