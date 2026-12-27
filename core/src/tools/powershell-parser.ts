/**
 * PowerShell AST-based command structural analysis — the reference parity.
 *
 * On Windows AMI tells the model to use PowerShell, yet the only command
 * security it had was the bash/zsh/cmd-oriented regex layer in
 * `bash-security.ts` (plus the text heuristics in `detectPowerShellExecution`).
 * PowerShell syntax — cmdlets, pipelines, subexpressions `$( )`, `@()` array
 * evaluation, script blocks, splatting, nested control-flow commands, and
 * hashtable-embedded redirections — was never *structurally* analysed, so
 * PowerShell-specific permission bypasses went undetected.
 *
 * This module mirrors the reference's `utils/powershell/parser.ts`. It parses a
 * PowerShell command with the native .NET AST parser (spawning `pwsh`/
 * `powershell` with `Parser::ParseInput` via `-EncodedCommand`) into a
 * structured {@link ParsedPowerShellCommand}, and provides the pure-TS analysis
 * layer that reasons about that structure instead of raw text:
 *
 *  - alias → canonical cmdlet resolution ({@link COMMON_ALIASES},
 *    {@link resolveToCanonical}) with a prototype-pollution-safe table and the
 *    deliberate PS-Core native-.exe-collision omissions (sort/curl/wget/sc);
 *  - deep redirection hoisting + `$null` sink exemption
 *    ({@link transformStatement}, {@link getFileRedirections},
 *    {@link isNullRedirectionTarget});
 *  - security-flag derivation from the AST element types with a
 *    belt-and-suspenders `securityPatterns` cross-check ({@link deriveSecurityFlags});
 *  - non-ASCII cmdlet homoglyph defense, module-prefix stripping, parameter /
 *    abbreviation detection, and a platform-gated UTF-8 byte-budget length gate.
 *
 * The spawn runtime is injectable ({@link __setPwshRuntimeForTest}) so the full
 * parse pipeline is exercisable without a real `pwsh` on the host.
 *
 * [FUNCTIONAL CHANGE] New module — structural PowerShell command analysis
 * (the reference parity, parser.ts). Additive: the existing regex-based
 * `detectPowerShellExecution` text heuristics are retained alongside it.
 */

import 'node:child_process';
import '../utils/which';
import { FIXED_ARGV_OVERHEAD, PARSE_SCRIPT_BODY, SAFETY_MARGIN, UNIX_MAX_COMMAND_LENGTH, WINDOWS_ARGV_CAP } from './powershell-parser-parse-script-body';
import type { CommandElementType, ParsedCommandElement, ParsedPowerShellCommand, RawParsedOutput } from './powershell-parser-parse-script-body';
import { WINDOWS_PATHEXT } from './powershell-parser-transform-command-ast';
import type { PwshRuntime, PwshSpawnResult } from './powershell-parser-transform-command-ast';
export { COMMAND_ELEMENT_TYPES, PARSE_SCRIPT_BODY, PIPELINE_ELEMENT_TYPES, REDIRECTION_OPERATORS, STATEMENT_TYPES } from './powershell-parser-parse-script-body';
export type { CommandElementChild, CommandElementType, ParseError, ParsedCommandElement, ParsedPowerShellCommand, ParsedRedirection, ParsedStatement, ParsedVariable, PipelineElementType, RawCommandElement, RawParsedOutput, RawPipelineElement, RawRedirection, RawStatement, RedirectionOperator, StatementType } from './powershell-parser-parse-script-body';
export { mapElementType, stripModulePrefix } from './powershell-parser-transform-command-ast';
export type { PwshRuntime, PwshSpawnResult } from './powershell-parser-transform-command-ast';
const ENCODED_CMD_WRAPPER = `$EncodedCommand = ''\n`.length;
const SCRIPT_CHARS_BUDGET = ((WINDOWS_ARGV_CAP - FIXED_ARGV_OVERHEAD) * 3) / 8;
const CMD_B64_BUDGET =
  SCRIPT_CHARS_BUDGET - PARSE_SCRIPT_BODY.length - ENCODED_CMD_WRAPPER;
/** Unit: UTF-8 BYTES. Compare against Buffer.byteLength, not .length. */
export const WINDOWS_MAX_COMMAND_LENGTH = Math.max(
  0,
  Math.floor((CMD_B64_BUDGET * 3) / 4) - SAFETY_MARGIN,
);
/** The command-length cap for `platform`, in UTF-8 bytes. */
export function maxCommandLengthFor(platform: NodeJS.Platform): number {
  return platform === 'win32' ? WINDOWS_MAX_COMMAND_LENGTH : UNIX_MAX_COMMAND_LENGTH;
}
/** Unit: UTF-8 BYTES (see note above). Platform-gated. */
export const MAX_COMMAND_LENGTH = maxCommandLengthFor(process.platform);

// Error IDs representing transient process failures — evicted from the cache so
// subsequent calls retry. Deterministic failures (CommandTooLong, syntax errors
// from a successful parse) stay cached.
// ---------------------------------------------------------------------------
// Alias canonicalisation.
// ---------------------------------------------------------------------------

/**
 * Common PowerShell aliases mapped to their canonical cmdlet names. Uses
 * Object.create(null) so attacker-controlled command names like 'constructor'
 * or '__proto__' return undefined, not inherited Object.prototype properties.
 *
 * SECURITY: sort/curl/wget/sc are DELIBERATELY omitted — on PS Core 6+ those
 * resolve to native .exe, so mapping them would auto-allow the wrong program.
 */
export const COMMON_ALIASES: Record<string, string> = Object.assign(
  Object.create(null) as Record<string, string>,
  {
    ls: 'Get-ChildItem',
    dir: 'Get-ChildItem',
    gci: 'Get-ChildItem',
    cat: 'Get-Content',
    type: 'Get-Content',
    gc: 'Get-Content',
    cd: 'Set-Location',
    sl: 'Set-Location',
    chdir: 'Set-Location',
    pushd: 'Push-Location',
    popd: 'Pop-Location',
    pwd: 'Get-Location',
    gl: 'Get-Location',
    gi: 'Get-Item',
    gp: 'Get-ItemProperty',
    ni: 'New-Item',
    mkdir: 'New-Item',
    // `md` is PowerShell's built-in alias for `mkdir`. resolveToCanonical is
    // single-hop (no md→mkdir→New-Item chaining), so it needs its own entry.
    md: 'New-Item',
    ri: 'Remove-Item',
    del: 'Remove-Item',
    rd: 'Remove-Item',
    rmdir: 'Remove-Item',
    rm: 'Remove-Item',
    erase: 'Remove-Item',
    mi: 'Move-Item',
    mv: 'Move-Item',
    move: 'Move-Item',
    ci: 'Copy-Item',
    cp: 'Copy-Item',
    copy: 'Copy-Item',
    cpi: 'Copy-Item',
    si: 'Set-Item',
    rni: 'Rename-Item',
    ren: 'Rename-Item',
    ps: 'Get-Process',
    gps: 'Get-Process',
    kill: 'Stop-Process',
    spps: 'Stop-Process',
    start: 'Start-Process',
    saps: 'Start-Process',
    sajb: 'Start-Job',
    ipmo: 'Import-Module',
    echo: 'Write-Output',
    write: 'Write-Output',
    sleep: 'Start-Sleep',
    help: 'Get-Help',
    man: 'Get-Help',
    gcm: 'Get-Command',
    gsv: 'Get-Service',
    gv: 'Get-Variable',
    sv: 'Set-Variable',
    h: 'Get-History',
    history: 'Get-History',
    iex: 'Invoke-Expression',
    iwr: 'Invoke-WebRequest',
    irm: 'Invoke-RestMethod',
    icm: 'Invoke-Command',
    ii: 'Invoke-Item',
    nsn: 'New-PSSession',
    etsn: 'Enter-PSSession',
    exsn: 'Exit-PSSession',
    gsn: 'Get-PSSession',
    rsn: 'Remove-PSSession',
    cls: 'Clear-Host',
    clear: 'Clear-Host',
    select: 'Select-Object',
    where: 'Where-Object',
    foreach: 'ForEach-Object',
    '%': 'ForEach-Object',
    '?': 'Where-Object',
    measure: 'Measure-Object',
    ft: 'Format-Table',
    fl: 'Format-List',
    fw: 'Format-Wide',
    oh: 'Out-Host',
    ogv: 'Out-GridView',
    ac: 'Add-Content',
    clc: 'Clear-Content',
    tee: 'Tee-Object',
    epcsv: 'Export-Csv',
    sp: 'Set-ItemProperty',
    rp: 'Remove-ItemProperty',
    cli: 'Clear-Item',
    epal: 'Export-Alias',
    sls: 'Select-String',
  },
);

/**
 * Resolve a command name to its canonical cmdlet name using COMMON_ALIASES.
 * Strips Windows executable extensions from path-free names (so `git.exe` →
 * `git`); SECURITY: only when the name has no path separator — `scripts\git.exe`
 * is a relative path and must NOT canonicalise to `git`. Returns lowercase.
 */
export function resolveToCanonical(name: string): string {
  let lower = name.toLowerCase();
  if (!lower.includes('\\') && !lower.includes('/')) {
    lower = lower.replace(WINDOWS_PATHEXT, '');
  }
  const alias = COMMON_ALIASES[lower];
  if (alias) return alias.toLowerCase();
  return lower;
}

/** Security-relevant flags derived from the parsed AST. */
export type SecurityFlags = {
  /** Contains $(...) / @() / (...) subexpression. */
  hasSubExpressions: boolean;
  /** Contains { ... } script block expressions. */
  hasScriptBlocks: boolean;
  /** Contains @variable splatting. */
  hasSplatting: boolean;
  /** Contains expandable strings with embedded expressions ("...$()..."). */
  hasExpandableStrings: boolean;
  /** Contains .NET method invocations ([Type]::Method or $obj.Method()). */
  hasMemberInvocations: boolean;
  /** Contains variable assignments ($x = ...). */
  hasAssignments: boolean;
  /** Uses stop-parsing token (--%). */
  hasStopParsing: boolean;
};

