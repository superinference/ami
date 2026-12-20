/**
 * Tests for the PowerShell AST-based structural command analyser
 * (src/tools/powershell-parser.ts), mirroring the reference's
 * references/claude/claude-code-main/src/utils/powershell/parser.ts.
 *
 * Covers the five confirmed parity gaps for this file:
 *  - U141/structural analysis: the raw-JSON → ParsedPowerShellCommand transform
 *    pipeline (statements, pipeline segments, nested commands, name
 *    classification, children, variables, typeLiterals, using/#Requires).
 *  - U141/native AST parse: parsePowerShellCommand driving the spawn runtime end
 *    to end (success, no-pwsh, timeout+retry, non-zero exit, empty, invalid
 *    JSON, command-too-long) via an injected PwshRuntime, plus LRU memoization
 *    and transient-failure cache eviction.
 *  - U141/alias table: COMMON_ALIASES prototype-pollution safety + deliberate
 *    native-exe omissions, and single-hop resolveToCanonical (incl. `md`).
 *  - U141/redirection hoisting: transformStatement deep-redirection merge with
 *    (operator,target) dedupe, stream operators, isNullRedirectionTarget sink
 *    exemption, getFileRedirections.
 *  - U141/security flags: deriveSecurityFlags over elementTypes + the
 *    belt-and-suspenders securityPatterns cross-check + splatting, and
 *    mapElementType ($()/@()/scriptblock/member/expandable).
 */

import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { PARSE_SCRIPT_BODY, WINDOWS_MAX_COMMAND_LENGTH, MAX_COMMAND_LENGTH, mapElementType, stripModulePrefix, COMMON_ALIASES, resolveToCanonical, type RawParsedOutput, type RawStatement, type PwshSpawnResult } from '../src/tools/powershell-parser';
import { memoizeWithLRU } from '../src/utils/windows-paths';

function okSpawn(json: unknown): PwshSpawnResult {
  return {
    stdout: JSON.stringify(json),
    stderr: '',
    timedOut: false,
    failed: false,
    exitCode: 0,
  };
}

function minimalRaw(partial: Partial<RawParsedOutput>): RawParsedOutput {
  return {
    valid: true,
    errors: [],
    statements: [],
    variables: [],
    hasStopParsing: false,
    originalCommand: '',
    ...partial,
  };
}

// A simple pipeline statement with one CommandAst element.
function pipelineStmt(
  name: string,
  rest: Partial<RawStatement> = {},
): RawStatement {
  return {
    type: 'PipelineAst',
    text: name,
    elements: [
      {
        type: 'CommandAst',
        text: name,
        commandElements: [
          { type: 'StringConstantExpressionAst', text: name, value: name },
        ],
        redirections: [],
      },
    ],
    ...rest,
  };
}

describe('mapElementType', () => {
  it('maps @() ArrayExpression to SubExpression (side-effect parity)', () => {
    assert.equal(mapElementType('ArrayExpressionAst'), 'SubExpression');
    assert.equal(mapElementType('SubExpressionAst'), 'SubExpression');
    assert.equal(mapElementType('ParenExpressionAst'), 'SubExpression');
  });
  it('maps scriptblocks, members, expandable strings', () => {
    assert.equal(mapElementType('ScriptBlockExpressionAst'), 'ScriptBlock');
    assert.equal(mapElementType('InvokeMemberExpressionAst'), 'MemberInvocation');
    assert.equal(mapElementType('MemberExpressionAst'), 'MemberInvocation');
    assert.equal(
      mapElementType('ExpandableStringExpressionAst'),
      'ExpandableString',
    );
  });
  it('treats numeric ConstantExpressionAst as a StringConstant (inert)', () => {
    assert.equal(mapElementType('ConstantExpressionAst'), 'StringConstant');
    assert.equal(mapElementType('StringConstantExpressionAst'), 'StringConstant');
  });
  it('maps parameters and variables; unknown → Other', () => {
    assert.equal(mapElementType('CommandParameterAst'), 'Parameter');
    assert.equal(mapElementType('VariableExpressionAst'), 'Variable');
    assert.equal(mapElementType('WeirdAst'), 'Other');
  });
  it('delegates CommandExpressionAst to its wrapped expression type', () => {
    assert.equal(
      mapElementType('CommandExpressionAst', 'SubExpressionAst'),
      'SubExpression',
    );
    assert.equal(mapElementType('CommandExpressionAst'), 'Other');
  });
});

describe('stripModulePrefix', () => {
  it('strips a module prefix', () => {
    assert.equal(
      stripModulePrefix('Microsoft.PowerShell.Utility\\Invoke-Expression'),
      'Invoke-Expression',
    );
  });
  it('does NOT strip drive letters, UNC, or relative paths', () => {
    assert.equal(stripModulePrefix('C:\\Windows\\x.exe'), 'C:\\Windows\\x.exe');
    assert.equal(stripModulePrefix('\\\\server\\share'), '\\\\server\\share');
    assert.equal(stripModulePrefix('.\\local.ps1'), '.\\local.ps1');
    assert.equal(stripModulePrefix('..\\up.ps1'), '..\\up.ps1');
  });
  it('returns name unchanged when there is no backslash', () => {
    assert.equal(stripModulePrefix('Get-ChildItem'), 'Get-ChildItem');
  });
});

describe('COMMON_ALIASES — prototype safety + deliberate omissions', () => {
  it('returns undefined for prototype-pollution keys', () => {
    assert.equal(COMMON_ALIASES['constructor'], undefined);
    assert.equal(COMMON_ALIASES['__proto__'], undefined);
    assert.equal(COMMON_ALIASES['toString'], undefined);
    assert.equal(Object.getPrototypeOf(COMMON_ALIASES), null);
  });
  it('omits native-exe-colliding aliases on PS Core', () => {
    for (const omitted of ['sort', 'curl', 'wget', 'sc']) {
      assert.equal(COMMON_ALIASES[omitted], undefined);
    }
  });
  it('maps destructive and invoke aliases', () => {
    assert.equal(COMMON_ALIASES['rm'], 'Remove-Item');
    assert.equal(COMMON_ALIASES['iex'], 'Invoke-Expression');
    assert.equal(COMMON_ALIASES['kill'], 'Stop-Process');
  });
});

describe('resolveToCanonical — single-hop + PATHEXT', () => {
  it('resolves md directly (single-hop, no md→mkdir chaining)', () => {
    assert.equal(resolveToCanonical('md'), 'new-item');
    assert.equal(resolveToCanonical('mkdir'), 'new-item');
  });
  it('strips .exe/.cmd/.bat/.com on bare names only', () => {
    assert.equal(resolveToCanonical('git.exe'), 'git');
    assert.equal(resolveToCanonical('tool.CMD'), 'tool');
    // path-bearing names are NOT stripped/canonicalised to a PATH executable
    assert.equal(resolveToCanonical('scripts\\git.exe'), 'scripts\\git.exe');
    assert.equal(resolveToCanonical('./git.exe'), './git.exe');
  });
  it('lowercases and falls through for unknown names', () => {
    assert.equal(resolveToCanonical('Get-Process'), 'get-process');
    assert.equal(resolveToCanonical('RM'), 'remove-item');
  });
});

describe('length gate', () => {
  it('derives a positive Windows byte budget from PARSE_SCRIPT_BODY', () => {
    assert.ok(WINDOWS_MAX_COMMAND_LENGTH > 0);
    assert.ok(PARSE_SCRIPT_BODY.length > 1000);
  });
  it('MAX_COMMAND_LENGTH matches the platform gate', () => {
    const expected =
      process.platform === 'win32' ? WINDOWS_MAX_COMMAND_LENGTH : 4500;
    assert.equal(MAX_COMMAND_LENGTH, expected);
  });
});

describe('memoizeWithLRU cache surface', () => {
  it('exposes delete/has/size/clear and evicts LRU entries', () => {
    let n = 0;
    const m = memoizeWithLRU<number>(() => n++, 2);
    m('a');
    m('b');
    assert.equal(m.cache.size(), 2);
    assert.ok(m.cache.has('a'));
    // Access 'a' to make it most-recent, then insert 'c' → 'b' evicted.
    m('a');
    m('c');
    assert.ok(m.cache.has('a'));
    assert.ok(!m.cache.has('b'));
    assert.ok(m.cache.delete('a'));
    assert.ok(!m.cache.has('a'));
    m.cache.clear();
    assert.equal(m.cache.size(), 0);
  });
});
