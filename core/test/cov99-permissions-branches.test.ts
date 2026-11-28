import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  PermissionManager, findOverlyBroadBashPermissions, isAcceptEditsFilesystemMutation, isGhInvocationReadOnly,
  isGhReadOnlyCommandSafe, getSimpleCommandPrefix, getCompoundCommandPrefixes, deriveWebFetchDomainRuleContent,
  matchBashPattern, bashCommandArgLeaksValue,
} from '../src/permissions';
import type { PermissionRule } from '../src/permissions';

const dirs: string[] = [];
const temp = () => { const d = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-perm-br-')); dirs.push(d); return d; };
let savedData: string | undefined;
let savedHome: string | undefined;
before(() => {
  savedData = process.env.SUPERINFERENCE_DATA_DIR; savedHome = process.env.HOME;
  process.env.HOME = temp(); process.env.SUPERINFERENCE_DATA_DIR = temp();
});
after(() => {
  if (savedHome === undefined) delete process.env.HOME; else process.env.HOME = savedHome;
  if (savedData === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = savedData;
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

describe('command-shape helpers', () => {
  it('only treats bash or wildcard allow rules as overly broad bash grants', () => {
    const rules: PermissionRule[] = [
      { tool: 'file_read', action: 'allow' },
      { tool: 'bash', action: 'allow' },
    ];
    const found = findOverlyBroadBashPermissions(rules, []);
    assert.equal(found.length, 1);
  });

  it('does not accept a separator-only command as a filesystem mutation', () => {
    assert.equal(isAcceptEditsFilesystemMutation(';'), false);
    assert.equal(isAcceptEditsFilesystemMutation('   '), false);
  });

  it('leaves non-gh token lists alone and skips env prefixes before gh', () => {
    assert.equal(isGhInvocationReadOnly(['ls', '-l']), true);
    assert.equal(isGhReadOnlyCommandSafe('GH_PAGER=cat gh pr view 1'), true);
    assert.equal(isGhReadOnlyCommandSafe('GH_PAGER=cat gh pr merge 1'), false);
  });

  it('has no suggestible prefix for a bare environment assignment', () => {
    assert.equal(getSimpleCommandPrefix('NODE_ENV=test'), null);
  });

  it('skips blank pieces when deriving compound prefixes', () => {
    const prefixes = getCompoundCommandPrefixes('git status && ;  && npm test');
    assert.ok(prefixes.length >= 1);
    assert.ok(prefixes.every((p) => p.trim().length > 0));
  });

  it('has no domain rule for a URL without a hostname', () => {
    assert.equal(deriveWebFetchDomainRuleContent({ url: 'file:///etc/hosts' }), null);
    assert.equal(deriveWebFetchDomainRuleContent({ url: 'https://Example.COM/x' }), 'example.com');
  });

  it('matches a prefix rule through quote obfuscation for deny but not allow', () => {
    assert.equal(matchBashPattern('rm:*', "r''m -r build", 'deny'), true);
    assert.equal(matchBashPattern('rm:*', "r''m -r build", 'allow'), false);
  });

  it('ignores fully single-quoted segments when looking for leaked values', () => {
    assert.equal(bashCommandArgLeaksValue("'$HOME' ; ls"), false);
  });

  it('classifies xargs text that reaches rm or mv inside quotes conservatively', () => {
    const pm = new PermissionManager('ask');
    assert.equal(pm.classifyBashCommand("echo 'then xargs rm'"), 'destructive');
    assert.equal(pm.classifyBashCommand("echo 'then xargs mv'"), 'unsafe');
  });
});

describe('read-root bookkeeping survives unusable paths', () => {
  it('does not grant or revoke a path that cannot be canonicalised', () => {
    const pm = new PermissionManager('ask');
    const before = pm.getAllowedReadRoots().length;
    pm.registerAllowedRoot(undefined as unknown as string);
    assert.equal(pm.getAllowedReadRoots().length, before);
    assert.equal(pm.removeAllowedRoot(undefined as unknown as string), false);
  });
});

describe('auto-mode safety classifier', () => {
  it('records a denial without a reason, keyed by tool name when there is no command', async () => {
    const pm = new PermissionManager('auto-allow');
    pm.setAutoModeSafetyClassifier(async () => ({ decision: 'deny' }));
    assert.equal(await pm.check('web_search', { query: 'x' }) === 'allow', false);
    const denial = pm.getRecentDenials().at(-1);
    assert.equal(denial?.display, 'web_search');
  });
});

describe('sandbox auto-allow', () => {
  it('does not auto-allow a call that disables the sandbox', async () => {
    const pm = new PermissionManager('ask');
    pm.setSandboxPolicy({ enabled: true, autoAllowBashIfSandboxed: true } as never);
    pm.setSandboxEligibilityResolver(() => true);
    assert.equal(await pm.check('bash', { command: 'make build' }), 'allow');
    assert.equal(await pm.check('bash', { command: 'make build', dangerouslyDisableSandbox: true }), 'ask');
  });
});

describe('compound commands', () => {
  it('evaluates a repeated segment once', async () => {
    const pm = new PermissionManager('ask');
    const detail = await pm.checkWithReason('bash', { command: 'make a && make a && make b' });
    assert.deepEqual(Object.keys(detail.subcommandResults ?? {}).sort(), ['make a', 'make b']);
  });
});

describe('auto-mode-during-plan reconciliation with a memo', () => {
  it('invalidates cached decisions when dangerous rules are stripped and restored', async () => {
    const cwd = temp();
    fs.mkdirSync(path.join(cwd, '.ami'), { recursive: true });
    const pm = new PermissionManager('ask', [
      { tool: 'bash', pattern: 'python:*', action: 'allow', source: 'session' },
      { tool: 'file_read', action: 'allow', source: 'session' },
    ]);
    pm.enableMemo();
    pm.setMode('plan');
    const internals = pm as unknown as { _useAutoModeDuringPlan: boolean };
    internals._useAutoModeDuringPlan = true;
    assert.deepEqual(pm.transitionPlanAutoMode(), { activated: true });
    assert.ok(!pm.getRules().some((r) => r.pattern === 'python:*'));
    assert.ok(pm.getRules().some((r) => r.tool === 'file_read'));
    internals._useAutoModeDuringPlan = false;
    assert.deepEqual(pm.transitionPlanAutoMode(), { deactivated: true });
    assert.ok(pm.getRules().some((r) => r.pattern === 'python:*'));
  });
});

describe('file path rules', () => {
  it('keeps matching the literal form when the path cannot be resolved', () => {
    const pm = new PermissionManager('ask') as unknown as {
      fileRuleMatchStrings(tool: string, input: Record<string, unknown>): string[];
      matchFilePathRuleWithRoot(rule: { pattern?: string }, tool: string, input: Record<string, unknown>): boolean;
    };
    assert.equal(pm.fileRuleMatchStrings('file_read', { file_path: '/etc/\0x' }).length, 1);
    assert.equal(pm.fileRuleMatchStrings('file_read', { file_path: '' }).length, 1);
    assert.equal(pm.matchFilePathRuleWithRoot({}, 'file_read', { file_path: '/etc/hosts' }), false);
    assert.equal(pm.matchFilePathRuleWithRoot({ pattern: '/etc/**' }, 'file_read', {}), false);
  });
});

describe('shadowed rule detection', () => {
  it('only counts blanket rules of the same tool without a parameter pattern', () => {
    const pm = new PermissionManager('ask', [
      { tool: 'bash', pattern: 'ls', action: 'allow' },
      { tool: 'file_read', action: 'deny' },
      { tool: 'bash', paramPattern: { command: 'x' }, action: 'deny' } as never,
      { tool: 'bash', pattern: 'git:*', action: 'deny' },
    ]);
    assert.deepEqual(pm.detectShadowedRules(), []);
  });
});

describe('tiered settings files', () => {
  it('reports an unparseable tier file and keeps loading', () => {
    const cwd = temp();
    fs.mkdirSync(path.join(cwd, '.ami'), { recursive: true });
    const pm = new PermissionManager('ask');
    const target = pm.saveRulesToDestination(cwd, 'projectSettings');
    assert.equal(target.ok, true);
    const written = fs.readdirSync(path.join(cwd, '.ami'));
    for (const f of written) fs.writeFileSync(path.join(cwd, '.ami', f), '{ not json');
    const warnings = pm.loadTieredRules(cwd);
    assert.ok(warnings.some((w) => w.includes('could not be parsed')), warnings.join('\n'));
  });

  it('reports a persist failure instead of losing it', () => {
    const cwd = temp();
    fs.writeFileSync(path.join(cwd, '.ami'), 'a file where the settings directory should be');
    const res = new PermissionManager('ask').saveRulesToDestination(cwd, 'projectSettings');
    assert.equal(res.ok, false);
    assert.ok(res.error);
  });
});
