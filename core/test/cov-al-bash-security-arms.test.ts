/**
 * bash-security detectors, each called directly on a command string. Nothing is
 * executed: every command here is only inspected.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { detectCodeLoadingEnvSet } from '../src/tools/bash-security-code-loading-guards';
import { detectNuclearCommand } from '../src/tools/bash-security-detect-nuclear-command';
import { detectGitConfigRce, detectBase64ShellPipe } from '../src/tools/bash-security-detect-shell-guards';
import { detectShellStartupWrite, detectPowerShellExecution } from '../src/tools/bash-security-detect-compound-guards';
import { redactEnvVarsInOutput, detectUnsafeHelpCommand } from '../src/tools/bash-security-detect-eval-like-builtins';
import { containsVulnerableUncPath } from '../src/tools/bash-security-contains-vulnerable-unc-path';

describe('code-loading variables set by declaration keywords', () => {
  for (const cmd of ['readonly LD_PRELOAD=/evil.so', 'local PATH=/x', 'typeset ld_preload=/x', 'unset LD_PRELOAD', 'declare -r LD_PRELOAD=/x']) {
    it(cmd, () => assert.equal(detectCodeLoadingEnvSet(cmd).blocked, true));
  }
});

describe('nuclear commands', () => {
  it('inside sh -c and IaC destroy', () => {
    assert.match(String(detectNuclearCommand(`sh -c 'mkfs.ext4 /dev/sda'`).reason), /format|wipe/);
    assert.match(String(detectNuclearCommand('terraform destroy -auto-approve').reason), /IaC destroy/);
    assert.match(String(detectNuclearCommand('pulumi destroy --yes').reason), /IaC destroy/);
  });
});

describe('git config code-execution keys', () => {
  it('unsetting a key is allowed, setting it is blocked', () => {
    assert.equal(detectGitConfigRce('git config --unset core.hooksPath').blocked, false);
    assert.equal(detectGitConfigRce('git config --unset-all core.sshCommand').blocked, false);
    assert.equal(detectGitConfigRce('git config core.sshCommand evil').blocked, true);
  });
});

describe('python module piped to a shell', () => {
  it('stops scanning python flags at --', () => {
    assert.equal(detectBase64ShellPipe('python -- -m x | sh').blocked, false);
    assert.equal(detectBase64ShellPipe('python -m http.server | sh').blocked, true);
    assert.equal(detectBase64ShellPipe('echo x | ').blocked, false);
  });
});

describe('writes under ~/.config/git', () => {
  it('blocks appends and copies', () => {
    assert.match(String(detectShellStartupWrite('echo x >> ~/.config/git/config').reason), /config\/git/);
    assert.match(String(detectShellStartupWrite('cp evil ~/.config/git/hooks/pre-commit').reason), /config\/git/);
  });
});

describe('PowerShell download and type casts', () => {
  it('Start-BitsTransfer and a non-allowlisted cast', () => {
    assert.match(String(detectPowerShellExecution('Start-BitsTransfer -Source http://x -Destination y').reason), /Start-BitsTransfer/);
    assert.match(String(detectPowerShellExecution(`powershell -c "[System.Type]::GetType('x')"`).reason), /System\.Type/);
  });
});

describe('help commands and output redaction', () => {
  it('long-form unsafe flags after a page name', () => {
    assert.equal(detectUnsafeHelpCommand('man page --local-file x'), true);
    assert.equal(detectUnsafeHelpCommand('man page --html'), true);
    assert.equal(detectUnsafeHelpCommand('git help commit --web'), true);
    assert.equal(detectUnsafeHelpCommand('man ls'), false);
  });
  it('redacts single-quoted secrets and passes empty output through', () => {
    assert.equal(redactEnvVarsInOutput(''), '');
    assert.equal(redactEnvVarsInOutput("API_TOKEN='abc'"), "API_TOKEN='[REDACTED]'");
  });
});

describe('UNC paths on Windows', () => {
  const win = (p: string) => containsVulnerableUncPath(p, 'win32');
  it('mixed separators, WebDAV markers and IP hosts', () => {
    assert.equal(win('/\\\\@host'), true);
    assert.equal(win('\\\\/host'), true);
    assert.equal(win('x@SSL@443'), true);
    assert.equal(win('DavWWWRoot'), true);
    assert.equal(win('\\\\10.0.0.1\\share'), true);
    assert.equal(win('//10.0.0.1/share'), true);
    assert.equal(win('\\\\[::1]\\share'), true);
    assert.equal(win('//[::1]/share'), true);
    assert.equal(win('C:\\work\\file'), false);
  });
});

import {
  tildeExpandsInAssignmentValue, detectAssignmentTildeExpansion, detectUnsafeFileCommand,
  resolveCwdReentry, resolveEscapingPathToCwdRelative, matchesResolvedGitInternal,
} from '../src/tools/bash-security-detect-git-worktree-escape';
import { extractCommandPaths } from '../src/tools/bash-security-extract-command-paths';

describe('assignment tilde expansion', () => {
  it('escaped and quoted tildes do not expand, unquoted ones do', () => {
    assert.equal(tildeExpandsInAssignmentValue('\\~/a'), false);
    assert.equal(tildeExpandsInAssignmentValue("'~/a'"), false);
    assert.equal(tildeExpandsInAssignmentValue('a:~/b'), true);
    assert.equal(detectAssignmentTildeExpansion('X=a\\ b:~/x cmd').blocked, true);
    assert.equal(detectAssignmentTildeExpansion('X=\\~/x cmd').blocked, false);
    assert.equal(detectAssignmentTildeExpansion("X='~/x' cmd").blocked, false);
  });
});

describe('file command reading a name list', () => {
  it('-f and --files-from', () => {
    assert.equal(detectUnsafeFileCommand('file -f names.txt'), true);
    assert.equal(detectUnsafeFileCommand('file --files-from names.txt'), true);
    assert.equal(detectUnsafeFileCommand('file a.txt'), false);
  });
});

describe('cwd re-entry and git-internal names', () => {
  it('re-entering the cwd by name resolves relative to it', () => {
    assert.equal(resolveCwdReentry('../proj/x', '/a/proj'), 'x');
    assert.equal(resolveCwdReentry('../proj', '/a/proj'), '.');
    assert.equal(resolveCwdReentry('../x', '/'), '../x');
    assert.equal(resolveEscapingPathToCwdRelative('.', 'C:\\work\\'), '.');
    assert.equal(resolveEscapingPathToCwdRelative('sub/x', 'C:/work'), 'sub/x');
  });
  it('git metadata names', () => {
    assert.equal(matchesResolvedGitInternal('.git/config'), true);
    assert.equal(matchesResolvedGitInternal('GIT~1/config'), true);
    assert.equal(matchesResolvedGitInternal('git~1'), true);
    assert.equal(matchesResolvedGitInternal('src/a.ts'), false);
  });
});

describe('path extractors for inspection commands', () => {
  it('mkdir, stat, file and strings operands', () => {
    assert.deepEqual(extractCommandPaths('mkdir -p d'), ['d']);
    assert.deepEqual(extractCommandPaths('stat -c %s f'), ['%s', 'f']);
    assert.deepEqual(extractCommandPaths('file f'), ['f']);
    assert.deepEqual(extractCommandPaths('strings -a f'), ['f']);
  });
});
