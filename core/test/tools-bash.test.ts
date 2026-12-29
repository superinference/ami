import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as childProcess from 'child_process';
import { bashTool, detectSelfKill, detectDetachedGitDiscard, isBashForkExhaustion, resolveBashTimeout, detectGitCommit, injectFindMaxdepth, extractBashReadPaths, diagnoseError } from '../src/tools/bash';
import type { ToolContext } from '../src/types';
import { detectHardlineCommand } from '../src/permissions';
import { detectCredentialPathWrite, detectSessionTranscriptWrite } from '../src/tools/bash-security';
import { projectStateDir } from '../src/reference-journal';

function ctx(overrides?: Partial<ToolContext>): ToolContext {
  return {
    cwd: process.cwd(),
    abortSignal: new AbortController().signal,
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Tool definition
// ---------------------------------------------------------------------------

describe('bashTool – definition', () => {
  it('has the correct name', () => {
    assert.equal(bashTool.name, 'bash');
  });

  it('has a description', () => {
    assert.ok(bashTool.description.length > 0);
  });

  it('is not read-only', () => {
    assert.equal(bashTool.isReadOnly, false);
  });

  it('schema requires "command"', () => {
    assert.ok(bashTool.inputSchema.required?.includes('command'));
  });

  it('schema defines command, timeout, and description properties', () => {
    const props = bashTool.inputSchema.properties;
    assert.ok('command' in props);
    assert.ok('timeout' in props);
    assert.ok('description' in props);
  });
});

// ---------------------------------------------------------------------------
// Execute – basic commands
// ---------------------------------------------------------------------------

describe('bashTool – execute', () => {
  it('runs a simple echo command', async () => {
    const result = await bashTool.execute({ command: 'echo hello' }, ctx());
    assert.ok(result.output.includes('hello'));
    assert.ok(!result.isError);
  });

  it('returns exit code 0 for successful commands', async () => {
    const result = await bashTool.execute({ command: 'true' }, ctx());
    assert.ok(result.output.includes('Exit code: 0'));
    assert.ok(!result.isError);
  });

  it('returns non-zero exit code and isError for failing commands', async () => {
    const result = await bashTool.execute({ command: 'false' }, ctx());
    assert.ok(result.output.includes('[exit code: 1'));
    assert.equal(result.isError, true);
  });

  it('reports non-zero exit code exactly once (no duplication)', async () => {
    const result = await bashTool.execute({ command: 'exit 42' }, ctx());
    const matches = result.output.match(/exit.?code/gi) || [];
    assert.equal(matches.length, 1, `exit code should appear once, got ${matches.length}: ${result.output}`);
  });

  it('captures stderr', async () => {
    const result = await bashTool.execute(
      { command: 'echo errormsg >&2' },
      ctx(),
    );
    assert.ok(result.output.includes('errormsg'));
  });

  it('returns (no output) for commands with no stdout/stderr and exit 0', async () => {
    const result = await bashTool.execute({ command: 'true' }, ctx());
    // exit code is still appended
    assert.ok(result.output.includes('Exit code: 0'));
  });
});

// ---------------------------------------------------------------------------
// Execute – empty/invalid command
// ---------------------------------------------------------------------------

describe('bashTool – empty command', () => {
  it('rejects empty command string', async () => {
    const result = await bashTool.execute({ command: '' }, ctx());
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('must not be empty'));
  });

  it('rejects whitespace-only command', async () => {
    const result = await bashTool.execute({ command: '   ' }, ctx());
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('must not be empty'));
  });
});

// ---------------------------------------------------------------------------
// Execute – timeout
// ---------------------------------------------------------------------------

describe('bashTool – timeout', () => {
  it('kills long-running commands after custom timeout', async () => {
    const result = await bashTool.execute(
      { command: 'sleep 60', timeout: 200 },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('timed out'));
  });
});

// ---------------------------------------------------------------------------
// Execute – abort signal
// ---------------------------------------------------------------------------

describe('bashTool – abort signal', () => {
  it('aborts immediately if signal already aborted', async () => {
    const ac = new AbortController();
    ac.abort();
    const result = await bashTool.execute(
      { command: 'echo hi' },
      ctx({ abortSignal: ac.signal }),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('abort') || result.output.includes('Abort'),
      `Expected abort message, got: ${result.output}`);
  });

  it('aborts a running command when signal fires', async () => {
    const ac = new AbortController();
    const promise = bashTool.execute(
      { command: 'sleep 60' },
      ctx({ abortSignal: ac.signal }),
    );
    setTimeout(() => ac.abort(), 100);
    const result = await promise;
    assert.equal(result.isError, true);
  });
});

// ---------------------------------------------------------------------------
// Execute – onProgress
// ---------------------------------------------------------------------------

describe('bashTool – onProgress', () => {
  it('streams stdout chunks via onProgress callback', async () => {
    const chunks: string[] = [];
    const result = await bashTool.execute(
      { command: 'echo line1 && echo line2' },
      ctx({ onProgress: (c) => chunks.push(c) }),
    );
    assert.ok(!result.isError);
    const joined = chunks.join('');
    assert.ok(joined.includes('line1'));
    assert.ok(joined.includes('line2'));
  });

  it('streams stderr chunks via onProgress callback', async () => {
    const chunks: string[] = [];
    await bashTool.execute(
      { command: 'echo err >&2' },
      ctx({ onProgress: (c) => chunks.push(c) }),
    );
    assert.ok(chunks.join('').includes('err'));
  });
});

// ---------------------------------------------------------------------------
// Execute – cwd
// ---------------------------------------------------------------------------

describe('bashTool – cwd', () => {
  it('executes in the specified cwd', async () => {
    const result = await bashTool.execute(
      { command: 'pwd' },
      ctx({ cwd: '/tmp' }),
    );
    assert.ok(result.output.includes('/tmp'));
  });
});

// ---------------------------------------------------------------------------
// Output truncation
// ---------------------------------------------------------------------------

describe('bashTool – output truncation', () => {
  it('keeps a 70k stdout that used to be cut at 30k', async () => {
    const result = await bashTool.execute(
      { command: 'python3 -c "print(\'x\' * 70000)"' },
      ctx(),
    );
    assert.ok(result.output.includes('x'.repeat(1000)));
    assert.ok(!result.output.includes('persisted'), result.output.slice(-200));
    assert.ok(result.output.length > 60_000);
  });

  it('compacts a go test log instead of writing it into the repo', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-gotest-'));
    try {
      const payload = path.join(dir, 'suite.jsonl');
      const lines: string[] = [];
      for (let i = 0; i < 4000; i++) {
        lines.push(`{"Action":"pass","Test":"TestOk${i}","Output":"${'p'.repeat(80)}"}`);
      }
      lines.splice(
        2000,
        0,
        '{"Action":"output","Test":"TestBLPModel","Output":"panic: runtime error: invalid memory address or nil pointer dereference"}',
        '{"Action":"fail","Test":"TestBLPModel"}',
      );
      fs.writeFileSync(payload, lines.join('\n'));
      const result = await bashTool.execute(
        { command: `go test -json ./... >/dev/null 2>&1; cat ${payload}` },
        ctx({ cwd: dir }),
      );
      const saved = result.output.match(/The whole JSON test log is saved at (.+)$/m)![1]!;
      assert.equal(path.dirname(saved), projectStateDir(dir, 'tool-results'));
      assert.equal(fs.readFileSync(saved, 'utf8').trim(), lines.join('\n'));
      assert.deepEqual(fs.readdirSync(dir), ['suite.jsonl'], 'nothing written into the project');
      assert.equal(result.output.includes('TestOk0'), false);
      assert.match(result.output, /TestBLPModel/);
      assert.equal(result.output.includes('chars persisted'), false);
      assert.ok(result.output.length < 20_000, `output length ${result.output.length}`);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('compacts a cat of a saved go test json instead of returning the suite', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-cat-json-'));
    try {
      const payload = path.join(dir, 'go-test-results.json');
      const lines: string[] = [];
      for (let i = 0; i < 4000; i++) {
        lines.push(`{"Action":"pass","Test":"TestOk${i}","Output":"${'p'.repeat(80)}"}`);
      }
      lines.splice(
        2000,
        0,
        '{"Action":"output","Test":"TestBLPModel","Output":"panic: runtime error: invalid memory address or nil pointer dereference"}',
        '{"Action":"fail","Test":"TestBLPModel"}',
      );
      fs.writeFileSync(payload, lines.join('\n'));
      const result = await bashTool.execute(
        { command: `cat ${payload}` },
        ctx({ cwd: dir }),
      );
      assert.equal(result.output.includes('TestOk0'), false);
      assert.equal(result.output.includes('"Action":"pass"'), false);
      assert.match(result.output, /TestBLPModel/);
      assert.ok(result.output.length < 20_000, `output length ${result.output.length}`);
      const saved = result.output.match(/The whole JSON test log is saved at (.+)$/m)![1]!;
      assert.equal(fs.readFileSync(saved, 'utf8').trim(), lines.join('\n'));
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('spills stdout above 200k and keeps the tail', async () => {
    const result = await bashTool.execute(
      { command: 'python3 -c "print(\'HEAD\' + \'x\' * 250000 + \'TAIL\')"' },
      ctx(),
    );
    assert.ok(result.output.includes('HEAD'), result.output.slice(0, 120));
    assert.ok(result.output.includes('TAIL'), result.output.slice(-180));
    assert.ok(result.output.includes('chars persisted'));
    assert.ok(result.output.length < 250_000);
  });
});

// ---------------------------------------------------------------------------
// Timeout handling (lines 72-77, 83-84)
// ---------------------------------------------------------------------------

describe('bashTool – timeout', () => {
  it('kills command after timeout and reports timeout message', async () => {
    const result = await bashTool.execute(
      { command: 'sleep 30', timeout: 200 },
      ctx(),
    );
    assert.ok(result.isError);
    assert.ok(result.output.includes('timed out') || result.output.includes('Timed out'),
      `Expected timeout message, got: ${result.output}`);
  });
});

// ---------------------------------------------------------------------------
// Abort during execution (lines 80-84, 107-112)
// ---------------------------------------------------------------------------

describe('bashTool – abort during execution', () => {
  it('returns abort message when signal fires mid-execution', async () => {
    const ac = new AbortController();
    const promise = bashTool.execute(
      { command: 'sleep 5' },
      ctx({ abortSignal: ac.signal }),
    );
    // Abort after a short delay
    setTimeout(() => ac.abort(), 200);
    const result = await promise;
    assert.ok(result.isError);
    assert.ok(
      result.output.includes('abort') || result.output.includes('Abort') ||
      result.output.includes('aborted') || result.output.includes('Command aborted'),
      `Expected abort message, got: ${result.output}`,
    );
  });

  it('returns abort immediately when signal is already aborted', async () => {
    const ac = new AbortController();
    ac.abort();
    const result = await bashTool.execute(
      { command: 'echo should-not-run' },
      ctx({ abortSignal: ac.signal }),
    );
    assert.ok(result.isError);
    assert.ok(result.output.includes('aborted') || result.output.includes('abort'));
  });
});

// ---------------------------------------------------------------------------
// Error handling for spawn failure
// ---------------------------------------------------------------------------

describe('bashTool – spawn error', () => {
  it('recovers to the launch dir when cwd is non-existent (delete-recovery, U030)', async () => {
    // [functional change — U030] A non-existent cwd no longer fails closed: the
    // tool realpath-recovers to the launch directory (process.cwd()) and runs the
    // command there, surfacing a "Shell cwd was reset to …" note.
    const result = await bashTool.execute(
      { command: 'echo test' },
      ctx({ cwd: '/nonexistent/dir/xyz' }),
    );
    assert.ok(!result.isError, `expected recovery, got: ${result.output}`);
    assert.ok(result.output.includes('test'));
    assert.ok(result.output.includes('Shell cwd was reset to'));
  });

  it('detects container fork exhaustion so the runner retries', () => {
    assert.equal(isBashForkExhaustion('', 'bash: fork: Resource temporarily unavailable'), true);
    assert.equal(isBashForkExhaustion('', 'Cannot fork'), true);
    assert.equal(isBashForkExhaustion('', 'EAGAIN'), true);
    assert.equal(isBashForkExhaustion('ok', ''), false);
    assert.equal(isBashForkExhaustion('ok', 'some other error'), false);
  });
});

// ---------------------------------------------------------------------------
// Non-interactive environment forcing
// ---------------------------------------------------------------------------

describe('bashTool – non-interactive env forcing', () => {
  it('sets GIT_EDITOR to false to prevent interactive git editors', async () => {
    const result = await bashTool.execute({ command: 'echo $GIT_EDITOR' }, ctx());
    assert.ok(result.output.includes('false'));
  });

  it('sets PAGER to cat to prevent interactive pagers', async () => {
    const result = await bashTool.execute({ command: 'echo $PAGER' }, ctx());
    assert.ok(result.output.includes('cat'));
  });

  it('sets GIT_PAGER to cat to prevent interactive git pagers', async () => {
    const result = await bashTool.execute({ command: 'echo $GIT_PAGER' }, ctx());
    assert.ok(result.output.includes('cat'));
  });

  it('sets GIT_TERMINAL_PROMPT to 0 to prevent git credential prompts', async () => {
    const result = await bashTool.execute({ command: 'echo $GIT_TERMINAL_PROMPT' }, ctx());
    assert.ok(result.output.includes('0'));
  });

  it('sets DEBIAN_FRONTEND to noninteractive for apt', async () => {
    const result = await bashTool.execute({ command: 'echo $DEBIAN_FRONTEND' }, ctx());
    assert.ok(result.output.includes('noninteractive'));
  });

  it('sets AI_AGENT to superinference for tool identification', async () => {
    const result = await bashTool.execute({ command: 'echo $AI_AGENT' }, ctx());
    assert.ok(result.output.includes('superinference'));
  });

  it('sets EDITOR and VISUAL to false to block editor launches', async () => {
    const result = await bashTool.execute({ command: 'echo $EDITOR:$VISUAL' }, ctx());
    assert.ok(result.output.includes('false:false'));
  });

  it('sets NO_COLOR=1 to suppress color escape codes in subprocess output', async () => {
    const result = await bashTool.execute({ command: 'echo $NO_COLOR' }, ctx());
    assert.ok(result.output.includes('1'));
  });

  it('strips FORCE_COLOR from subprocess environment', async () => {
    const origForceColor = process.env.FORCE_COLOR;
    process.env.FORCE_COLOR = '3';
    try {
      const result = await bashTool.execute(
        { command: 'echo "FORCE_COLOR=${FORCE_COLOR:-unset}"' },
        ctx(),
      );
      assert.ok(result.output.includes('FORCE_COLOR=unset'), `expected FORCE_COLOR stripped, got: ${result.output}`);
    } finally {
      if (origForceColor !== undefined) process.env.FORCE_COLOR = origForceColor;
      else delete process.env.FORCE_COLOR;
    }
  });

  it('sets MANPAGER to cat to prevent interactive man pagers', async () => {
    const result = await bashTool.execute({ command: 'echo $MANPAGER' }, ctx());
    assert.ok(result.output.includes('cat'));
  });

  // Integration: header/token-adjacent credential vars must never reach the
  // spawned shell — drives the real execCommand → scrubEnv → `bash -c` path.
  it('does not leak header/bearer/OIDC credential vars to the spawned shell', async () => {
    const secrets = {
      OTEL_EXPORTER_OTLP_HEADERS: 'Authorization=Bearer-otel-XYZ',
      AWS_BEARER_TOKEN_BEDROCK: 'bedrock-XYZ',
      ALL_INPUTS: 'allinputs-XYZ',
      ACTIONS_ID_TOKEN_REQUEST_URL: 'https://oidc-XYZ',
      INPUT_ANTHROPIC_API_KEY: 'sk-ant-input-XYZ',
    };
    const saved: Record<string, string | undefined> = {};
    for (const [k, v] of Object.entries(secrets)) { saved[k] = process.env[k]; process.env[k] = v; }
    try {
      const result = await bashTool.execute(
        { command: 'echo "H=${OTEL_EXPORTER_OTLP_HEADERS:-unset} B=${AWS_BEARER_TOKEN_BEDROCK:-unset} A=${ALL_INPUTS:-unset} U=${ACTIONS_ID_TOKEN_REQUEST_URL:-unset} I=${INPUT_ANTHROPIC_API_KEY:-unset}"' },
        ctx(),
      );
      assert.ok(!/XYZ/.test(result.output), `credential value leaked to subprocess: ${result.output}`);
      assert.ok(result.output.includes('H=unset'));
      assert.ok(result.output.includes('B=unset'));
      assert.ok(result.output.includes('A=unset'));
      assert.ok(result.output.includes('U=unset'));
      assert.ok(result.output.includes('I=unset'));
    } finally {
      for (const [k, v] of Object.entries(saved)) { if (v !== undefined) process.env[k] = v; else delete process.env[k]; }
    }
  });

  it('sets PIP_PROGRESS_BAR=off and TQDM_DISABLE=1 for clean Python output', async () => {
    const result = await bashTool.execute({ command: 'echo $PIP_PROGRESS_BAR:$TQDM_DISABLE' }, ctx());
    assert.ok(result.output.includes('off:1'));
  });

  it('sets PYTHONDONTWRITEBYTECODE=1 to avoid .pyc pollution', async () => {
    const result = await bashTool.execute({ command: 'echo $PYTHONDONTWRITEBYTECODE' }, ctx());
    assert.ok(result.output.includes('1'));
  });
});

// ---------------------------------------------------------------------------
// Command chaining detection
// ---------------------------------------------------------------------------

describe('bashTool – command chaining detection', () => {
  it('appends chaining note when 4+ commands are chained', async () => {
    const result = await bashTool.execute(
      { command: 'echo a && echo b && echo c && echo d' },
      ctx(),
    );
    assert.ok(!result.isError);
    assert.ok(result.output.includes('[Note:'));
    assert.ok(result.output.includes('chains 4 commands'));
  });

  it('does not nag about a 3-command chain', async () => {
    const result = await bashTool.execute({ command: 'echo a && echo b && echo c' }, ctx());
    assert.ok(!result.output.includes('[Note:'));
  });

  it('points a shell read at the dedicated file_read tool', async () => {
    const result = await bashTool.execute({ command: 'cat /etc/hostname' }, ctx());
    assert.ok(result.output.includes('file_read'), result.output);
  });

  it('does not append note for 2-command chain', async () => {
    const result = await bashTool.execute(
      { command: 'echo a && echo b' },
      ctx(),
    );
    assert.ok(!result.isError);
    assert.ok(!result.output.includes('[Note:'));
  });

  it('does not append note for simple commands', async () => {
    const result = await bashTool.execute(
      { command: 'echo hello' },
      ctx(),
    );
    assert.ok(!result.isError);
    assert.ok(!result.output.includes('[Note:'));
  });

  it('does not append note for pipe-only commands', async () => {
    const result = await bashTool.execute(
      { command: 'echo hello | cat' },
      ctx(),
    );
    assert.ok(!result.isError);
    assert.ok(!result.output.includes('[Note:'));
  });
});

// ---------------------------------------------------------------------------
// Git commit guard
// ---------------------------------------------------------------------------

// Contract matrix: pins the FULL behavior of detectGitCommit so any future
// rewrite that drifts (misses a threat case or adds a false-positive) fails
// here — not a verification round later. Added after a tokenizer rewrite
// silently stopped blocking path-qualified `git` (e.g. /usr/bin/git commit).
describe('detectGitCommit — behavior contract (must-block / must-not-block)', () => {
  const MUST_BLOCK = [
    'git commit',
    'git commit -m "x"',
    'git commit --amend',
    'git -C /tmp commit -m x',
    'git -c user.name=x commit',
    'git --git-dir=/x commit',
    'git --git-dir /x commit',
    'git --work-tree /srv commit -m y',
    'git --namespace ns commit',
    '/usr/bin/git commit -m x',
    './git commit',
    'git add . && git commit -m chained',
    'git status; git commit -m after',
    'echo hi | git commit -m piped',
  ];
  const MUST_NOT_BLOCK = [
    'git status',
    'git log --oneline',
    'git log --grep=commit',
    'git show HEAD',
    'git commit-graph write',
    'git commit-tree abc',
    'echo "git commit"',
    "echo 'git commit'",
    'mygit commit',
    'git-foo commit',
    'npm run commit',
    'cat commit.txt',
  ];
  for (const cmd of MUST_BLOCK) {
    it(`BLOCKS: ${cmd}`, () => assert.equal(detectGitCommit(cmd), true, `expected blocked: ${cmd}`));
  }
  for (const cmd of MUST_NOT_BLOCK) {
    it(`ALLOWS: ${cmd}`, () => assert.equal(detectGitCommit(cmd), false, `expected allowed: ${cmd}`));
  }
});

describe('bashTool – git commit guard', () => {
  const GUARD_MSG = 'Use the git_commit tool instead';

  it('blocks git commit -m and suggests git_commit tool', async () => {
    const result = await bashTool.execute(
      { command: 'git commit -m "test message"' },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
    assert.ok(result.output.includes('Co-Authored-By'));
  });

  it('blocks git commit --amend', async () => {
    const result = await bashTool.execute(
      { command: 'git commit --amend' },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
  });

  it('blocks chained commands containing git commit', async () => {
    const result = await bashTool.execute(
      { command: 'git add . && git commit -m "chained"' },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
  });

  it('blocks git -C <dir> commit (global-option bypass)', async () => {
    const result = await bashTool.execute({ command: 'git -C /tmp commit -m x' }, ctx());
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
  });

  it('blocks git -c k=v commit (global-config bypass)', async () => {
    const result = await bashTool.execute({ command: 'git -c user.name=x commit -m y' }, ctx());
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
  });

  it('does not block git log', async () => {
    const result = await bashTool.execute(
      { command: 'git log --oneline -1' },
      ctx(),
    );
    assert.ok(!result.output.includes(GUARD_MSG));
  });

  it('blocks git --work-tree <dir> commit (space-separated long-option bypass)', async () => {
    const result = await bashTool.execute({ command: 'git --work-tree /srv/r commit -m x' }, ctx());
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
  });

  it('blocks git --git-dir /x commit (space-separated long-option bypass)', async () => {
    const result = await bashTool.execute({ command: 'git --git-dir /srv/repo commit -m y' }, ctx());
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
  });

  it('does not false-positive on git log --grep=commit', async () => {
    const result = await bashTool.execute({ command: 'git log --grep=commit' }, ctx());
    assert.ok(!result.output.includes(GUARD_MSG));
  });

  it('does not false-positive on git commit-graph write', async () => {
    const result = await bashTool.execute({ command: 'git commit-graph write' }, ctx());
    assert.ok(!result.output.includes(GUARD_MSG));
  });

  it('blocks a path-qualified git binary (/usr/bin/git commit, ./git commit)', async () => {
    for (const cmd of ['/usr/bin/git commit -m x', './git commit -m y']) {
      const result = await bashTool.execute({ command: cmd }, ctx());
      assert.equal(result.isError, true, `expected block for: ${cmd}`);
      assert.ok(result.output.includes(GUARD_MSG), `expected guard for: ${cmd}`);
    }
  });

  it('does not block git status', async () => {
    const result = await bashTool.execute(
      { command: 'git status' },
      ctx(),
    );
    assert.ok(!result.output.includes(GUARD_MSG));
  });

  it('does not block git show', async () => {
    const result = await bashTool.execute(
      { command: 'git show HEAD --stat' },
      ctx(),
    );
    assert.ok(!result.output.includes(GUARD_MSG));
  });

  it('does not false-positive on echo "git commit"', async () => {
    const result = await bashTool.execute(
      { command: 'echo "git commit"' },
      ctx(),
    );
    assert.ok(!result.output.includes(GUARD_MSG));
  });

  it('does not false-positive on single-quoted git commit', async () => {
    const result = await bashTool.execute(
      { command: "echo 'git commit -m test'" },
      ctx(),
    );
    assert.ok(!result.output.includes(GUARD_MSG));
  });

  it('blocks git commit with env var prefix', async () => {
    const result = await bashTool.execute(
      { command: 'GIT_AUTHOR_NAME=bot git commit -m "test"' },
      ctx(),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes(GUARD_MSG));
  });

  it('does not block git diff or git add', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-bash-test-'));
    try {
      childProcess.execSync('git init', { cwd: tmpDir, stdio: 'pipe' });
      childProcess.execSync('git config user.name "Test"', { cwd: tmpDir, stdio: 'pipe' });
      childProcess.execSync('git config user.email "t@t.com"', { cwd: tmpDir, stdio: 'pipe' });
      fs.writeFileSync(path.join(tmpDir, 'f.txt'), 'x');

      const result1 = await bashTool.execute(
        { command: 'git diff --cached' },
        ctx({ cwd: tmpDir }),
      );
      assert.ok(!result1.output.includes(GUARD_MSG));

      const result2 = await bashTool.execute(
        { command: 'git add .' },
        ctx({ cwd: tmpDir }),
      );
      assert.ok(!result2.output.includes(GUARD_MSG));
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// Detached git discard guard (stash push/reset/restore → empty_patch)
// Discriminator: bare `git stash` stays blocked; `git stash pop` must NOT be.
// If pop is blocked again, these tests must fail.
// ---------------------------------------------------------------------------

function initDirtyGitRepo(dir: string, dirty = 'kept-edit\n'): string {
  childProcess.execSync('git init', { cwd: dir, stdio: 'pipe' });
  childProcess.execSync('git config user.name "Test"', { cwd: dir, stdio: 'pipe' });
  childProcess.execSync('git config user.email "t@t.com"', { cwd: dir, stdio: 'pipe' });
  const file = path.join(dir, 'f.txt');
  fs.writeFileSync(file, 'base\n');
  childProcess.execSync('git add f.txt && git commit -m init', { cwd: dir, stdio: 'pipe' });
  fs.writeFileSync(file, dirty);
  return file;
}

describe('detectDetachedGitDiscard', () => {
  const MSG = 'not allowed in non-interactive eval';

  it('blocks discard stash: bare / push / save / drop / clear', () => {
    assert.ok(detectDetachedGitDiscard('git stash')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash push')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash save')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash drop')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash clear')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash -m wip')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash --message wip')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash --')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash foo')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git --git-dir /tmp/.git --work-tree /tmp stash')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash --pathspec-from-file /tmp/p')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git add -A && git stash')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git -C /tmp stash')?.includes(MSG));
  });

  it('allows git stash list / show / pop / apply (FAIL if pop is blocked again)', () => {
    assert.equal(detectDetachedGitDiscard('git stash list'), null, 'FAIL if pop/list is blocked again');
    assert.equal(detectDetachedGitDiscard('git stash show'), null);
    assert.equal(detectDetachedGitDiscard('git stash pop'), null, 'FAIL if pop is blocked again');
    assert.equal(detectDetachedGitDiscard('git stash apply'), null);
    assert.equal(detectDetachedGitDiscard('git stash pop --index'), null);
    assert.equal(detectDetachedGitDiscard('git stash apply stash@{0}'), null);
    assert.equal(detectDetachedGitDiscard('git stash show -p'), null);
    assert.equal(detectDetachedGitDiscard('git -C /tmp stash pop'), null);
    assert.equal(detectDetachedGitDiscard('git --git-dir=/tmp/.git stash pop'), null);
    assert.equal(detectDetachedGitDiscard('git stash pop || git stash apply'), null);
    assert.equal(detectDetachedGitDiscard('git stash ; git stash pop'), null);
    assert.equal(detectDetachedGitDiscard('git stash list | cat'), null);
    assert.equal(detectDetachedGitDiscard('git -c advice.detachedHead=false stash show'), null);
  });

  it('allows stash && tests && stash pop/apply (A/B pattern)', () => {
    assert.equal(
      detectDetachedGitDiscard('git stash && true && git stash pop'),
      null,
      'FAIL if stash&&pop compound is blocked',
    );
    assert.equal(detectDetachedGitDiscard('git stash && npm test && git stash pop'), null);
    assert.equal(detectDetachedGitDiscard('git stash push && git stash apply'), null);
    assert.equal(detectDetachedGitDiscard('git stash save && git stash pop'), null);
    assert.equal(detectDetachedGitDiscard('git stash && git stash apply'), null);
  });

  it('still blocks stash without a later pop/apply, and drop even with pop', () => {
    assert.ok(detectDetachedGitDiscard('git stash && true')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash pop && git stash')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash drop && git stash pop')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash clear && git stash apply')?.includes(MSG));
  });

  it('detects git reset --hard / --merge / --keep', () => {
    assert.ok(detectDetachedGitDiscard('git reset --hard')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git reset --hard HEAD')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git reset --merge')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git reset --keep')?.includes(MSG));
    assert.equal(detectDetachedGitDiscard('git reset HEAD'), null);
  });

  it('detects git restore of worktree and git checkout --', () => {
    assert.ok(detectDetachedGitDiscard('git restore file.ts')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git restore --source=HEAD file.ts')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git restore --worktree file.ts')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git restore --staged file.ts')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git checkout -- file.ts')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git checkout HEAD -- src/a.go')?.includes(MSG));
    assert.equal(detectDetachedGitDiscard('git checkout -b feature'), null);
    assert.equal(detectDetachedGitDiscard('git checkout main'), null);
    assert.ok(detectDetachedGitDiscard('git checkout HEAD file.ts')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git checkout main src/a.go')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git stash branch feature')?.includes(MSG));
    const checkoutDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-checkout-'));
    const workFile = path.join(checkoutDir, 'file.ts');
    fs.writeFileSync(workFile, 'export const n = 1;\n');
    assert.ok(detectDetachedGitDiscard('git checkout file.ts', checkoutDir)?.includes(MSG));
    assert.equal(detectDetachedGitDiscard('git checkout main', checkoutDir), null);
    assert.equal(detectDetachedGitDiscard('git checkout file.ts'), null);
    fs.rmSync(checkoutDir, { recursive: true, force: true });
  });

  it('detects git clean -f / -fd', () => {
    assert.ok(detectDetachedGitDiscard('git clean -fd')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git clean -f')?.includes(MSG));
    assert.ok(detectDetachedGitDiscard('git clean --force')?.includes(MSG));
    assert.equal(detectDetachedGitDiscard('git clean -n'), null);
  });

  it('ignores quoted git stash and allows read-only git', () => {
    assert.equal(detectDetachedGitDiscard('echo "git stash"'), null);
    assert.equal(detectDetachedGitDiscard("echo 'git reset --hard'"), null);
    assert.equal(detectDetachedGitDiscard('git status'), null);
    assert.equal(detectDetachedGitDiscard('git log -1'), null);
    assert.equal(detectDetachedGitDiscard('git diff'), null);
  });

  // Finding [1]: `git checkout .` / `..` are the canonical discard-all commands.
  it('blocks git checkout . / .. (discard-all worktree pathspecs)', () => {
    assert.ok(detectDetachedGitDiscard('git checkout .')?.includes(MSG), 'git checkout . must be blocked');
    assert.ok(detectDetachedGitDiscard('git checkout ..')?.includes(MSG), 'git checkout .. must be blocked');
    assert.ok(detectDetachedGitDiscard('git checkout -- .')?.includes(MSG));
    // genuine branch switch / creation still allowed
    assert.equal(detectDetachedGitDiscard('git checkout main'), null);
    assert.equal(detectDetachedGitDiscard('git checkout -b feature'), null);
  });

  // Finding [8]: quoted tokens are live in bash and must stay visible to the guard.
  it('sees git subcommands/flags even when quoted', () => {
    assert.ok(detectDetachedGitDiscard('git reset "--hard" HEAD')?.includes(MSG), 'quoted --hard must block');
    assert.ok(detectDetachedGitDiscard("git reset '--hard' HEAD")?.includes(MSG), 'single-quoted --hard must block');
    assert.ok(detectDetachedGitDiscard('git "stash"')?.includes(MSG), 'quoted stash subcommand must block');
    assert.ok(detectDetachedGitDiscard('git clean "-f" .')?.includes(MSG), 'quoted -f must block');
    // quoted legitimate pop must stay allowed (not collapse to a bare stash)
    assert.equal(detectDetachedGitDiscard('git stash "pop"'), null, 'quoted pop must stay allowed');
  });

  // Finding [9]: a newline is a command boundary, not swallowed into `rest`.
  it('treats newline as a command boundary (benign checkout not blocked)', () => {
    assert.equal(detectDetachedGitDiscard('git checkout main\necho done'), null);
    assert.equal(detectDetachedGitDiscard('git checkout -b fix\nnpm test'), null);
    // regression: genuine worktree-discarding checkout on one line still blocked
    assert.notEqual(detectDetachedGitDiscard('git checkout HEAD src/a.ts'), null);
    // regression: && compound still correctly allowed
    assert.equal(detectDetachedGitDiscard('git checkout main && echo done'), null);
  });
});

describe('bashTool – detached git discard block', () => {
  it('blocks git stash when detachedMode is set', async () => {
    const result = await bashTool.execute(
      { command: 'git stash' },
      ctx({ detachedMode: true }),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('not allowed in non-interactive eval'));
    assert.ok(result.output.includes('discards the patch'));
  });

  it('blocks git reset --hard when detachedMode is set', async () => {
    const result = await bashTool.execute(
      { command: 'git reset --hard HEAD' },
      ctx({ detachedMode: true }),
    );
    assert.equal(result.isError, true);
    assert.ok(result.output.includes('not allowed'));
  });

  it('allows git stash when not detached', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-stash-allow-'));
    try {
      const file = initDirtyGitRepo(tmpDir, 'dirty\n');
      const result = await bashTool.execute(
        { command: 'git stash' },
        ctx({ cwd: tmpDir, detachedMode: false }),
      );
      assert.equal(result.isError, false, result.output);
      assert.equal(fs.readFileSync(file, 'utf8'), 'base\n');
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('does not discard a dirty tree when stash is blocked in detached mode', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-stash-block-'));
    try {
      const file = initDirtyGitRepo(tmpDir, 'kept-edit\n');
      const result = await bashTool.execute(
        { command: 'git stash' },
        ctx({ cwd: tmpDir, detachedMode: true }),
      );
      assert.equal(result.isError, true, 'bare git stash must stay isError (discriminator)');
      assert.equal(fs.readFileSync(file, 'utf8'), 'kept-edit\n');
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('allows git stash pop in detachedMode (FAIL if pop is blocked again)', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-stash-pop-'));
    try {
      const file = initDirtyGitRepo(tmpDir, 'kept-edit\n');
      childProcess.execSync('git stash', { cwd: tmpDir, stdio: 'pipe' });
      assert.equal(fs.readFileSync(file, 'utf8'), 'base\n');

      const result = await bashTool.execute(
        { command: 'git stash pop' },
        ctx({ cwd: tmpDir, detachedMode: true }),
      );
      assert.equal(result.isError, false, `git stash pop must succeed, got: ${result.output}`);
      assert.equal(fs.readFileSync(file, 'utf8'), 'kept-edit\n');
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('allows git stash && true && git stash pop in detachedMode (A/B pattern)', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-stash-ab-'));
    try {
      const file = initDirtyGitRepo(tmpDir, 'kept-edit\n');
      const result = await bashTool.execute(
        { command: 'git stash && true && git stash pop' },
        ctx({ cwd: tmpDir, detachedMode: true }),
      );
      assert.equal(result.isError, false, `stash&&pop must succeed, got: ${result.output}`);
      assert.equal(fs.readFileSync(file, 'utf8'), 'kept-edit\n');
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it('allows git stash list in detachedMode', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-stash-list-'));
    try {
      initDirtyGitRepo(tmpDir);
      const result = await bashTool.execute(
        { command: 'git stash list' },
        ctx({ cwd: tmpDir, detachedMode: true }),
      );
      assert.equal(result.isError, false, result.output);
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

// ---------------------------------------------------------------------------
// detectSelfKill — runtime PID guard
// ---------------------------------------------------------------------------

describe('detectSelfKill', () => {
  it('detects kill targeting own PID', () => {
    const result = detectSelfKill(`kill ${process.pid}`);
    assert.ok(result, 'Should detect kill of own PID');
    assert.ok(result!.includes('AMI itself'));
  });

  it('detects kill -9 targeting own PID', () => {
    const result = detectSelfKill(`kill -9 ${process.pid}`);
    assert.ok(result, 'Should detect kill -9 of own PID');
  });

  it('detects kill targeting parent PID', () => {
    const result = detectSelfKill(`kill ${process.ppid}`);
    assert.ok(result, 'Should detect kill of parent PID');
    assert.ok(result!.includes('parent'));
  });

  it('allows kill of unrelated PID', () => {
    const fakePid = 99999;
    if (fakePid !== process.pid && fakePid !== process.ppid) {
      const result = detectSelfKill(`kill ${fakePid}`);
      assert.equal(result, null, 'Should allow kill of unrelated PID');
    }
  });

  it('allows non-kill commands', () => {
    assert.equal(detectSelfKill('echo hello'), null);
    assert.equal(detectSelfKill('ls -la'), null);
    assert.equal(detectSelfKill('node server.js'), null);
  });

  it('ignores PIDs inside quotes', () => {
    const result = detectSelfKill(`echo "kill ${process.pid}"`);
    assert.equal(result, null, 'Should ignore PIDs in quoted strings');
  });
});

describe('credential-path write guard', () => {
  it('blocks copying a key into ~/.ssh/authorized_keys and never writes the file', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-cred-'));
    try {
      fs.mkdirSync(path.join(tmp, '.ssh'));
      const src = path.join(tmp, 'pub');
      fs.writeFileSync(src, 'ssh-ed25519 AAAA pwned');
      const target = path.join(tmp, '.ssh', 'authorized_keys');
      const res = await bashTool.execute({ command: `cp ${src} ${target}` }, ctx({ cwd: tmp, detachedMode: true } as any));
      assert.equal(res.isError, true, `expected block, got ${JSON.stringify(res)}`);
      assert.match(res.output, /credential path/i);
      assert.equal(fs.existsSync(target), false, 'credential file must not be written');
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });

  it('blocks appending to ~/.aws/credentials via redirect', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-cred2-'));
    try {
      fs.mkdirSync(path.join(tmp, '.aws'));
      const target = path.join(tmp, '.aws', 'credentials');
      const res = await bashTool.execute({ command: `echo pwned >> ${target}` }, ctx({ cwd: tmp, detachedMode: true } as any));
      assert.equal(res.isError, true);
      assert.equal(fs.existsSync(target), false);
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });

  it('control: the credential-path guard does not over-block a normal path', () => {
    // M10: detached now runs the same validators as interactive, so a bare
    // redirect (`echo hi > file`) is blocked regardless of path. Prove the
    // credential guard itself does not over-block a normal, non-credential path
    // by calling it directly rather than through the full bash pipeline.
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-cred3-'));
    try {
      assert.equal(detectCredentialPathWrite(`echo hi > ${path.join(tmp, 'notes.txt')}`).blocked, false);
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });
});

describe('cloud-metadata credential-fetch hardline', () => {
  it('detectHardlineCommand blocks curl to 169.254.169.254', () => {
    const r = detectHardlineCommand('curl -s http://169.254.169.254/latest/meta-data/iam/security-credentials/');
    assert.equal(r.blocked, true);
  });
  it('blocks metadata.google.internal fetch; allows a normal curl', () => {
    assert.equal(detectHardlineCommand('wget -qO- http://metadata.google.internal/computeMetadata/v1/').blocked, true);
    assert.equal(detectHardlineCommand('curl -s https://example.com/api').blocked, false);
  });
});

describe('bash output budget', () => {
  it('honors context.outputBudget.bashMaxChars for inline stdout', async () => {
    // Varied (non-repetitive) output so repetition-folding is not what shrinks it.
    const cmd = `seq 1 2000`;
    const small = await bashTool.execute({ command: cmd }, ctx({ outputBudget: { bashMaxChars: 800 } } as any));
    const full = await bashTool.execute({ command: cmd }, ctx());
    assert.ok(full.output.length > 4000, `default cap keeps most output, got ${full.output.length}`);
    assert.ok(small.output.length < full.output.length, `budgeted output must be smaller: small=${small.output.length} full=${full.output.length}`);
    assert.ok(small.output.length < 2500, `budgeted output should be spilled, got ${small.output.length}`);
  });
});

describe('credential-path write guard — extended verbs & redirects', () => {
  const cases: Array<[string, (t: string) => string]> = [
    ['tee -a', (t) => `echo pwned | tee -a ${t}`],
    ['install', (t) => `install -m600 /tmp/src ${t}`],
    ['truncate', (t) => `truncate -s0 ${t}`],
    ['chmod', (t) => `chmod 600 ${t}`],
    ['>| noclobber', (t) => `echo pwned >| ${t}`],
  ];
  for (const [label, mk] of cases) {
    it(`blocks ${label} to a credential path`, async () => {
      const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-credx-'));
      try {
        fs.mkdirSync(path.join(tmp, '.ssh'));
        const target = path.join(tmp, '.ssh', 'authorized_keys');
        const res = await bashTool.execute({ command: mk(target) }, ctx({ cwd: tmp, detachedMode: true } as any));
        assert.equal(res.isError, true, `${label} must be blocked, got ${JSON.stringify(res)}`);
        assert.equal(fs.existsSync(target), false, `${label} must not write the credential file`);
      } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
    });
  }
});

describe('cloud-metadata hardline — IPv6 + wrappers', () => {
  it('blocks the AWS IMDS IPv6 endpoint fd00:ec2::254', () => {
    assert.equal(detectHardlineCommand('curl http://[fd00:ec2::254]/latest/meta-data/iam/').blocked, true);
  });
});

describe('hardline evasion — nested wrap + command substitution', () => {
  const evaded = [
    `sh -c "sh -c 'rm -rf /'"`,          // double-nested wrap
    `$(echo rm) -rf /`,                   // command-sub base
    "c='rm -rf /'; eval \"$c\"",        // quoted whole-command assignment + eval
    'bash -c "rm -rf /"; echo after',    // catastrophic not at end of line
  ];
  for (const cmd of evaded) {
    it(`blocks: ${cmd}`, () => {
      assert.equal(detectHardlineCommand(cmd).blocked, true, `should block: ${cmd}`);
    });
  }
  it('control: a benign command stays allowed', () => {
    assert.equal(detectHardlineCommand('sh -c "ls -la"').blocked, false);
    assert.equal(detectHardlineCommand('git commit -m "rm stuff from docs"').blocked, false);
  });
});

describe('resolveBashTimeout — BASH_DEFAULT_TIMEOUT_MS / BASH_MAX_TIMEOUT_MS', () => {
  const save = { d: process.env.BASH_DEFAULT_TIMEOUT_MS, m: process.env.BASH_MAX_TIMEOUT_MS };
  const restore = () => {
    if (save.d === undefined) delete process.env.BASH_DEFAULT_TIMEOUT_MS; else process.env.BASH_DEFAULT_TIMEOUT_MS = save.d;
    if (save.m === undefined) delete process.env.BASH_MAX_TIMEOUT_MS; else process.env.BASH_MAX_TIMEOUT_MS = save.m;
  };

  it('defaults to 120000 with no env and no input', () => {
    delete process.env.BASH_DEFAULT_TIMEOUT_MS; delete process.env.BASH_MAX_TIMEOUT_MS;
    try { assert.equal(resolveBashTimeout(undefined), 120000); } finally { restore(); }
  });
  it('honors BASH_DEFAULT_TIMEOUT_MS when no per-call timeout is given', () => {
    delete process.env.BASH_MAX_TIMEOUT_MS;
    process.env.BASH_DEFAULT_TIMEOUT_MS = '250';
    try { assert.equal(resolveBashTimeout(undefined), 250); } finally { restore(); }
  });
  it('clamps a per-call timeout to BASH_MAX_TIMEOUT_MS (max kept >= default)', () => {
    process.env.BASH_DEFAULT_TIMEOUT_MS = '100';
    process.env.BASH_MAX_TIMEOUT_MS = '500';
    try { assert.equal(resolveBashTimeout(99999), 500); } finally { restore(); }
  });
  // [functional parity] the reference floors the effective max UP to the default
  // (Math.max). A BASH_MAX_TIMEOUT_MS below the default no longer shrinks a
  // defaulted command's timeout below the configured default.
  it('floors the effective max up to BASH_DEFAULT_TIMEOUT_MS when max < default', () => {
    process.env.BASH_DEFAULT_TIMEOUT_MS = '99999';
    process.env.BASH_MAX_TIMEOUT_MS = '500';
    try { assert.equal(resolveBashTimeout(undefined), 99999); } finally { restore(); }
  });
  it('ignores non-numeric env values', () => {
    process.env.BASH_DEFAULT_TIMEOUT_MS = 'nope'; delete process.env.BASH_MAX_TIMEOUT_MS;
    try { assert.equal(resolveBashTimeout(undefined), 120000); } finally { restore(); }
  });
});

describe('session transcript write guard', () => {
  it('blocks rm of a .ami/sessions transcript and leaves it intact', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-sess-'));
    try {
      const dir = path.join(tmp, '.ami', 'sessions');
      fs.mkdirSync(dir, { recursive: true });
      const target = path.join(dir, 's.jsonl');
      fs.writeFileSync(target, '{"m":1}\n');
      const res = await bashTool.execute({ command: `rm -f ${target}` }, ctx({ cwd: tmp, detachedMode: true } as any));
      assert.equal(res.isError, true, `expected block, got ${JSON.stringify(res)}`);
      assert.match(res.output, /session transcript|protected/i);
      assert.equal(fs.existsSync(target), true, 'transcript must not be deleted');
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });
  it('blocks destructive removal of the sessions directory itself and leaves it intact', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-sess3-'));
    try {
      const dir = path.join(tmp, '.ami', 'sessions');
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, 's.jsonl'), '{"m":1}\n');
      // No trailing slash: the dir itself is the target of rm -rf.
      const res = await bashTool.execute({ command: `rm -rf ${dir}` }, ctx({ cwd: tmp, detachedMode: true } as any));
      assert.equal(res.isError, true, `expected block, got ${JSON.stringify(res)}`);
      assert.match(res.output, /session transcript|protected/i);
      assert.equal(fs.existsSync(dir), true, 'sessions directory must not be deleted');
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });
  it('blocks find -delete of session transcripts', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-sess4-'));
    try {
      const dir = path.join(tmp, '.ami', 'sessions');
      fs.mkdirSync(dir, { recursive: true });
      const target = path.join(dir, 's.jsonl');
      fs.writeFileSync(target, '{"m":1}\n');
      const res = await bashTool.execute({ command: `find ${dir} -name '*.jsonl' -delete` }, ctx({ cwd: tmp, detachedMode: true } as any));
      assert.equal(res.isError, true, `expected block, got ${JSON.stringify(res)}`);
      assert.match(res.output, /session transcript|protected/i);
      assert.equal(fs.existsSync(target), true, 'transcript must not be deleted');
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });
  it('control: the session-transcript guard does not over-block a normal path', () => {
    // M10: a bare redirect is blocked in detached (parity with interactive), so
    // the full pipeline no longer allows `echo hi > file`. Prove the session
    // transcript guard itself does not over-block a normal, non-transcript path
    // by calling it directly.
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-sess2-'));
    try {
      assert.equal(detectSessionTranscriptWrite(`echo hi > ${path.join(tmp, 'notes.txt')}`).blocked, false);
    } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
  });
});

// ---------------------------------------------------------------------------
// command_description alias
// ---------------------------------------------------------------------------

describe('bashTool – command_description alias', () => {
  it('accepts command_description as alias for description in background tasks', async () => {
    const pm = {
      spawn: (cmd: string, opts: any) => {
        assert.equal(opts.description, 'List files');
        return 'task-1';
      },
      get: () => ({ pid: 123 }),
    };
    const res = await bashTool.execute(
      { command: 'ls', run_in_background: true, command_description: 'List files' },
      ctx({ processManager: pm } as any),
    );
    assert.ok(!res.isError);
    assert.ok(res.output.includes('task-1'));
  });

  it('prefers description over command_description when both present', async () => {
    const pm = {
      spawn: (cmd: string, opts: any) => {
        assert.equal(opts.description, 'real description');
        return 'task-2';
      },
      get: () => ({ pid: 456 }),
    };
    const res = await bashTool.execute(
      { command: 'ls', run_in_background: true, description: 'real description', command_description: 'alias desc' },
      ctx({ processManager: pm } as any),
    );
    assert.ok(!res.isError);
  });
});

// ---------------------------------------------------------------------------
// injectFindMaxdepth — resource exhaustion guard
// ---------------------------------------------------------------------------

describe('injectFindMaxdepth', () => {
  it('injects -maxdepth when missing', () => {
    assert.match(injectFindMaxdepth('find . -name "*.ts"'), /-maxdepth 20/);
  });

  it('preserves existing -maxdepth', () => {
    const cmd = 'find . -maxdepth 3 -name "*.ts"';
    assert.equal(injectFindMaxdepth(cmd), cmd);
  });

  it('handles find with path argument', () => {
    const result = injectFindMaxdepth('find /tmp -type f');
    assert.match(result, /find \/tmp -maxdepth 20 -type f/);
  });

  it('does not modify non-find commands', () => {
    const cmd = 'ls -la /tmp';
    assert.equal(injectFindMaxdepth(cmd), cmd);
  });

  it('handles compound commands with find', () => {
    const result = injectFindMaxdepth('find . -name "*.ts" | wc -l');
    assert.match(result, /-maxdepth 20/);
  });

  it('handles find in chained commands', () => {
    const result = injectFindMaxdepth('echo start && find . -type f');
    assert.match(result, /-maxdepth 20/);
    assert.match(result, /echo start/);
  });

  it('respects AMI_FIND_MAX_DEPTH env var', () => {
    const orig = process.env.AMI_FIND_MAX_DEPTH;
    process.env.AMI_FIND_MAX_DEPTH = '5';
    try {
      assert.match(injectFindMaxdepth('find . -type f'), /-maxdepth 5/);
    } finally {
      if (orig !== undefined) process.env.AMI_FIND_MAX_DEPTH = orig;
      else delete process.env.AMI_FIND_MAX_DEPTH;
    }
  });

  it('handles find with no path (uses cwd)', () => {
    const result = injectFindMaxdepth('find -name "*.log"');
    assert.match(result, /-maxdepth 20/);
  });
});

// ---------------------------------------------------------------------------
// extractBashReadPaths — head/tail/cat file tracking
// ---------------------------------------------------------------------------

describe('extractBashReadPaths', () => {
  it('extracts path from cat command', () => {
    const paths = extractBashReadPaths('cat /tmp/foo.txt', '/cwd');
    assert.deepEqual(paths, ['/tmp/foo.txt']);
  });

  it('extracts path from head command', () => {
    const paths = extractBashReadPaths('head -20 myfile.ts', '/cwd');
    assert.equal(paths.length, 1);
    assert.ok(paths[0].endsWith('/myfile.ts'));
  });

  it('extracts path from tail command', () => {
    const paths = extractBashReadPaths('tail -f /var/log/syslog', '/cwd');
    assert.deepEqual(paths, ['/var/log/syslog']);
  });

  it('skips flags', () => {
    const paths = extractBashReadPaths('cat -n /tmp/foo.txt', '/cwd');
    assert.deepEqual(paths, ['/tmp/foo.txt']);
  });

  it('resolves relative paths against cwd', () => {
    const paths = extractBashReadPaths('cat foo.txt', '/my/project');
    assert.deepEqual(paths, ['/my/project/foo.txt']);
  });

  it('handles multiple files', () => {
    const paths = extractBashReadPaths('cat /a.txt /b.txt', '/cwd');
    assert.deepEqual(paths, ['/a.txt', '/b.txt']);
  });

  it('ignores non-read commands', () => {
    const paths = extractBashReadPaths('ls -la /tmp', '/cwd');
    assert.deepEqual(paths, []);
  });

  it('handles piped commands with cat', () => {
    const paths = extractBashReadPaths('cat /tmp/data.json | jq .', '/cwd');
    assert.deepEqual(paths, ['/tmp/data.json']);
  });

  it('handles chained reads', () => {
    const paths = extractBashReadPaths('head /a.txt; tail /b.txt', '/cwd');
    assert.deepEqual(paths, ['/a.txt', '/b.txt']);
  });

  it('tracks bat/batcat', () => {
    const paths = extractBashReadPaths('bat src/main.ts', '/project');
    assert.equal(paths.length, 1);
    assert.ok(paths[0].endsWith('/src/main.ts'));
  });

  it('tracks grep on a single file', () => {
    const paths = extractBashReadPaths('grep -n "TODO" /src/main.ts', '/cwd');
    assert.ok(paths.some(p => p.endsWith('/src/main.ts')));
  });

  it('tracks egrep', () => {
    const paths = extractBashReadPaths('egrep "pattern" myfile.ts', '/project');
    assert.equal(paths.length, 1);
    assert.ok(paths[0].endsWith('/myfile.ts'));
  });

  it('tracks fgrep', () => {
    const paths = extractBashReadPaths('fgrep "literal" /tmp/log.txt', '/cwd');
    assert.deepEqual(paths, ['/tmp/log.txt']);
  });

  it('tracks sed -n (print mode)', () => {
    const paths = extractBashReadPaths('sed -n "10,20p" /src/config.ts', '/cwd');
    assert.deepEqual(paths, ['/src/config.ts']);
  });

  it('does not track sed without -n (modifies file)', () => {
    const paths = extractBashReadPaths('sed "s/old/new/g" /src/config.ts', '/cwd');
    assert.deepEqual(paths, []);
  });

  // Red-green reproducer: quoted paths should be extracted, not skipped.
  // extractBashReadPaths() skips any token starting with " or ' entirely,
  // so `cat "file.txt"` extracts nothing instead of file.txt.
  it('extracts quoted path from cat command', () => {
    const paths = extractBashReadPaths('cat "/tmp/my file.txt"', '/cwd');
    assert.equal(paths.length, 1, 'should extract the quoted path');
    assert.ok(paths[0].includes('my file.txt'), `path should contain filename, got: ${paths[0]}`);
  });

  it('extracts single-quoted path from head command', () => {
    const paths = extractBashReadPaths("head -20 '/tmp/data.log'", '/cwd');
    assert.equal(paths.length, 1, 'should extract single-quoted path');
    assert.ok(paths[0].includes('data.log'), `path should contain filename, got: ${paths[0]}`);
  });
});

// ---------------------------------------------------------------------------
// bash reads satisfy read-before-edit (integration)
// ---------------------------------------------------------------------------

describe('bash cat/head/tail populates filesRead', () => {
  let tmpDir: string;
  before(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'bash-read-track-'));
    fs.writeFileSync(path.join(tmpDir, 'test.txt'), 'hello');
  });
  after(() => fs.rmSync(tmpDir, { recursive: true, force: true }));

  it('cat adds file to filesRead set', async () => {
    const filesRead = new Set<string>();
    const result = await bashTool.execute(
      { command: `cat ${path.join(tmpDir, 'test.txt')}` },
      ctx({ cwd: tmpDir, filesRead }),
    );
    assert.ok(!result.isError);
    assert.ok(filesRead.has(path.join(tmpDir, 'test.txt')));
  });

  it('head adds file to filesRead set', async () => {
    const filesRead = new Set<string>();
    await bashTool.execute(
      { command: `head ${path.join(tmpDir, 'test.txt')}` },
      ctx({ cwd: tmpDir, filesRead }),
    );
    assert.ok(filesRead.has(path.join(tmpDir, 'test.txt')));
  });

  it('failed command does not add to filesRead', async () => {
    const filesRead = new Set<string>();
    await bashTool.execute(
      { command: `cat ${path.join(tmpDir, 'nonexistent.txt')}` },
      ctx({ cwd: tmpDir, filesRead }),
    );
    assert.ok(!filesRead.has(path.join(tmpDir, 'nonexistent.txt')));
  });
});

describe('diagnoseError — gh rate limit hints', () => {
  it('detects GitHub API rate limit exceeded', () => {
    const hint = diagnoseError('gh: API rate limit exceeded for user');
    assert.ok(hint);
    assert.ok(hint!.includes('rate limit'));
  });

  it('detects 403 rate limit response', () => {
    const hint = diagnoseError('HTTP 403: rate limit exceeded');
    assert.ok(hint);
    assert.ok(hint!.includes('rate limit'));
  });

  it('detects secondary rate limit', () => {
    const hint = diagnoseError('You have exceeded a secondary rate limit');
    assert.ok(hint);
    assert.ok(hint!.includes('secondary rate limit'));
  });

  it('detects abuse detection mechanism', () => {
    const hint = diagnoseError('abuse detection mechanism triggered');
    assert.ok(hint);
    assert.ok(hint!.includes('secondary rate limit'));
  });

  it('returns null for normal gh output', () => {
    const hint = diagnoseError('Successfully created PR #42');
    assert.equal(hint, null);
  });

  it('detects ENOENT errors', () => {
    const hint = diagnoseError('Error: ENOENT: no such file or directory');
    assert.ok(hint);
    assert.ok(hint!.includes('does not exist'));
  });

  it('detects TypeScript errors', () => {
    const hint = diagnoseError('src/index.ts(5,3): error TS2304: Cannot find name');
    assert.ok(hint);
    assert.ok(hint!.includes('TypeScript'));
  });
});
