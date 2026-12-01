// Split from hooks.ts (hand-extracted; behavior preserved).
import { spawn as nodeSpawn } from 'child_process';
import type { ChildProcess, SpawnOptions } from 'child_process';
import { log as coreLog } from './logger';
import { killTree } from './utils/shell';
import { boundedHookAppend, resolveHookCwd } from './hooks-event-concurrency-limiter';
import {
  buildPromptResponse,
  createPromptLineScanner,
  serializePromptResponse,
} from './hooks-create-prompt-line-scanner';
import type { PromptRequestHandler } from './hooks-create-prompt-line-scanner';
import {
  hookOutputTruncationNotice,
  MAX_HOOK_COMMAND_OUTPUT_BYTES,
  resolveHookShell,
} from './hooks-hook-event-catalog';

/** Injectable spawn seam for command hooks (tests force stdin destroy/write failures). */
/** Injectable spawn seam for command hooks (tests force stdin destroy/write failures). */
export const hookSpawnHooks: {
  spawn: (
    command: string,
    args: readonly string[],
    options: SpawnOptions,
  ) => ChildProcess;
} = { spawn: nodeSpawn as typeof hookSpawnHooks.spawn };


export async function runCommandHookAsync(
  command: string,
  cwd: string,
  env: Record<string, string>,
  timeout: number,
  stdinData?: string,
  args?: string[],
  signal?: AbortSignal,
  shell?: string,
  // Interactive prompt-elicitation resolver (the reference's `requestPrompt`).
  // When provided, stdout is scanned line-by-line for `PromptRequest` JSON; each
  // request is resolved to a key, a `PromptResponse` is written back to the
  // hook's stdin, and the request lines are stripped from the captured stdout.
  // Its presence also keeps stdin open for the response round-trip.
  requestPrompt?: PromptRequestHandler,
  // Live-output sink (the reference's getHookDisplayText progress source): updated
  // with the current accumulated stdout/stderr on every chunk so a caller polling
  // it (startHookProgressInterval) can stream the hook's output while it runs.
  liveOutput?: { stdout: string; stderr: string },
): Promise<{ exitCode: number; stdout: string; stderr: string; output: string }> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) { reject(new Error('Hook cancelled')); return; }
    // Validate the working directory first — a stale/removed cwd would make
    // spawn throw ENOENT, masquerading as a hook failure (resolveHookCwd).
    const safeCwd = resolveHookCwd(cwd);
    const spawnDesc = args && args.length > 0
      ? { file: args[0], args: args.slice(1) }       // exec form — bypass the shell
      : resolveHookShell(command, shell);            // shell form — per-hook interpreter
    const proc = hookSpawnHooks.spawn(spawnDesc.file, spawnDesc.args, { cwd: safeCwd, env, stdio: ['pipe', 'pipe', 'pipe'] });

    // Capture stdout and stderr SEPARATELY (the reference contract): a command hook's
    // decision JSON is read from stdout, while the human-facing reason comes from
    // stderr. `output` keeps the combined stream for back-compat logging.
    let stdout = '';
    let stderr = '';
    // Bound in-memory capture so a hook that floods a stream cannot OOM the agent
    // (the reference TaskOutput pipe-mode memory boundary). Head-preserving: the
    // decision JSON parsed from the head of stdout always survives; the overflow
    // tail is dropped and a one-time notice is appended at close.
    let stdoutTruncated = false;
    let stderrTruncated = false;
    // Running UTF-8 byte counts threaded into boundedHookAppend so it never
    // re-measures the whole accumulated stream per chunk (avoids O(N·K) growth).
    let stdoutBytes = 0;
    let stderrBytes = 0;
    // Interactive prompt-elicitation scanner: only active when a resolver is
    // supplied. It detects PromptRequest lines in the streaming stdout, resolves
    // each to a key, and writes a PromptResponse back to the hook's stdin. A
    // resolver rejection (user cancelled) closes stdin so the hook does not hang.
    // Serialize prompt handling so responses are written back in request order
    // (the reference's `promptChain`).
    let promptChain: Promise<void> = Promise.resolve();
    const scanner = requestPrompt
      ? createPromptLineScanner((req) => {
          promptChain = promptChain.then(async () => {
            try {
              const selected = await requestPrompt(req);
              proc.stdin?.write(serializePromptResponse(buildPromptResponse(req, selected)), 'utf-8');
            } catch {
              // User cancelled / resolver failed — close stdin so the hook does
              // not hang waiting for a response it will never get.
              try { proc.stdin?.destroy(); } catch { /* already closed */ }
            }
          });
        })
      : undefined;
    proc.stdout?.on('data', (d: Buffer) => {
      const chunk = d.toString();
      scanner?.feed(chunk);
      const r = boundedHookAppend(stdout, chunk, MAX_HOOK_COMMAND_OUTPUT_BYTES, stdoutBytes);
      stdout = r.text; stdoutBytes = r.bytes; if (r.truncated) stdoutTruncated = true;
      if (liveOutput) liveOutput.stdout = stdout;
    });
    proc.stderr?.on('data', (d: Buffer) => {
      const r = boundedHookAppend(stderr, d.toString(), MAX_HOOK_COMMAND_OUTPUT_BYTES, stderrBytes);
      stderr = r.text; stderrBytes = r.bytes; if (r.truncated) stderrTruncated = true;
      if (liveOutput) liveOutput.stderr = stderr;
    });

    proc.stdin?.on('error', (err: NodeJS.ErrnoException) => {
      if (err.code !== 'EPIPE') coreLog('hooks', `Hook stdin error: ${err.message}`);
    });

    // When a prompt resolver is active, stdin MUST stay open so PromptResponse
    // lines can be written back (the reference parity: `requestPrompt` keeps stdin
    // open). Otherwise close stdin once the input payload is written so a hook
    // that reads-to-EOF does not block.
    if (stdinData) {
      try {
        // stdinData (serializeHookEvent output) is already newline-terminated, so
        // the hook's first line-read gets the whole event payload and a later
        // read gets the prompt response — never a stray empty line.
        proc.stdin?.write(stdinData, 'utf-8');
        if (!requestPrompt) proc.stdin?.end();
      } catch { if (!requestPrompt) proc.stdin?.end(); }
    } else if (!requestPrompt) {
      proc.stdin?.end();
    }

    // On timeout/abort, reap the WHOLE process tree (killTree), not just the
    // direct `bash -c` child: a hook that backgrounded a `sleep 30 &`, started a
    // server, or spawned a `docker`/`curl` grandchild would otherwise leak those
    // descendants after the hook is declared timed-out. killTree enumerates the
    // child's process tree (+ a process-group sweep) and SIGKILLs every member
    // (the reference's treeKill parity).
    const timer = setTimeout(() => {
      killTree(proc);
      reject(new Error(`Hook timed out after ${timeout}ms`));
    }, timeout);

    // Parent/user cancellation: kill the child tree and surface a distinct
    // "cancelled" outcome (vs timeout) so callers can tell them apart.
    const onAbort = () => {
      killTree(proc);
      clearTimeout(timer);
      reject(new Error('Hook cancelled'));
    };
    if (signal) signal.addEventListener('abort', onAbort, { once: true });
    const detach = () => { if (signal) signal.removeEventListener('abort', onAbort); };

    proc.on('close', (code) => {
      clearTimeout(timer);
      detach();
      // Strip handled prompt-request lines from the captured stdout so the
      // decision parser never sees the elicitation protocol chatter.
      if (scanner) stdout = scanner.stripProcessed(stdout);
      if (stdoutTruncated) stdout += hookOutputTruncationNotice('stdout');
      if (stderrTruncated) stderr += hookOutputTruncationNotice('stderr');
      resolve({ exitCode: code ?? 1, stdout, stderr, output: stdout + stderr });
    });

    proc.on('error', (err) => {
      clearTimeout(timer);
      detach();
      reject(err);
    });
  });
}
