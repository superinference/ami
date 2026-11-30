// Split from permissions.ts (move-only).
/**
 * Shell wrappers that execute their arguments as commands.
 * If we see these, we must also classify the inner command.
 */
export const SHELL_WRAPPERS = new Set([
  'bash', 'sh', 'zsh', 'dash', 'fish', 'ksh', 'csh', 'tcsh',
  // Windows shells + `.exe` variants. Like the Unix shells above, each execs its
  // `-Command`/`-c` (powershell/pwsh) or `/c`,`/k` (cmd) argument as a command,
  // so it must be unwrapped during decomposition — otherwise a denied inner
  // command hides behind `powershell -Command "<denied>"` / `pwsh -c …` /
  // `cmd /c …` / `bash.exe -c …` and the deny/allow rule never sees it. This is
  // the decomposition half of the protection BARE_SHELL_PREFIXES already gives
  // at the prefix-suggestion boundary (the reference's DANGEROUS_SHELL_PREFIXES).
  'cmd', 'cmd.exe', 'powershell', 'powershell.exe', 'pwsh', 'pwsh.exe', 'bash.exe',
  'env', 'sudo', 'su', 'doas', 'nohup', 'nice', 'timeout',
  'xargs', 'exec', 'eval',
  // `time <cmd>` measures the inner command's runtime — the SAFETY of the line is
  // the safety of the inner command, so unwrap it (the reference's `time` command spec).
  'time',
  // `stdbuf [opts] <cmd>` only tweaks the inner command's stdio buffering — the
  // safety of the line is the inner command's. bash-security's SAFE_WRAPPERS
  // already unwraps `stdbuf`; add it here too so the two layers agree and the
  // existing stdbuf operand-skip below becomes reachable.
  'stdbuf',
  // `srun [opts] <cmd>` is a SLURM launcher whose trailing operand is itself a
  // command run on cluster nodes (the reference's srun spec marks that arg isCommand).
  // Unwrap it so `srun rm -rf /` / `srun mkfs …` classify on the INNER command
  // rather than the opaque `srun` token.
  'srun',
  'watch', 'ionice', 'setarch', 'taskset', 'chrt', 'strace', 'ltrace',
]);
