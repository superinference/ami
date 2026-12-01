// Extracted from client.ts
import type { ChildProcess } from 'child_process';
import { SHUTDOWN_SIGINT_MS, SHUTDOWN_SIGTERM_MS, SHUTDOWN_TOTAL_MS } from './client-validate-mcp-notification-params';
import type { McpTerminalError, McpTerminalErrorCode } from './client-validate-mcp-notification-params';

const TERMINAL_ERROR_CODES = new Set([
  'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'EHOSTUNREACH', 'ECONNREFUSED', 'ESRCH',
]);

export function mcpTerminalErrorContext(code: string): string {
  switch (code) {
    case 'ECONNRESET': return 'Connection reset by peer — server crashed or restarted';
    case 'ETIMEDOUT': return 'Connection timed out — network issue or server unresponsive';
    case 'EPIPE': return 'Broken pipe — server closed unexpectedly';
    case 'EHOSTUNREACH': return 'Host unreachable — network connectivity issue';
    case 'ECONNREFUSED': return 'Connection refused — server is down';
    case 'ESRCH': return 'Process not found — server terminated';
    default: return `System error: ${code}`;
  }
}

export function classifyMcpTerminalError(err: Error): McpTerminalError {
  const errWithCode = err as NodeJS.ErrnoException;
  const code = errWithCode.code;
  const msg = err.message?.toLowerCase() ?? '';

  if (code && TERMINAL_ERROR_CODES.has(code)) {
    return { code: code as McpTerminalErrorCode, message: mcpTerminalErrorContext(code), original: err };
  }
  if (msg.includes('spawn')) {
    return { code: 'SPAWN_ERROR', message: 'Failed to spawn MCP server process', original: err };
  }
  if (msg.includes('terminated') || msg.includes('killed')) {
    return { code: 'ESRCH', message: 'MCP server process terminated', original: err };
  }
  return { code: 'UNKNOWN', message: err.message, original: err };
}

export function isMcpSessionExpiredBody(body: string): boolean {
  return body.includes('"code":-32001') || body.includes('"code": -32001');
}

export function isMcpConnectionClosedError(code: unknown, message: unknown): boolean {
  return code === -32000 && typeof message === 'string' && message.toLowerCase().includes('connection closed');
}

export function formatMcpStdioExitMessage(
  code: number | null,
  signal: NodeJS.Signals | null,
  stderrTail: string[],
): string {
  const cause = code !== null ? `code ${code}` : `signal ${signal}`;
  let msg = `MCP server exited with ${cause}`;
  const failed = code !== 0;
  if (failed && stderrTail.length > 0) {
    msg += `\nServer stderr (${cause}):\n${stderrTail.join('\n')}`;
  }
  return msg;
}

export function gracefulShutdownStdioChild(proc: ChildProcess, pid: number | null): void {
  if (!pid) {
    try { proc.kill('SIGKILL'); } catch {}
    return;
  }

  const processExists = (): boolean => {
    try { process.kill(pid, 0); return true; } catch { return false; }
  };

  if (!processExists()) return;

  try { proc.kill('SIGINT'); } catch {}

  const checkAfterSigint = setTimeout(() => {
    if (!processExists()) return;
    try { proc.kill('SIGTERM'); } catch {}

    const checkAfterSigterm = setTimeout(() => {
      if (!processExists()) return;
      try { process.kill(pid, 'SIGKILL'); } catch {}
    }, SHUTDOWN_SIGTERM_MS);
    checkAfterSigterm.unref();
  }, SHUTDOWN_SIGINT_MS);
  checkAfterSigint.unref();

  const failsafe = setTimeout(() => {
    if (processExists()) {
      try { process.kill(pid, 'SIGKILL'); } catch {}
    }
  }, SHUTDOWN_TOTAL_MS);
  failsafe.unref();
}