// Split from bash.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { ImageContent } from '../types';
import { compressImageBuffer, detectImageFormatFromBase64, createImageMetadataText, ImageResizeError, IMAGE_TARGET_RAW_SIZE } from './file-read';
import { SHELL_IMAGE_DATA_URI_RE } from './bash-build-bash-input-schema';
import { formatDuration, truncateBashText } from './bash-interpret-exit-code';
import { resolveBashMaxOutput } from './bash-subprocess-env';

/** Raw-byte ceiling for a shell-produced image before we refuse to decode it
 *  (parity: the reference's MAX_IMAGE_FILE_SIZE = 20MB). Estimated from the base64
 *  length BEFORE allocating the buffer, so a pathological data URI can't OOM us. */
const MAX_SHELL_IMAGE_RAW_BYTES = 20 * 1024 * 1024;

/**
 * When a command's stdout is a single base64 `data:image/...;base64,...` URI
 * (a screenshot / plot / chart-generator / `… | base64 --to-data-uri`), build a
 * real image tool_result instead of a text blob that spillToolText would truncate
 * into a corrupt base64 string. Returns the `{type:'image',source:{type:'base64',…}}`
 * JSON the engine already recognizes (parseImageToolOutput) — so surfacing a
 * shell-produced image needs no new engine wiring. Reuses file_read's
 * compressImageBuffer for the shared size/dimension caps (high-DPI downsample +
 * 5MB API ceiling), matching how file reads encode images. Returns null when
 * stdout is not a bare image data URI (ordinary text output is unchanged).
 * Parity: the reference BashTool utils isImageOutput / buildImageToolResult /
 * resizeShellImageOutput.
 */
export async function maybeBuildShellImageOutput(stdout: string): Promise<string | null> {
  const m = stdout.trim().match(SHELL_IMAGE_DATA_URI_RE);
  if (!m) return null;
  const declaredType = m[1].toLowerCase();
  // The input is trimmed, so the payload ends in a non-space character and is never
  // empty once its inner whitespace is removed.
  const b64 = m[2].replace(/\s+/g, '');
  // Estimate raw size (base64 inflates by 4/3) before decoding to fail fast on an
  // oversized URI without materializing the buffer.
  if (Math.floor((b64.length * 3) / 4) > MAX_SHELL_IMAGE_RAW_BYTES) {
    return `[Image output omitted: exceeds the ${MAX_SHELL_IMAGE_RAW_BYTES / (1024 * 1024)}MB limit for shell-produced images. Write it to a file and open it with file_read instead.]`;
  }
  const buffer = Buffer.from(b64, 'base64');
  if (buffer.length === 0) return null;
  const sniffed = detectImageFormatFromBase64(b64);
  try {
    const compressed = await compressImageBuffer(buffer, IMAGE_TARGET_RAW_SIZE, sniffed || declaredType);
    const block: ImageContent & { metadata?: string } = {
      type: 'image',
      source: { type: 'base64', media_type: compressed.mediaType, data: compressed.base64 },
    };
    const meta = compressed.dimensions ? createImageMetadataText(compressed.dimensions, 'bash stdout') : null;
    if (meta) block.metadata = meta;
    return JSON.stringify(block);
  } catch (err) {
    // compressImageBuffer catches every processor failure itself and either passes
    // the raw bytes through or throws ImageResizeError, so that is all that lands here.
    return `[Image output could not be prepared: ${(err as ImageResizeError).message}]`;
  }
}

export function formatOutput(
  stdout: string,
  stderr: string,
  exitCode: number | null,
  extra?: string,
): string {
  const parts: string[] = [];
  // Honor BASH_MAX_OUTPUT_LENGTH (parity knob); defaults to MAX_OUTPUT_LENGTH.
  const maxOutput = resolveBashMaxOutput();

  if (stdout.length > 0) {
    parts.push(truncateBashText(stdout, maxOutput));
  }

  if (stderr.length > 0) {
    const label = stdout.length > 0 ? '\n[stderr]\n' : '';
    const remaining = Math.max(
      1000,
      maxOutput - (parts.join('').length),
    );
    parts.push(label + truncateBashText(stderr, remaining));
  }

  if (extra) {
    parts.push(extra);
  }

  if (exitCode !== null && exitCode !== undefined) {
    parts.push(`Exit code: ${exitCode}`);
  }

  return parts.join('\n').trim() || '(no output)';
}

/**
 * Build the result shown when a command hits its timeout and is auto-moved to
 * the background. The partial stdout/stderr captured before the timeout is
 * surfaced under an "[output so far]" header so the agent loop can act on the
 * in-progress results instead of losing them; when nothing was captured, only
 * the still-running notice is returned.
 */
export function formatTimeoutBackgroundOutput(
  stdout: string,
  stderr: string,
  timeout: number,
  taskId: string,
  opts?: { detachedMode?: boolean; outputPath?: string },
): string {
  let notice =
    `Command timed out after ${formatDuration(timeout)}. Auto-moved to background as task ${taskId}. ` +
    'The command is still running in the background — use task_output to check progress.';
  // Surface where the full output is being written so the model can tail/re-read
  // it (parity: the reference's background notice includes the output file path).
  if (opts?.outputPath) {
    notice += ` Output is being written to: ${opts.outputPath}.`;
  }
  // Assistant/detached-mode coaching: steer the main agent to keep itself
  // responsive rather than blocking on the long task (parity: the reference's
  // assistant-mode auto-background wording).
  if (opts?.detachedMode) {
    notice +=
      ' In assistant mode, delegate long-running work to an agent or use ' +
      'run_in_background to keep this conversation responsive.';
  }
  // Decide "nothing captured" from the raw streams, not by string-comparing
  // formatOutput's result to its '(no output)' sentinel — a command whose real
  // partial output is literally '(no output)' must still be surfaced.
  if (stdout.trim().length === 0 && stderr.trim().length === 0) return notice;
  return `${notice}\n\n[output so far]\n${formatOutput(stdout, stderr, null)}`;
}