export const LOG_TIERS = ['builtin', 'prepend', 'user', 'append', 'core', 'engine'] as const;
export type LogTier = (typeof LOG_TIERS)[number];

// ---------------------------------------------------------------------------
// Terminal-safety sanitization (FUNCTIONAL ADDITION)
// ---------------------------------------------------------------------------
// Log messages flow straight into a terminal / UI. Raw, attacker-influenced text
// (tool output, file contents, remote data) can carry ANSI escape sequences,
// C0/C1 control characters, carriage-return line overwrites, OSC title/hyperlink
// injections and embedded secrets. These are stripped/redacted/bounded before a
// message is stored so it can never drive the terminal or leak credentials.
// All transforms are additive: plain text passes through unchanged.

export interface SanitizeLogOptions {
  /** Maximum stored length in UTF-16 code units. Longer messages are truncated
   *  with a visible marker. Default 10_000. Non-positive disables the cap. */
  maxLength?: number;
  /** Redact common secret shapes (API keys, tokens, key=value). Default true. */
  redactSecrets?: boolean;
  /** Strip ANSI/OSC/DCS escape sequences. Default true. */
  stripAnsi?: boolean;
  /** Strip C0/C1 control characters. Default true. */
  stripControl?: boolean;
  /** Keep real newlines (\n). When false they are collapsed to spaces. Default true. */
  allowNewlines?: boolean;
}

// ESC-introduced sequences: CSI (ESC [ … final), OSC (ESC ] … BEL|ST),
// DCS/SOS/PM/APC (ESC P|X|^|_ … ST), 2-char escapes, and lone 8-bit CSI (0x9B).
// eslint-disable-next-line no-control-regex
// C0 controls 0x00-0x1F and DEL 0x7F, and C1 controls 0x80-0x9F.
// Tab (0x09) and newline (0x0A) are handled separately so they can be preserved.
// eslint-disable-next-line no-control-regex
// Ordered, high-signal secret shapes. Conservative on purpose: prefixed vendor
// tokens and explicit key=value pairs only, to avoid mangling ordinary prose.
export interface LogEntry {
  message: string;
  tier: LogTier;
  source: string;
  timestamp: number;
  level: 'debug' | 'info' | 'warn' | 'error';
}

