/**
 * Average number of characters per token. This is a rough heuristic that works
 * reasonably well for English text across most LLM tokenisers.
 */
const CHARS_PER_TOKEN = 4;

/**
 * Provides a rough token estimate for a piece of text based on a
 * characters-per-token heuristic (default ~4).
 *
 * The ratio is configurable so a caller that knows its content is denser than
 * average prose (e.g. JSON, where `{`/`}`/`:`/`,`/`"` are mostly single-char
 * tokens) can pass a tighter value and avoid under-counting. Mirrors the reference's
 * `roughTokenCountEstimation(content, bytesPerToken = 4)`.
 */
export function estimateTokens(text: string, charsPerToken: number = CHARS_PER_TOKEN): number {
  if (text.length === 0) return 0;
  // Guard against a non-positive ratio producing Infinity/NaN; fall back to the default.
  const ratio = charsPerToken > 0 ? charsPerToken : CHARS_PER_TOKEN;
  return Math.ceil(text.length / ratio);
}

/**
 * Chars-per-token ratio for a given file extension. Dense structured text
 * (JSON/JSONL/JSONC) is dominated by single-character tokens (`{`, `}`, `:`,
 * `,`, `"`), so its real ratio is closer to 2 than the default ~4 — using the
 * generic ratio badly UNDER-estimates JSON and can let an oversized tool
 * result slip past a token budget. Mirrors the reference's bytesPerTokenForFileType.
 */
export function charsPerTokenForFileType(fileExtension: string): number {
  switch (fileExtension.toLowerCase().replace(/^\./, '')) {
    case 'json':
    case 'jsonl':
    case 'jsonc':
      return 2;
    default:
      return CHARS_PER_TOKEN;
  }
}

/**
 * Like {@link estimateTokens} but uses a content-type-aware chars-per-token
 * ratio when the file type is known (dense JSON counts ~2 chars/token). Used
 * when an API-based token count is unavailable and the rough estimate must not
 * under-count a structured payload.
 */
export function estimateTokensForFileType(text: string, fileExtension: string): number {
  return estimateTokens(text, charsPerTokenForFileType(fileExtension));
}

/**
 * Estimate the total token cost of an array of tool schemas
 * (name + description + JSON-serialised inputSchema).
 *
 * `charsPerToken` defaults to the generic ~4 ratio; because a tool's
 * `inputSchema` is serialised to dense JSON, a caller that wants a tighter
 * (less optimistic) estimate can pass `charsPerTokenForFileType('json')` so the
 * schema portion is not under-counted.
 */
export function estimateToolSchemaTokens(
  tools: Array<{ name: string; description: string; inputSchema: unknown }>,
  charsPerToken: number = CHARS_PER_TOKEN,
): number {
  let total = 0;
  for (const tool of tools) {
    total += estimateTokens(tool.name + tool.description + JSON.stringify(tool.inputSchema), charsPerToken);
  }
  return total;
}

