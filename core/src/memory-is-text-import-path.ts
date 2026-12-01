// Split from memory.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as path from 'path';

/**
 * Deny-by-default allowlist of file extensions that `@include` / `@path` imports
 * are permitted to inline into instructions/memory. Parity with the reference's
 * `TEXT_FILE_EXTENSIONS` (the reference's markdown-memory module `parseMemoryFileContent`): a crafted
 * CLAUDE.md/AGENTS.md could otherwise slurp a binary blob (an image, PDF, archive,
 * shared object, `.so.1`, `.dat`, or any novel binary format) into the system
 * prompt. An allowlist is strictly safer than a finite binary DENYlist, which any
 * unlisted or multi-dotted extension silently defeats. See {@link isTextImportPath}.
 */
const TEXT_FILE_EXTENSIONS = new Set([
  // Markdown and text
  '.md', '.txt', '.text',
  // Data formats
  '.json', '.yaml', '.yml', '.toml', '.xml', '.csv',
  // Web
  '.html', '.htm', '.css', '.scss', '.sass', '.less',
  // JavaScript/TypeScript
  '.js', '.ts', '.tsx', '.jsx', '.mjs', '.cjs', '.mts', '.cts',
  // Python
  '.py', '.pyi', '.pyw',
  // Ruby
  '.rb', '.erb', '.rake',
  // Go
  '.go',
  // Rust
  '.rs',
  // Java/Kotlin/Scala
  '.java', '.kt', '.kts', '.scala',
  // C/C++
  '.c', '.cpp', '.cc', '.cxx', '.h', '.hpp', '.hxx',
  // C#
  '.cs',
  // Swift
  '.swift',
  // Shell
  '.sh', '.bash', '.zsh', '.fish', '.ps1', '.bat', '.cmd',
  // Config
  '.env', '.ini', '.cfg', '.conf', '.config', '.properties',
  // Database / query
  '.sql', '.graphql', '.gql',
  // Protocol
  '.proto',
  // Frontend frameworks
  '.vue', '.svelte', '.astro',
  // Templating
  '.ejs', '.hbs', '.pug', '.jade',
  // Other languages
  '.php', '.pl', '.pm', '.lua', '.r', '.dart', '.ex', '.exs', '.erl', '.hrl',
  '.clj', '.cljs', '.cljc', '.edn', '.hs', '.lhs', '.elm', '.ml', '.mli',
  '.f', '.f90', '.f95', '.for',
  // Build files
  '.cmake', '.make', '.makefile', '.gradle', '.sbt',
  // Documentation
  '.rst', '.adoc', '.asciidoc', '.org', '.tex', '.latex',
  // Lock files (often text-based)
  '.lock',
  // Misc
  '.log', '.diff', '.patch',
]);

/**
 * Whether an `@include`/`@path` target may be inlined, by extension. Deny by
 * default: an EXTENSIONLESS file (`Dockerfile`, `Makefile`, `LICENSE`) is allowed,
 * but a file carrying an extension that is NOT a known text type is skipped.
 * Mirrors the reference's `if (ext && !TEXT_FILE_EXTENSIONS.has(ext))` gate, so a
 * multi-dotted binary like `libatomic.so.1` (extname `.1`) is correctly refused.
 */
export function isTextImportPath(filePath: string): boolean {
  const ext = path.extname(filePath).toLowerCase();
  return ext === '' || TEXT_FILE_EXTENSIONS.has(ext);
}
