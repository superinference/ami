import { findJsonDocument } from '../tool-json';
import * as fs from 'fs';
import { projectStateDir } from '../reference-journal';
import * as path from 'path';
import { URL } from 'url';
import { createRequire } from 'module';
import { ToolDefinition, ToolContext, ToolResult } from '../types';
import { validateUrlSafety, httpGet, httpGetWithRetry, MAX_HTTP_BODY_BYTES, EgressBlockedError } from './web-utils';

import { spillToolText, formatSize, spillErrorReason } from './spill-output';
import { isPreapprovedHost, matchDomainRule, shouldReturnRawMarkdown } from './web-preapproved';
import { isSandboxNetworkAskEnabled, requestSandboxHostAccess } from './sandbox-permission-registry';
import { parseEnvBool } from '../utils/env';
import { createCombinedAbortSignal } from '../utils/combined-abort-signal';
import { resolveToolOutputMaxChars, loadProjectConfig } from '../config';
import { errorMessage } from '../credential-guard';
import { MAX_FETCH_DEADLINE_MS, MAX_MARKDOWN_LENGTH, MAX_RESPONSE_LENGTH, MAX_URL_LENGTH, PDF_PARSE_TIMEOUT_MS, detectEgressBlock, extensionForMimeType, filterTextByPattern, htmlToMarkdown, httpStatusText, isBinaryContentType, makeSecondaryModelPrompt, parsePdfWithTimeout, summaryWindow } from './web-fetch-http-status-text';
import type { CacheEntry } from './web-fetch-http-status-text';
export { MAX_FETCH_DEADLINE_MS, MAX_MARKDOWN_LENGTH, PDF_PARSE_TIMEOUT_MS, detectEgressBlock, extensionForMimeType, filterTextByPattern, httpStatusText, isBinaryContentType, makeSecondaryModelPrompt, parsePdfWithTimeout, summaryWindow } from './web-fetch-http-status-text';
export type { PdfParserLike } from './web-fetch-http-status-text';

// --- Byte-limited LRU cache ---
const CACHE_MAX_BYTES = 50 * 1024 * 1024; // 50MB
const CACHE_TTL_MS = 15 * 60 * 1000; // 15 minutes

const fetchCache = new Map<string, CacheEntry>();
let cacheTotalBytes = 0;

// Exported for direct unit testing of the byte-limited LRU cache (TTL expiry,
// re-set, eviction) — paths the public execute() flow cannot reach because it
// always consults getCached (which deletes expired/absent keys) before setCache.
export function getCached(url: string): string | null {
  const entry = fetchCache.get(url);
  if (!entry) return null;
  if (Date.now() - entry.timestamp > CACHE_TTL_MS) {
    fetchCache.delete(url);
    cacheTotalBytes -= entry.sizeBytes;
    return null;
  }
  return entry.content;
}

export function setCache(url: string, content: string): void {
  // If already cached, remove old entry's size first
  const existing = fetchCache.get(url);
  if (existing) {
    cacheTotalBytes -= existing.sizeBytes;
    fetchCache.delete(url);
  }
  const sizeBytes = Buffer.byteLength(content, 'utf-8');
  // Evict oldest entries if over limit
  while (cacheTotalBytes + sizeBytes > CACHE_MAX_BYTES && fetchCache.size > 0) {
    // size > 0 guarantees the iterator yields a key.
    const oldest = fetchCache.keys().next().value as string;
    const oldEntry = fetchCache.get(oldest)!;
    cacheTotalBytes -= oldEntry.sizeBytes;
    fetchCache.delete(oldest);
  }
  fetchCache.set(url, { content, timestamp: Date.now(), sizeBytes });
  cacheTotalBytes += sizeBytes;
}

export const webFetchTool: ToolDefinition = {
  name: 'web_fetch',
  summary: 'Fetches a public web page and returns its content.',
  description:
    'IMPORTANT: web_fetch WILL FAIL for authenticated or private URLs. Before using it, check whether the URL points to an authenticated service (e.g. Google Docs, Confluence, Jira, GitHub); if so, prefer a specialized MCP tool that provides authenticated access.\n' +
    'Fetch content from a URL as text (HTML is auto-stripped) and, when a prompt is given, answer it using a small, fast model.\n' +
    'Usage notes:\n' +
    '  - If an MCP-provided web-fetch tool is available, prefer it over this one — it may have fewer restrictions.\n' +
    '  - HTTP URLs are automatically upgraded to HTTPS.\n' +
    '  - A self-cleaning 15-minute cache speeds up repeated fetches of the same URL.\n' +
    '  - Large pages are summarized against the prompt by a small model; the raw content may not be returned verbatim.\n' +
    '  - If a URL redirects to a different host, protocol, or port, the tool reports the redirect instead of returning the content; re-fetch with the redirect URL to continue.\n' +
    '  - For GitHub URLs, prefer the gh CLI via Bash (e.g. gh pr view, gh issue view, gh api) instead of fetching.\n' +
    '  - NOT for binary files (zip, tar, images) — use bash with curl -O for binary downloads.',
  // Intent synonyms NOT present in the name/description, so ToolSearch can surface
  // web_fetch when the model searches by capability rather than exact wording
  // (parity with the reference's Tool.searchHint).
  searchHint: 'scrape crawl retrieve webpage website visit open link read article rest api endpoint',
  inputSchema: {
    type: 'object',
    properties: {
      url: {
        type: 'string',
        description: 'The URL to fetch',
      },
      prompt: {
        type: 'string',
        description: 'Required. The question or instruction to answer using the fetched content.',
      },
      allowed_domains: {
        type: 'array',
        items: { type: 'string' },
        description: 'Only allow fetching from these domains.',
      },
      blocked_domains: {
        type: 'array',
        items: { type: 'string' },
        description: 'Block fetching from these domains.',
      },
      offset: {
        type: 'number',
        description: 'Character offset into the page text to start reading from. Use when a previous fetch reported truncated content.',
      },
      filter: {
        type: 'string',
        description: 'Optional regular expression. When set, only page-text lines matching it are kept before summarizing/returning — use it to cut a verbose page down to the relevant lines.',
      },
    },
    required: ['url', 'prompt'],
  },
  isReadOnly: true,
  isConcurrencySafe: true,
  // Read-only yet OPEN-WORLD: fetches a live remote URL, so its result depends on
  // external state and is non-reproducible across runs (parity: the reference's isOpenWorld).
  isOpenWorld: true,

  async execute(
    input: Record<string, unknown>,
    context: ToolContext,
  ): Promise<ToolResult> {
    let url = input.url as string;
    const prompt = (input.prompt as string) ?? '';
    const textOffset = (input.offset as number) ?? 0;
    // Effective per-result spill cap: the tool's built-in MAX_RESPONSE_LENGTH clamped
    // by the GLOBAL tool-output default (project `toolOutputMaxChars` config / the
    // AMI_TOOL_OUTPUT_MAX_CHARS env override), so one knob tunes every tool's spill
    // threshold (parity: the reference's getPersistenceThreshold global clamp).
    // Load the project-tier config ONCE: it supplies both the tool-output spill cap
    // and the persistent web_fetch domain policy enforced below.
    const projectConfig = loadProjectConfig(context.cwd);
    const outputMaxChars = resolveToolOutputMaxChars(
      MAX_RESPONSE_LENGTH,
      projectConfig?.toolOutputMaxChars,
    );
    // Test-only dependency seam (defaults to the retrying httpGetWithRetry, which
    // transparently retries transient network/5xx failures with exponential
    // backoff). Lets a test drive the cross-host-redirect branch and other
    // response shapes deterministically.
    const doHttpGet = (context._webFetchHttpGet as typeof httpGet | undefined) ?? httpGetWithRetry;

    // Operator kill-switch (the reference parity): disable outbound web_fetch.
    // FUNCTIONAL CHANGE (additive): read through the shared tolerant parseEnvBool
    // so `=true`/`yes`/`on`/`ON` (not just the strict `'1'`) honour the kill-switch.
    if (parseEnvBool(process.env.CLAUDE_CODE_DISABLE_WEB_FETCH) || parseEnvBool(process.env.SUPERINFERENCE_DISABLE_WEB_FETCH)) {
      return { output: 'Error: web_fetch is disabled (CLAUDE_CODE_DISABLE_WEB_FETCH / SUPERINFERENCE_DISABLE_WEB_FETCH).', isError: true };
    }

    if (!url || url.trim().length === 0) {
      return { output: 'Error: url must not be empty.', isError: true };
    }

    // Auto-upgrade HTTP to HTTPS (skip localhost/127.0.0.1 for local dev servers)
    if (url.startsWith('http://') && !/^http:\/\/(localhost|127\.0\.0\.1)(:|\/|$)/.test(url)) {
      url = url.replace('http://', 'https://');
    }

    // Reject excessively long URLs
    if (url.length > MAX_URL_LENGTH) {
      return { output: `Error: URL exceeds maximum length of ${MAX_URL_LENGTH} characters.`, isError: true };
    }

    // Validate URL
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(url);
    } catch {
      return {
        output: `Error: Invalid URL "${url}". The URL could not be parsed.`,
        isError: true,
      };
    }

    // Strip credentials from the URL before it is used anywhere: not only to keep
    // user:password out of the LLM conversation context, but so the credentials are
    // never transmitted on the wire (Node turns a userinfo-bearing URL into a Basic
    // Authorization header). We fetch, cache, validate, and display the stripped URL.
    let sanitizedUrl = url;
    if (parsedUrl.username || parsedUrl.password) {
      parsedUrl.username = '';
      parsedUrl.password = '';
      sanitizedUrl = parsedUrl.toString();
      url = sanitizedUrl;
    }

    // Domain filtering
    const allowedDomains = input.allowed_domains as string[] | undefined;
    const blockedDomains = input.blocked_domains as string[] | undefined;
    const host = parsedUrl.hostname;

    // Contradictory filters are almost always a mistake and the intent is ambiguous
    // (allow-list and deny-list at once). Reject rather than silently pick one.
    if (allowedDomains && allowedDomains.length > 0 && blockedDomains && blockedDomains.length > 0) {
      return { output: 'Error: Cannot specify both allowed_domains and blocked_domains in the same request.', isError: true };
    }

    // Domain rules accept both a bare host (`example.com`, subdomain-inclusive) and
    // a path-scoped entry (`github.com/anthropics`) with segment-boundary matching,
    // so approval/denial can be scoped to a sub-path of a shared host.
    if (allowedDomains && allowedDomains.length > 0) {
      if (!allowedDomains.some(d => matchDomainRule(host, parsedUrl.pathname, d))) {
        return { output: `Error: Domain "${host}" is not in the allowed domains list.`, isError: true };
      }
    }

    if (blockedDomains && blockedDomains.length > 0) {
      if (blockedDomains.some(d => matchDomainRule(host, parsedUrl.pathname, d))) {
        return { output: `Error: Domain "${host}" is blocked.`, isError: true };
      }
    }

    // Persistent web_fetch domain POLICY (saved `webFetch` config, distinct from the
    // per-request allowed_domains/blocked_domains above): an operator can pin a durable
    // allow/deny-list once instead of repeating it on every call.
    //  - blockedDomains ALWAYS wins: a matching host is refused regardless of any
    //    per-request allow-list, so a saved deny-list cannot be overridden from the call.
    //  - allowedDomains, when non-empty, is the baseline allow-list UNLESS this request
    //    supplied its own allowed_domains (which overrides the saved baseline above).
    const domainPolicy = projectConfig?.webFetch;
    const policyBlocked = domainPolicy?.blockedDomains;
    if (policyBlocked && policyBlocked.length > 0 && policyBlocked.some(d => matchDomainRule(host, parsedUrl.pathname, d))) {
      return { output: `Error: Domain "${host}" is blocked by the web_fetch domain policy.`, isError: true };
    }
    const policyAllowed = domainPolicy?.allowedDomains;
    if ((!allowedDomains || allowedDomains.length === 0) && policyAllowed && policyAllowed.length > 0) {
      if (!policyAllowed.some(d => matchDomainRule(host, parsedUrl.pathname, d))) {
        return { output: `Error: Domain "${host}" is not in the web_fetch allowed-domains policy.`, isError: true };
      }
    }

    // Only allow http/https
    if (
      parsedUrl.protocol !== 'http:' &&
      parsedUrl.protocol !== 'https:'
    ) {
      return {
        output: `Error: Unsupported protocol "${parsedUrl.protocol}". Only http and https are supported.`,
        isError: true,
      };
    }

    // Reject non-publicly-resolvable single-label hostnames (e.g. "intranet",
    // "router") BEFORE any DNS lookup. A hostname with no dot is almost always an
    // internal short name, never a public site, so refuse it structurally (parity
    // with the reference's validateURL `parts.length < 2` guard). `localhost` is left to
    // the SSRF layer (which reports it as a blocked private host), and the whole
    // check is skipped when localhost is explicitly permitted for testing.
    if (!context._allowLocalhostForTesting && host !== 'localhost' && !host.includes('.')) {
      return {
        output: `Error: Hostname "${host}" is not a publicly-resolvable domain (hostname must contain a dot).`,
        isError: true,
      };
    }

    // SSRF protection: block private/metadata hostnames and IPs (before cache check)
    let pinnedIP: string | undefined;
    if (!context._allowLocalhostForTesting) {
      const ssrfResult = await validateUrlSafety(url);
      if ('error' in ssrfResult) {
        return { output: `Error: ${ssrfResult.error}`, isError: true };
      }
      pinnedIP = ssrfResult.resolvedIP;
    }

    // PARITY (interactive per-host sandbox egress approval — the reference's
    // SandboxAskCallback / createSandboxAskCallback): when the deny-by-default
    // egress gate (AMI_SANDBOX_NETWORK_ASK) is on, a host that is neither already
    // granted nor approved here must be approved at request time with the exact
    // "Allow network connection to <host>?" wording, routed through the same
    // permission-prompt handler the rest of the tools use. An approval records a
    // session grant shared with the bash sandbox (so a later sandboxed command to
    // the same host is also permitted); a deny refuses the fetch. Placed BEFORE the
    // cache read so a denied host cannot be served previously-cached content either.
    // Default OFF → no behavior change. Independent of _allowLocalhostForTesting so
    // the gate is exercisable end-to-end against a local mock server.
    if (isSandboxNetworkAskEnabled()) {
      const egressAllowed = await requestSandboxHostAccess(
        host,
        context._permissionPromptHandler,
        context.abortSignal,
      );
      if (!egressAllowed) {
        return { output: `Error: Network connection to "${host}" was not approved.`, isError: true };
      }
    }

    // Response cache check (after SSRF to prevent cache bypass)
    const cacheKey = `${url}\0${prompt}\0${textOffset}`;
    const cached = getCached(cacheKey);
    if (cached !== null) {
      return { output: cached };
    }

    const deadlineMs = (context as any)._fetchDeadlineMs ?? MAX_FETCH_DEADLINE_MS;
    // Use the combined-signal helper's setTimeout/clearTimeout deadline instead of
    // `AbortSignal.timeout(deadlineMs)`: its timer would otherwise linger in native
    // memory for the full (up to 5-minute) deadline even after the fetch settles.
    // `deadline.cleanup()` in the finally frees it the instant the fetch returns.
    const deadline = createCombinedAbortSignal(undefined, { timeoutMs: deadlineMs });
    const deadlineSignal = deadline.signal;
    const fetchSignal = context.abortSignal
      ? AbortSignal.any([context.abortSignal, deadlineSignal])
      : deadlineSignal;

    // Message of an unclassified fetch failure; set by the catch below, which
    // falls through so the generic error is returned after the deadline cleanup.
    let failureMessage: string;
    try {
      const { body, bodyBuffer, statusCode, contentType, finalUrl, truncated, headers, redirectStatusCode } = await doHttpGet(
        url,
        fetchSignal,
        { resolvedIP: pinnedIP, raw: true },
      );

      // Distinguish a network egress-proxy/allowlist block (403 + proxy header)
      // from an ordinary site 403, returning a machine-readable structured error
      // so the caller can tell the two apart.
      const egress = detectEgressBlock(statusCode, headers, host);
      if (egress) {
        return { output: egress, isError: true };
      }

      if (statusCode >= 500) {
        return {
          output: `Error: HTTP ${statusCode} (server error) when fetching ${sanitizedUrl}`,
          isError: true,
        };
      }

      // Redirect-boundary detection. A redirect that crosses an origin boundary
      // (host, protocol-downgrade, or port) is surfaced for re-approval instead of
      // transparently returning content fetched from somewhere the caller did not
      // ask for. Hostnames are www-normalized so a bare `www.` add/remove on the
      // same registrable host is treated as the same origin and the content is kept.
      const originalUrl = new URL(url);
      const finalParsed = new URL(finalUrl);
      const normHost = (h: string): string => h.replace(/^www\./i, '');
      const effectivePort = (u: URL): string =>
        u.port || (u.protocol === 'https:' ? '443' : u.protocol === 'http:' ? '80' : '');
      const hostChanged = normHost(originalUrl.hostname) !== normHost(finalParsed.hostname);
      const protocolDowngrade = originalUrl.protocol === 'https:' && finalParsed.protocol === 'http:';
      const portChanged = effectivePort(originalUrl) !== effectivePort(finalParsed);
      if (hostChanged || protocolDowngrade || portChanged) {
        const reason = hostChanged
          ? 'a different host'
          : protocolDowngrade
            ? 'an insecure (http) protocol'
            : 'a different port';
        const refetch = prompt
          ? `Re-fetch with url="${finalUrl}" and the same prompt="${prompt}" if you still want this content.`
          : `Re-fetch with url="${finalUrl}" if you still want this content.`;
        // Report the actual redirect (3xx) status + reason phrase so the result is
        // self-describing (e.g. "HTTP 301 Moved Permanently"), parity with the reference's
        // status-code-to-text redirect message. Falls back to the final status when
        // no redirect code was captured (e.g. a test seam supplying only finalUrl).
        const redirectCode = redirectStatusCode ?? statusCode;
        const redirectReason = httpStatusText(redirectCode);
        const statusPart = redirectCode
          ? ` (HTTP ${redirectCode}${redirectReason ? ' ' + redirectReason : ''})`
          : '';
        return {
          output: `Redirect detected: ${sanitizedUrl} → ${finalUrl}${statusPart}\nThe URL redirected to ${reason}; the fetched content was not returned. ${refetch}`,
        };
      }

      // Handle PDF responses — extract text from the PDF
      if (contentType.includes('application/pdf') || body.startsWith('%PDF')) {
        try {
          // Resolve pdf-parse from OUR OWN install location, never from the
          // (untrusted) process.cwd(): a cloned repo could ship a malicious
          // node_modules/pdf-parse that would otherwise execute the instant
          // web_fetch retrieves any PDF (arbitrary code execution).
          const ownRequire = createRequire(import.meta.url);
          const { PDFParse } = ownRequire('pdf-parse');
          const pdfBuffer = bodyBuffer ?? Buffer.from(body, 'binary');
          const parser = new PDFParse({ data: pdfBuffer });
          // Time-bound the in-process extraction so a hostile/malformed PDF cannot
          // hang the agent; the parser is always destroyed (even on timeout).
          // pdf-parse's TextResult always carries a string `text` (initialised to
          // '' and filled with per-page markers), so no nullish guard is needed.
          const pdf = await parsePdfWithTimeout<{ text: string; total: number }>(parser, PDF_PARSE_TIMEOUT_MS);
          const pdfText = pdf.text.trim();
          if (pdfText.length > 100) {
            const truncated = spillToolText(context.cwd, 'pdf', pdfText, outputMaxChars);
            return {
              output: `URL: ${sanitizedUrl}\nType: PDF (${pdf.total} pages)\n\n${truncated}`,
              isError: false,
            };
          }
        } catch {}
        // Fallback: try HTML version
        const htmlUrl = url.replace('/pdf/', '/html/');
        if (htmlUrl !== url) {
          try {
            let fallbackIP: string | undefined;
            if (!context._allowLocalhostForTesting) {
              const fallbackSsrf = await validateUrlSafety(htmlUrl);
              if ('error' in fallbackSsrf) throw new Error(fallbackSsrf.error);
              fallbackIP = fallbackSsrf.resolvedIP;
            }
            const htmlResult = await doHttpGet(htmlUrl, fetchSignal, { resolvedIP: fallbackIP });
            if (htmlResult.statusCode < 400 && htmlResult.contentType.includes('text/html')) {
              // Use the Markdown converter (not the plain-text stripHtml) so the
              // HTML-version-of-PDF fallback keeps link targets as [text](url) and
              // heading/list structure, instead of discarding every source URL.
              const htmlContent = htmlToMarkdown(htmlResult.body);
              if (htmlContent.length > 200) {
                const page = spillToolText(context.cwd, 'web-fetch', htmlContent, outputMaxChars);
                return {
                  output: `URL: ${htmlUrl} (HTML version of PDF)\nStatus: ${htmlResult.statusCode}\n\n${page}`,
                  isError: false,
                };
              }
            }
          } catch {}
        }
        return {
          output: `Error: Could not extract text from PDF at "${sanitizedUrl}".`,
          isError: true,
        };
      }

      // Deny-by-default: anything not provably text is persisted as raw bytes so
      // non-text payloads never leak into the model context (see isBinaryContentType).
      if (isBinaryContentType(contentType)) {
        // Derive the extension from a fixed-vocabulary whitelist so a hostile
        // Content-Type header can never inject path separators / garbage into
        // the on-disk filename.
        const ext = extensionForMimeType(contentType);
        // Write the raw bytes, not the lossy UTF-8 string, so the saved file is intact.
        const outBytes = bodyBuffer ?? Buffer.from(body, 'binary');
        try {
          const spillDir = projectStateDir(context.cwd, 'tool-results');
          fs.mkdirSync(spillDir, { recursive: true });
          const spillFile = path.join(spillDir, `fetch-${Date.now()}.${ext}`);
          fs.writeFileSync(spillFile, outBytes);
          return { output: `[Binary content (${contentType}, ${formatSize(outBytes.length)}) saved to ${spillFile}]` };
        } catch (writeErr: unknown) {
          // A disk/permission failure persisting the bytes is surfaced as a clear
          // tool error instead of a generic fetch failure, so the model knows the
          // content was retrieved but could not be saved.
          const reason = spillErrorReason((writeErr as NodeJS.ErrnoException)?.code);
          return {
            output: `Error: could not save binary content (${contentType}, ${formatSize(outBytes.length)}) to disk: ${reason}.`,
            isError: true,
          };
        }
      }

      // A JSON body that was not read to its end is refused: part of a document is not the document.
      if (truncated && (/json/i.test(contentType) || /^\s*(\{\s*"|\[\s*[[{"])/.test(body))) {
        return {
          output: `Error: the JSON response is larger than ${formatSize(MAX_HTTP_BODY_BYTES)} and is not returned in part. `
            + 'Download it to a file (for example curl -o data.json <url>) and query the file with jq.',
          isError: true,
        };
      }

      // Convert HTML to markdown, leave other content types as-is
      let content: string;
      if (contentType.includes('text/html')) {
        content = htmlToMarkdown(body);
      } else {
        content = body;
      }

      // Optional caller-supplied regex content filter: drop every page-text line
      // that does not match, cutting a verbose page down to the relevant lines
      // BEFORE offset/spill/summarization. An invalid pattern is a tool error.
      const rawFilter = input.filter;
      if (rawFilter !== undefined && rawFilter !== null && rawFilter !== '') {
        if (typeof rawFilter !== 'string') {
          return { output: 'Error: filter must be a regular-expression string.', isError: true };
        }
        const filtered = filterTextByPattern(content, rawFilter);
        if ('error' in filtered) {
          return { output: `Error: ${filtered.error}`, isError: true };
        }
        content = filtered.text;
      }

      const totalLength = content.length;
      // A JSON document is never paged by offset: it is shown whole or saved whole.
      const isDocument = findJsonDocument(content) !== null;
      if (textOffset > 0 && !isDocument) {
        if (textOffset >= totalLength) {
          return { output: `No content at offset ${textOffset} (total length: ${totalLength} characters).` };
        }
        content = content.slice(textOffset);
      }
      content = spillToolText(context.cwd, 'web-fetch', content, outputMaxChars);
      const endOffset = textOffset + Math.min(content.length, outputMaxChars);
      const unread = totalLength - endOffset;
      if (unread > 0 && !isDocument) {
        content += `\n\n[${unread.toLocaleString()} characters unread. Use offset=${endOffset} to continue reading.]`;
      }
      if (truncated) {
        content += `\n\n[Download stopped at ${formatSize(MAX_HTTP_BODY_BYTES)}; the rest of the response was not read.]`;
      }

      // Build the result. The status line carries the human-readable reason
      // phrase (e.g. "200 OK") and a separate "Received <size>" line reports the
      // bytes actually fetched, so a fetch result is self-describing at a glance
      // (parity with the reference's "Received 12.3 KB (200 OK)" confirmation).
      const statusText = httpStatusText(statusCode);
      const receivedBytes = bodyBuffer ? bodyBuffer.length : Buffer.byteLength(body);
      const parts: string[] = [];
      parts.push(`URL: ${sanitizedUrl}`);
      parts.push(`Status: ${statusCode}${statusText ? ' ' + statusText : ''}`);
      parts.push(`Received: ${formatSize(receivedBytes)}`);
      parts.push(`Content-Type: ${contentType}`);
      if (prompt) {
        parts.push(`Prompt: ${prompt}`);
      }
      parts.push('');
      parts.push(content);

      let output = parts.join('\n');

      // A fetch to a curated trusted code/docs host (the built-in PREAPPROVED_HOSTS
      // knob) is treated as preapproved: its content is returned VERBATIM without a
      // lossy small-model summarization pass, as long as it fits under the markdown
      // ceiling (parity with the reference's isPreapprovedUrl raw-markdown passthrough).
      const preapprovedHost = isPreapprovedHost(host, parsedUrl.pathname);
      const rawPassthrough = shouldReturnRawMarkdown(host, parsedUrl.pathname, totalLength, MAX_MARKDOWN_LENGTH);

      // Apply prompt to content via LLM summarization (like the reference's applyPromptToMarkdown)
      if (input.prompt && typeof input.prompt === 'string' && context._engineFactory && !rawPassthrough) {
        // A domain the caller explicitly allow-listed — OR one on the built-in
        // preapproved trusted-docs list — is treated as preapproved/trusted, which
        // relaxes the summarizer's copyright/quote guardrails (code-doc excerpts
        // are fine). Everything else gets the strict guidelines.
        const isPreapprovedDomain = preapprovedHost || !!(
          allowedDomains &&
          allowedDomains.length > 0 &&
          allowedDomains.some(d => matchDomainRule(host, parsedUrl.pathname, d))
        );
        let summary = '';
        let summarizeFailed = false;
        try {
          // The summarizer processes UNTRUSTED fetched page content. It only needs to
          // emit text, so it runs under deny-all: a prompt-injection payload in the
          // page cannot coerce it into executing a tool (it never gets auto-allowed).
          const summarizeEngine = context._engineFactory({
            provider: context._providerConfig!,
            cwd: context.cwd,
            permissionMode: 'deny-all',
            maxTurns: 1,
            tokenBudget: 8000,
          });
          const summarizePrompt = makeSecondaryModelPrompt(
            summaryWindow(output),
            input.prompt,
            isPreapprovedDomain,
          );
          for await (const event of summarizeEngine.submit(summarizePrompt)) {
            // Honor cancellation/deadline mid-stream: stop consuming the moment the
            // fetch signal aborts rather than accumulating a partial summary.
            if (fetchSignal.aborted) break;
            if (event.type === 'text_delta') summary += event.text;
          }
          summarizeEngine.shutdown?.();
        } catch {
          // An engine construction/stream failure must not lose the already-fetched
          // raw output — fall back to it. Cancellation is surfaced explicitly below.
          summarizeFailed = true;
        }
        // Surface cancellation/deadline during summarization as an error instead of
        // silently returning the un-summarized raw output (parity with the reference's
        // applyPromptToMarkdown, which re-checks signal.aborted after the model call
        // and throws rather than returning partial content).
        if (fetchSignal.aborted) {
          if (deadlineSignal.aborted) {
            return {
              output: `Error: request exceeded ${Math.round(deadlineMs / 1000)}s overall deadline`,
              isError: true,
            };
          }
          return { output: 'Fetch aborted.', isError: true };
        }
        if (!summarizeFailed && summary.trim()) output = summary.trim();
      }

      // Store in cache
      setCache(cacheKey, output);

      return { output };
    } catch (err: unknown) {
      const message = errorMessage(err);

      if (deadlineSignal.aborted) {
        return {
          output: `Error: request exceeded ${Math.round(deadlineMs / 1000)}s overall deadline`,
          isError: true,
        };
      }

      if (message === 'Aborted') {
        return { output: 'Fetch aborted.', isError: true };
      }

      // An egress-proxy allow-list block is not an origin error — the request
      // never left the network boundary. Report it distinctly with the actionable
      // remedy (allow-list the domain in the egress policy) instead of a generic
      // "Error fetching …" that reads like the site itself failed.
      if (err instanceof EgressBlockedError) {
        return {
          output: `Error: fetching "${sanitizedUrl}" was blocked by the network egress proxy — the domain "${err.domain}" is not on the egress allow-list. Add it to the egress policy to permit this fetch.`,
          isError: true,
        };
      }

      failureMessage = message;
    } finally {
      // Free the deadline timer immediately now that the fetch has settled,
      // rather than letting it linger in native memory until it would fire.
      deadline.cleanup();
    }
    return {
      output: `Error fetching ${sanitizedUrl}: ${failureMessage}`,
      isError: true,
    };
  },
};
