/**
 * Output bounding for a single tool result (Orca-parity `tool-output-limits.ts`:
 * `pageOfText` / `truncationNote` / `capToolOutput`).
 *
 * How much one tool answer may hand an agent: long text is paged by offset, and
 * content still over the cap is cut with a marker that SAYS it was cut and how to
 * see less at once — never silently. Truncation/paging notes always go AFTER the
 * capped content so they survive the cut and reach the model.
 *
 * Two independent axes are bounded:
 *   - characters (`pageOfText` / `capToolOutput`, cap `TOOL_OUTPUT_MAX_CHARS`) —
 *     what the model reads; a page leaves room under the cap for the fence/notes.
 *   - bytes (`pageOfBytes` / `capToolOutputBytes`, cap `TOOL_DOWNLOAD_MAX_BYTES`) —
 *     what a download/attachment carries over the wire. Byte paging splits on a
 *     UTF-8 character boundary so a page is never a half-encoded codepoint.
 *
 * Pure, dependency-free, and deterministic so both the engine (common/) and any
 * frontend bound output identically — the paging offset in `nextOffset` is the
 * value the caller passes back to read the following page.
 */

/** List tool answers page this many items at a time (Orca `TOOL_LIST_PAGE_SIZE`). */
export const TOOL_LIST_PAGE_SIZE = 20;
/** The hard character cap one text answer may hand the model. */
export const TOOL_OUTPUT_MAX_CHARS = 20_000;
/** A text page leaves room under the cap for the fence and paging/truncation notes. */
export const TOOL_TEXT_PAGE_CHARS = 16_000;
/** The most bytes one answer carries (a download / attachment). */
export const TOOL_DOWNLOAD_MAX_BYTES = 2_900_000;

/** What `boundToolOutput` did to a tool answer, so a caller can offer the next page explicitly. */
export interface BoundedToolOutput {
  /** The bounded text to hand the model (capped content + any note). */
  text: string;
  /** Total length of the ORIGINAL content in characters. */
  total: number;
  /** Whether content was cut (true ⇒ a truncation note is present in `text`). */
  truncated: boolean;
  /** The offset to pass back to read the next page, when the source had more. */
  nextOffset?: number;
}

