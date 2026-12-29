/**
 * A tool's JSON is never cut: part of a document is not the document. Every place that shortens tool output
 * asks here first. A document that is too large to show is saved whole and the model is told where.
 */
import * as fs from 'fs';
import { createHash } from 'crypto';
import * as path from 'path';
import { parseFileImagesOutput, parseImageToolOutput } from './tools/picture-envelope';

export interface JsonDocument {
  value: unknown;
  /** The output is the document and nothing else (notes before or after it make this false). */
  whole: boolean;
  /** One JSON value per line rather than one document. */
  lines: boolean;
  /** Where the document is in an output that has text around it. */
  span?: [number, number];
}

/** How much the search for an embedded document may read beyond twice the text's own length. */
const SCAN_ALLOWANCE = 4_000_000;
/** Text around a document this short is quoted in the notice, so the saved file is the document alone. */
const QUOTED_AROUND_CHARS = 2_000;
/** A document this long inside other text counts even when the text around it is longer. */
const LARGE_EMBEDDED_CHARS = 10_000;

function parsed(text: string): { value: unknown } | null {
  try {
    const value = JSON.parse(text) as unknown;
    return value !== null && typeof value === 'object' ? { value } : null;
  } catch {
    return null;
  }
}

/** One value per line, or null at the first line that is not one. */
function parsedLines(text: string): unknown[] | null {
  const values: unknown[] = [];
  for (let start = 0; start < text.length;) {
    const newline = text.indexOf('\n', start);
    const end = newline === -1 ? text.length : newline;
    const line = text.slice(start, end).trim();
    start = end + 1;
    if (line === '') continue;
    const found = parsed(line);
    if (!found) return null;
    values.push(found.value);
  }
  return values.length > 1 ? values : null;
}

/** Index after the bracket that closes the one at `start`, or -1. Brackets inside strings do not count. */
function closingIndex(text: string, start: number): number {
  let depth = 0;
  let inString = false;
  for (let i = start; i < text.length; i++) {
    const c = text[i];
    if (inString) {
      if (c === '\\') i++;
      else if (c === '"') inString = false;
    } else if (c === '"') inString = true;
    else if (c === '{' || c === '[') depth++;
    else if ((c === '}' || c === ']') && --depth === 0) return i + 1;
  }
  return -1;
}

/**
 * The JSON an output holds, or null when it is text: the whole output, one value per line, or a document
 * starting a line that makes up most of it or is large (a result followed by a warning or an exit code).
 */
export function findJsonDocument(output: string): JsonDocument | null {
  const trimmed = output.trim();
  if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
    const whole = parsed(trimmed);
    if (whole) return { value: whole.value, whole: true, lines: false };
    const values = parsedLines(trimmed);
    if (values) return { value: values, whole: true, lines: true };
  }
  const opening = /^[ \t]*[{[]/gm;
  // An unclosed bracket is read to the end of the text, so the search stops once it has read that much.
  let budget = output.length * 2 + SCAN_ALLOWANCE;
  for (let match = opening.exec(output); match && budget > 0; match = opening.exec(output)) {
    const start = match.index + match[0].length - 1;
    const end = closingIndex(output, start);
    budget -= (end === -1 ? output.length : end) - start;
    if (end === -1) continue;
    const size = end - start;
    if (size * 2 < output.length && size < LARGE_EMBEDDED_CHARS) {
      opening.lastIndex = end; // nothing inside it is larger
      continue;
    }
    const found = parsed(output.slice(start, end));
    if (found) return { value: found.value, whole: false, lines: false, span: [start, end] };
  }
  return null;
}

/** True for a result the engine delivers to the model as pictures; its base64 is not text the model reads. */
export function carriesPictures(output: string): boolean {
  return parseImageToolOutput(output) !== null || parseFileImagesOutput(output) !== null;
}

/** True when cutting `output` would leave part of a JSON document or of a picture. */
export function mustStayWhole(output: string): boolean {
  return carriesPictures(output) || findJsonDocument(output) !== null;
}

/**
 * The first `max` characters of a text with `marker` after them. JSON and pictures come back whole: the
 * executor saves them to a file when they are too large to show.
 */
export function cutText(text: string, max: number, marker: string): string {
  if (text.length <= max || mustStayWhole(text)) return text;
  return text.slice(0, max) + marker;
}

/**
 * The same JSON on several lines, so it can be read in ranges. Only white space between tokens is added:
 * numbers and strings keep their exact characters.
 */
export function indentJson(json: string): string {
  let out = '';
  let depth = 0;
  let inString = false;
  const newline = () => `\n${'  '.repeat(depth)}`;
  for (let i = 0; i < json.length; i++) {
    const c = json[i]!;
    if (inString) {
      out += c;
      if (c === '\\') out += json[++i]!;
      else if (c === '"') inString = false;
    } else if (c === '"') {
      inString = true;
      out += c;
    } else if (c === '{' || c === '[') {
      depth++;
      out += c + newline();
    } else if (c === '}' || c === ']') {
      depth--;
      out += newline() + c;
    } else if (c === ',') out += c + newline();
    else if (c === ':') out += ': ';
    else if (!/\s/.test(c)) out += c;
  }
  return out;
}

const kind = (v: unknown): string =>
  Array.isArray(v) ? `array of ${v.length}` : v === null ? 'null' : typeof v === 'object' ? 'object' : typeof v;

/** The outline of a document: its top level, never its data. */
export function describeJson(value: unknown): string {
  const keys = (o: object) => {
    const entries = Object.entries(o);
    const shown = entries.slice(0, 20).map(([k, v]) => `${k.slice(0, 60)} (${kind(v)})`).join(', ');
    return entries.length > 20 ? `${shown}, and ${entries.length - 20} more` : shown;
  };
  if (Array.isArray(value)) {
    const first = value[0] as unknown;
    const of = first !== null && typeof first === 'object' && !Array.isArray(first) ? `; the first has keys ${keys(first)}` : '';
    return `array of ${value.length} items${of}`;
  }
  return `object with keys ${keys(value as object)}`;
}

/** What the model is told instead of a document too large to show. `path` holds all of it. */
export function jsonNotice(chars: number, path: string, doc: JsonDocument): string {
  const form = doc.lines ? 'JSON lines' : 'JSON';
  return `[${form} result of ${chars} characters, too large to show here. Nothing was cut: all of it is saved at ${path}\n`
    + `Outline: ${describeJson(doc.value)}.\n`
    + 'Query it with jq or a script, or read ranges of it with file_read (offset and limit).]';
}

/**
 * The output with a note after it (or `before` it), `separator` between. A picture keeps being a picture:
 * the note goes into its text, since anything written around the envelope leaves only unreadable text.
 */
export function addNote(output: string, note: string, { before = false, separator = '\n\n' } = {}): string {
  const join = (text: string) => (before ? `${note}${separator}${text}` : `${text}${separator}${note}`);
  if (!carriesPictures(output)) return join(output);
  const envelope = JSON.parse(output) as { type: string; text?: string; metadata?: string };
  const field = envelope.type === 'file_images' ? 'text' : 'metadata';
  return JSON.stringify({ ...envelope, [field]: envelope[field] ? join(envelope[field]!) : note });
}

/** The file a whole document was saved to, and what the model is told about it. */
export interface SavedJson {
  notice: string;
  path: string;
  bytes: number;
}

/**
 * Write `text` whole to a file in `dir` named after `name` and the content. Returns the path, or null when
 * it cannot be written.
 */
export function saveWhole(dir: string, name: string, text: string, extension: string): string | null {
  const hash = createHash('sha256').update(text).digest('hex').slice(0, 16);
  const file = path.join(dir, `${name.replace(/[^A-Za-z0-9._-]/g, '_')}-${hash}.${extension}`);
  try {
    fs.mkdirSync(dir, { recursive: true });
    try {
      // 'wx' refuses to write through a link already at this name.
      fs.writeFileSync(file, text, { flag: 'wx', encoding: 'utf-8' });
    } catch (err) {
      // The name holds the content's hash: a regular file of the right size there is this same text.
      const there = (err as NodeJS.ErrnoException).code === 'EEXIST' ? fs.lstatSync(file) : null;
      if (!there?.isFile() || there.size !== Buffer.byteLength(text)) return null;
    }
  } catch {
    return null;
  }
  return file;
}

/**
 * Save an output's JSON whole in `dir` and describe it. The document is put on several lines, so that
 * ranges of it can be read, and in a file of its own: short text around it (an exit code, a warning) is
 * quoted after the description. Returns null when the output holds no JSON or the file cannot be written:
 * the output then stays as it is.
 */
export function saveJson(dir: string, name: string, output: string): SavedJson | null {
  const doc = findJsonDocument(output);
  if (!doc) return null;
  const [start, end] = doc.span ?? [0, output.length];
  const around = `${output.slice(0, start).trim()}\n${output.slice(end).trim()}`.trim();
  const alone = !doc.lines && around.length <= QUOTED_AROUND_CHARS;
  const saved = alone ? indentJson(output.slice(start, end)) : output;
  const file = saveWhole(dir, name, saved, alone ? 'json' : 'txt');
  if (!file) return null;
  const notice = jsonNotice(output.length, file, doc) + (alone && around ? `\n${around}` : '');
  return { notice, path: file, bytes: Buffer.byteLength(saved) };
}
