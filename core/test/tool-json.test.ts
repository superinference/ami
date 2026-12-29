/** A tool's JSON is never cut: what counts as JSON, how it is saved, and every place that shortens output. */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { addNote, carriesPictures, cutText, describeJson, findJsonDocument, indentJson, mustStayWhole, saveJson, saveWhole } from '../src/tool-json';
import { spillToolTextWithMeta } from '../src/tools/spill-output';
import { truncateBashText } from '../src/tools/bash';
import { boundMcpResponse } from '../src/mcp/client';
import { compactTestLog } from '../src/tools/test-log';
import { redactCredentials } from '../src/credential-guard';
import { sanitizeToolOutput } from '../src/tools/bash-security-detect-eval-like-builtins';
import { buildFileImagesOutput, parseFileImagesOutput, parseImageToolOutput, parseImageToolMetadata } from '../src/tools/file-read';
import { capOutput } from '../src/tools/task-tracker-emit-task-updated';
import { capSkillOutput } from '../src/tools/skill-resolve-skill-target';
import { capExitWorktreeResult } from '../src/tools/exit-worktree';
import { planModeTool, PLAN_MAX_RESULT_CHARS } from '../src/tools/plan-mode';
import { webFetchTool } from '../src/tools/web-fetch';
import { SessionManager } from '../src/session';
import { asSessionId } from '../src/types';
import { applyRehydratedBlob } from '../src/session-unescape-json-string';
import { taskOutputTool } from '../src/tools/task-output';
import type { ToolContext } from '../src/types';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'tool-json-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const dir = (name: string) => path.join(root, name);

const document = JSON.stringify({ items: Array.from({ length: 400 }, (_, i) => ({ id: i, text: 'a "quoted" {brace} \\ [bracket]' })), total: 400 });
const png = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==';
const image = { type: 'image' as const, source: { type: 'base64' as const, media_type: 'image/png' as const, data: png } };

describe('finding the JSON in an output', () => {
  it('reads a whole document, one value per line, and a document with notes around it', () => {
    assert.equal(findJsonDocument(`  ${document}\n`)?.whole, true);
    const lines = findJsonDocument('{"a":1}\n\n{"a":2}\n');
    assert.deepEqual([lines?.lines, lines?.value], [true, [{ a: 1 }, { a: 2 }]]);
    const noted = `${document}\nExit code: 1`;
    const found = findJsonDocument(noted);
    assert.equal(found?.whole, false);
    assert.equal(noted.slice(...found!.span!), document);
    assert.ok(findJsonDocument(`Headers follow\n${document}`), 'notes before it');
  });

  it('counts a large document inside a longer text, and not a small one', () => {
    const filler = 'log line\n'.repeat(10_000);
    assert.ok(findJsonDocument(`${filler}${JSON.stringify({ rows: 'x'.repeat(20_000) })}\n${filler}`));
    assert.equal(findJsonDocument(`${filler}{"small":true}\n`), null);
  });

  it('finds a large document however many bracketed log lines come before it', () => {
    const big = JSON.stringify({ rows: 'x'.repeat(20_000) });
    const logged = `${'[12:00] step done\n'.repeat(500)}${big}\nExit code: 0`;
    assert.equal(logged.slice(...findJsonDocument(logged)!.span!), big);
    const unclosed = `${'{ opened\n'.repeat(30)}${big}`;
    assert.equal(unclosed.slice(...findJsonDocument(unclosed)!.span!), big);
  });

  it('stops searching a huge text that keeps opening brackets it never closes', () => {
    const text = `${'{ opened\n'.repeat(10)}${'words\n'.repeat(500_000)}${JSON.stringify({ rows: 'x'.repeat(20_000) })}`;
    assert.equal(findJsonDocument(text), null);
  });

  it('takes a text with a bare value on a line as text around a document, not as JSON lines', () => {
    assert.equal(findJsonDocument('{"a":1}\n5')?.lines, false);
  });

  it('takes text for text', () => {
    for (const text of ['', 'plain', '42', '"a string"', '{not json}', '[1] first item\n[2] second', '{"open": 1', `{"a":1}\n${'words '.repeat(20)}{`]) {
      assert.equal(findJsonDocument(text), null, JSON.stringify(text));
    }
  });
});

describe('keeping output whole', () => {
  it('knows pictures and documents', () => {
    const one = JSON.stringify(image);
    const many = buildFileImagesOutput('mcp', 'two', [image]);
    assert.deepEqual([carriesPictures(one), carriesPictures(many), carriesPictures(document)], [true, true, false]);
    assert.deepEqual([mustStayWhole(one), mustStayWhole(document), mustStayWhole('text')], [true, true, false]);
  });

  it('cuts text and leaves a document alone', () => {
    assert.equal(cutText('abcdef', 3, '…'), 'abc…');
    assert.equal(cutText('abc', 3, '…'), 'abc');
    assert.equal(cutText(document, 100, '…'), document);
    assert.equal(truncateBashText(document, 100), document);
    assert.notEqual(truncateBashText('x'.repeat(500), 100).length, 500);
    assert.deepEqual(boundMcpResponse(document, 100), { content: document, truncated: false, originalBytes: Buffer.byteLength(document) });
    assert.equal(boundMcpResponse('x'.repeat(500), 100).truncated, true);
  });

  it('adds a note inside a picture envelope, and around anything else', () => {
    assert.equal(addNote('out', 'note'), 'out\n\nnote');
    assert.equal(addNote('out', 'note', { before: true, separator: '\n' }), 'note\nout');
    const many = addNote(buildFileImagesOutput('mcp', 'two', [image]), 'careful');
    assert.equal(parseFileImagesOutput(many)?.text, 'two\n\ncareful');
    assert.equal(parseFileImagesOutput(addNote(buildFileImagesOutput('mcp', '', [image]), 'careful'))?.text, 'careful');
    const one = addNote(JSON.stringify(image), 'careful', { before: true });
    assert.ok(parseImageToolOutput(one), 'still a picture');
    assert.equal(parseImageToolMetadata(one), 'careful');
    assert.equal(parseImageToolMetadata(addNote(one, 'again')), 'careful\n\nagain');
  });
});

describe('saving a document', () => {
  it('writes it on several lines with every value unchanged', () => {
    const exact = '{"big":12345678901234567890,"tiny":1.000,"text":"a, b: {c}\\" [d]","none":null,"list":[ ],"o":{}}';
    const pretty = indentJson(exact);
    assert.ok(pretty.split('\n').length > 6);
    for (const token of ['12345678901234567890', '1.000', '"a, b: {c}\\" [d]"', 'null']) assert.ok(pretty.includes(token), token);
    assert.deepEqual(JSON.parse(pretty), JSON.parse(exact));
  });

  it('describes the top level and none of the data', () => {
    assert.equal(describeJson([{ id: 1, name: 'secret' }, {}]), 'array of 2 items; the first has keys id (number), name (string)');
    assert.equal(describeJson([1, 2]), 'array of 2 items');
    assert.equal(describeJson([]), 'array of 0 items');
    assert.equal(describeJson([[1]]), 'array of 1 items');
    assert.equal(describeJson({ on: true }), 'object with keys on (boolean)');
    assert.equal(describeJson({ a: [], b: null, c: { d: 1 } }), 'object with keys a (array of 0), b (null), c (object)');
    const wide = Object.fromEntries(Array.from({ length: 25 }, (_, i) => [`k${i}`, i]));
    assert.match(describeJson(wide), /k19 \(number\), and 5 more$/);
  });

  it('saves the document alone, quoting the short text around it', () => {
    const saved = saveJson(dir('alone'), 'bash', `${document}\nExit code: 1`)!;
    assert.ok(saved.path.endsWith('.json'));
    assert.deepEqual(JSON.parse(fs.readFileSync(saved.path, 'utf8')), JSON.parse(document));
    assert.match(saved.notice, /Nothing was cut: all of it is saved at .*\.json\nOutline: object with keys items \(array of 400\), total \(number\)\./);
    assert.ok(saved.notice.endsWith('\nExit code: 1'));
    assert.ok(!saved.notice.includes('quoted'), 'none of the data');
  });

  it('saves the whole output when the text around the document is long, or when it is one value per line', () => {
    const long = `${document}\n${'after\n'.repeat(1_000)}`;
    const around = saveJson(dir('around'), 'bash', long)!;
    assert.equal(fs.readFileSync(around.path, 'utf8'), long);
    const lines = saveJson(dir('lines'), 'log', '{"a":1}\n{"a":2}')!;
    assert.ok(lines.path.endsWith('.txt') && lines.notice.startsWith('[JSON lines result'));
    assert.equal(fs.readFileSync(lines.path, 'utf8'), '{"a":1}\n{"a":2}');
    assert.equal(saveJson(dir('text'), 'bash', 'no document'), null);
  });

  it('gives no path when the directory cannot be written', { skip: process.getuid?.() === 0 || process.platform === 'win32' }, () => {
    const closed = dir('closed');
    fs.mkdirSync(closed, { mode: 0o500 });
    assert.equal(saveWhole(closed, 'x', 'text', 'txt'), null);
  });

  it('reuses its own file, and never writes through what else is at the name', () => {
    const first = saveWhole(dir('reuse'), 'x', 'same', 'txt')!;
    assert.equal(saveWhole(dir('reuse'), 'x', 'same', 'txt'), first);
    const target = path.join(root, 'target');
    fs.writeFileSync(target, 'mine');
    fs.rmSync(first);
    fs.symlinkSync(target, first);
    assert.equal(saveWhole(dir('reuse'), 'x', 'same', 'txt'), null);
    assert.equal(fs.readFileSync(target, 'utf8'), 'mine');
    assert.equal(saveWhole(path.join(target, 'below-a-file'), 'x', 'same', 'txt'), null);
    assert.equal(saveJson(path.join(target, 'below-a-file'), 'x', document), null);
    fs.rmSync(first);
    fs.writeFileSync(first, 'another size');
    assert.equal(saveWhole(dir('reuse'), 'x', 'same', 'txt'), null);
  });
});

describe('the shared spill', () => {
  it('saves a large document whole and returns a reference, with where and how big', () => {
    const result = spillToolTextWithMeta(dir('project'), 'mcp', document, 500);
    assert.ok(result.outputFilePath?.endsWith('.json'));
    assert.match(result.text, /too large to show here\. Nothing was cut/);
    assert.deepEqual(JSON.parse(fs.readFileSync(result.outputFilePath!, 'utf8')), JSON.parse(document));
  });

  it('passes a picture through', () => {
    const many = buildFileImagesOutput('mcp', 'x'.repeat(100), [image]);
    assert.deepEqual(spillToolTextWithMeta(dir('project'), 'mcp', many, 10), { text: many });
  });
});

describe('test logs', () => {
  const events = (n: number) => Array.from({ length: n }, (_, i) => JSON.stringify({ Action: 'pass', Package: 'p', Test: `T${i}`, Elapsed: 0 })).join('\n')
    + `\n${JSON.stringify({ Action: 'fail', Package: 'p', Test: 'TBroken', Elapsed: 1 })}`;

  it('names the saved file of a JSON event log it summarizes', () => {
    const log = events(300);
    const summary = compactTestLog(log, dir('logs'));
    assert.ok(summary.includes('TBroken') && !summary.includes('"T7"'), 'the passing events are not repeated');
    const saved = summary.match(/The whole JSON test log is saved at (.+)$/)![1]!;
    assert.equal(fs.readFileSync(saved, 'utf8'), log);
  });

  it('leaves the log whole when it cannot be saved', () => {
    const file = path.join(root, 'a-file');
    fs.writeFileSync(file, '');
    const log = events(300);
    assert.equal(compactTestLog(log, path.join(file, 'below')), log);
  });

  it('leaves a JSON report that is not an event log as it is', () => {
    const report = JSON.stringify({ results: Array.from({ length: 400 }, (_, i) => ({ name: `case ${i}`, status: 'failed' })) });
    assert.equal(compactTestLog(report, dir('logs')), report);
  });
});

describe('redaction', () => {
  const secrets = ['x-api-key: abcdef123456', 'Authorization: Bearer abcdefghijklmnop123456', 'password=hunter2hunter2', 'api_key="abcdef123456789"', 'token: ghp_abcdefghijklmnopqrstuvwxyz0123456789'];

  it('never leaves a JSON document unreadable', () => {
    for (const secret of secrets) {
      for (const value of [secret, `${secret}\n`, `see ${secret}"`, `{"n":"${secret}"}`, JSON.stringify({ deep: JSON.stringify({ n: secret }) })]) {
        const json = JSON.stringify({ a: value, b: [value], c: 1 });
        for (const redact of [redactCredentials, sanitizeToolOutput]) {
          assert.doesNotThrow(() => JSON.parse(redact(json)), `${redact.name}: ${json} became ${redact(json)}`);
        }
      }
    }
  });
});

const large = JSON.stringify({ rows: 'r'.repeat(200_000) });

describe('every tool that caps its own result', () => {
  for (const [name, cap] of [['task_tracker', capOutput], ['skill', capSkillOutput], ['exit_worktree', capExitWorktreeResult]] as const) {
    it(`${name} returns a document whole and still caps text`, () => {
      assert.equal(cap(large), large);
      assert.ok(cap('x'.repeat(200_000)).length < 200_000);
    });
  }

  it('task_output returns a document a task printed whole', async () => {
    const context = {
      cwd: root, abortSignal: new AbortController().signal,
      processManager: { getOutput: () => ({ status: 'completed', exitCode: 0, elapsedMs: 10, output: large }) },
    } as unknown as ToolContext;
    const result = await taskOutputTool.execute!({ task_id: 'd' }, context);
    assert.ok(result.output.includes(large));
  });

  it('plan_mode returns a plan that is a document whole', async () => {
    const cwd = dir('plan');
    fs.mkdirSync(cwd, { recursive: true });
    const context = { cwd, abortSignal: new AbortController().signal } as unknown as ToolContext;
    const plan = JSON.stringify({ steps: 'p'.repeat(PLAN_MAX_RESULT_CHARS + 500) });
    await planModeTool.execute!({ action: 'enter' }, context);
    const result = await planModeTool.execute!({ action: 'exit', plan }, context);
    assert.ok(result.output.includes(plan));
  });

  let page = 0;
  // A URL each, so a response is never answered from the fetch cache.
  const fetched = (body: string, extra: Record<string, unknown>, input: Record<string, unknown> = {}) => webFetchTool.execute!(
    { url: `https://93.184.215.14/data-${++page}`, ...input },
    {
      cwd: dir('fetch'), abortSignal: new AbortController().signal,
      _webFetchHttpGet: async (url: string) => ({ statusCode: 200, headers: {}, finalUrl: url, body, contentType: 'application/json', ...extra }),
    } as unknown as ToolContext,
  );

  it('web_fetch saves a large JSON response whole and does not page it by offset', async () => {
    for (const input of [{}, { offset: 50 }]) {
      const result = await fetched(large, {}, input);
      const saved = result.output.match(/all of it is saved at (.+)$/m)![1]!;
      assert.deepEqual(JSON.parse(fs.readFileSync(saved, 'utf8')), JSON.parse(large));
      assert.ok(!result.output.includes('characters unread'));
    }
  });

  it('web_fetch refuses a JSON response it did not read to the end', async () => {
    for (const [body, extra] of [['{"rows":"rrr', {}], ['{"rows":"rrr', { contentType: 'text/plain' }]] as const) {
      const result = await fetched(body, { truncated: true, ...extra });
      assert.equal(result.isError, true);
      assert.match(result.output, /JSON response is larger than .* and is not returned in part/);
    }
    const text = await fetched('[1] a plain note', { truncated: true, contentType: 'text/plain' });
    assert.ok(!text.isError && text.output.includes('Download stopped'));
  });
});

describe('saved sessions', () => {
  const call = { id: 'c1', type: 'function' as const, function: { name: 'bash', arguments: '{}' } };
  const messages = [{ role: 'assistant' as const, content: null, tool_calls: [call] }, { role: 'tool' as const, tool_call_id: 'c1', content: large }];

  it('keeps a document whole when it cannot be offloaded', () => {
    const sessions = dir('sessions');
    fs.mkdirSync(sessions, { recursive: true });
    fs.writeFileSync(path.join(sessions, 'blobs'), 'in the way');
    const manager = new SessionManager(dir('project'), sessions);
    const now = new Date().toISOString();
    manager.save({ id: asSessionId('json-session'), messages: [...messages], createdAt: now, updatedAt: now, provider: { model: 'zeta', baseUrl: 'http://localhost' } });
    assert.equal(manager.load('json-session')!.messages.find(m => m.role === 'tool')!.content, large);
  });

  it('never restores part of a document when its saved copy is gone', () => {
    const stored = { __siSessionBlob: 'missing', preview: large.slice(0, 100), length: large.length };
    assert.equal(applyRehydratedBlob(messages[1]!, stored, null).content, `[JSON result of ${large.length} characters; its saved copy is unavailable]`);
    assert.equal(applyRehydratedBlob(messages[1]!, { ...stored, preview: 'plain text' }, null).content, 'plain text\n... (truncated; blob unavailable)');
    assert.equal(applyRehydratedBlob(messages[1]!, stored, large).content, large);
  });
});
