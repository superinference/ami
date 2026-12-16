import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'http';

import {
  generateTitle,
  parseTitleJson,
  sanitizeTitle,
  isHumanAuthoredUserMessage,
  selectTitleSource,
  countHumanUserMessages,
  extractConversationText,
} from '../src/title-generator';
import type { ProviderConfig, Message } from '../src/types';

// ---------------------------------------------------------------------------
// SSE mock server — returns OpenAI-compatible streaming responses
// ---------------------------------------------------------------------------

type SSEHandler = (body: Record<string, unknown>) => string[];

function createSSEServer(handler: SSEHandler): Promise<{ server: http.Server; port: number }> {
  return new Promise((resolve) => {
    const server = http.createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) {
        chunks.push(chunk as Buffer);
      }
      const body = JSON.parse(Buffer.concat(chunks).toString());
      const sseLines = handler(body);

      res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
      });

      for (const line of sseLines) {
        res.write(line + '\n\n');
      }
      res.end();
    });

    server.listen(0, '127.0.0.1', () => {
      const addr = server.address() as { port: number };
      resolve({ server, port: addr.port });
    });
  });
}

function textResponseSSE(text: string): string[] {
  const words = text.split(' ');
  const lines: string[] = [
    'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant"},"index":0}]}',
  ];
  for (const word of words) {
    lines.push(`data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"content":"${word} "},"index":0}]}`);
  }
  lines.push(
    'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}',
    'data: [DONE]',
  );
  return lines;
}

function makeProvider(port: number, model = 'test-model'): ProviderConfig {
  return {
    baseUrl: `http://127.0.0.1:${port}/v1`,
    apiKey: 'test-key',
    model,
    maxTokens: 50,
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------
describe('generateTitle — basic streaming', () => {
  let server: http.Server;
  let port: number;

  before(async () => {
    const mock = await createSSEServer(() => textResponseSSE('My Session Title'));
    server = mock.server;
    port = mock.port;
  });

  after(() => { server.close(); });

  it('returns a title from streamed response', async () => {
    const title = await generateTitle('Hello how are you', makeProvider(port));
    // The SSE mock adds trailing space after each word, so result includes spaces
    assert.ok(title.includes('My'));
    assert.ok(title.includes('Session'));
    assert.ok(title.includes('Title'));
  });
});

describe('generateTitle — compaction model', () => {
  let server: http.Server;
  let port: number;
  let capturedModel: string | undefined;

  before(async () => {
    const mock = await createSSEServer((body) => {
      capturedModel = body.model as string;
      return textResponseSSE('Title');
    });
    server = mock.server;
    port = mock.port;
  });

  after(() => { server.close(); });

  it('uses compactionModel when provided', async () => {
    await generateTitle('test', makeProvider(port, 'primary-model'), 'compact-model');
    assert.equal(capturedModel, 'compact-model');
  });
});

describe('generateTitle — fallback on error', () => {
  let server: http.Server;
  let port: number;

  before(async () => {
    const mock = await createSSEServer(() => {
      // Return an error response that causes stream parsing to fail
      return ['data: {"error": "internal server error"}', 'data: [DONE]'];
    });
    server = mock.server;
    port = mock.port;
  });

  after(() => { server.close(); });

  it('falls back to user message on error/empty response', async () => {
    const title = await generateTitle('My original message here', makeProvider(port));
    // Should fall back to user message (first 50 chars)
    assert.ok(title.length > 0);
    assert.ok(title.length <= 50);
  });
});

describe('generateTitle — network failure fallback', () => {
  it('falls back to user message on network error', async () => {
    // Use port 1 which should refuse connection
    const provider = makeProvider(1, 'gpt-4o');
    const title = await generateTitle('Fallback message here', provider);
    assert.equal(title, 'Fallback message here');
  });

  it('truncates long fallback message to 50 chars', async () => {
    const provider = makeProvider(1, 'gpt-4o');
    const longMsg = 'X'.repeat(200);
    const title = await generateTitle(longMsg, provider);
    assert.equal(title.length, 50);
    // Truncation affordance: a cut appends a horizontal ellipsis (one char of the
    // 50-char budget reserved for it), so the title ends with '…' not a raw char.
    assert.equal(title, 'X'.repeat(49) + '…');
  });
});

describe('generateTitle — title cleanup logic', () => {
  // Test the cleanup regexes with a mock server returning specific content

  it('strips surrounding double quotes', async () => {
    const { server, port } = await createSSEServer(() =>
      textResponseSSE('"Quoted Title"'),
    );
    try {
      const title = await generateTitle('test', makeProvider(port));
      // The word-by-word SSE adds spaces; the title has no surrounding quotes
      assert.ok(!title.startsWith('"'));
      assert.ok(!title.endsWith('"'));
    } finally {
      server.close();
    }
  });

  it('strips thinking tags', async () => {
    // Send thinking tags as a single-word to avoid word splitting issues
    const { server, port } = await createSSEServer(() => {
      const lines: string[] = [
        'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant"},"index":0}]}',
        `data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"content":"<think>reasoning</think>CleanTitle"},"index":0}]}`,
        'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}',
        'data: [DONE]',
      ];
      return lines;
    });
    try {
      const title = await generateTitle('test', makeProvider(port));
      assert.ok(!title.includes('<think>'));
      assert.ok(!title.includes('reasoning'));
      assert.ok(title.includes('CleanTitle'));
    } finally {
      server.close();
    }
  });

  it('flattens a multi-line / markdown title to one clean line', async () => {
    // A model that returns markdown + newlines must not corrupt the separator bar.
    const { server, port } = await createSSEServer(() => {
      const lines: string[] = [
        'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant"},"index":0}]}',
        `data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"content":"# Heading\\n\\n- item one\\nmore"},"index":0}]}`,
        'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}',
        'data: [DONE]',
      ];
      return lines;
    });
    try {
      const title = await generateTitle('test', makeProvider(port));
      assert.ok(!title.includes('\n'), 'no newlines in title');
      assert.ok(!title.startsWith('#'), 'heading marker stripped');
      assert.ok(!title.includes('- '), 'list marker stripped');
      assert.equal(title, 'Heading item one more');
    } finally {
      server.close();
    }
  });

  it('truncates to 50 chars', async () => {
    const longText = 'A'.repeat(80);
    const { server, port } = await createSSEServer(() => {
      const lines: string[] = [
        'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"role":"assistant"},"index":0}]}',
        `data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{"content":"${longText}"},"index":0}]}`,
        'data: {"id":"chatcmpl-test","object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop","index":0}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}',
        'data: [DONE]',
      ];
      return lines;
    });
    try {
      const title = await generateTitle('test', makeProvider(port));
      assert.ok(title.length <= 50);
    } finally {
      server.close();
    }
  });
});

describe('sanitizeTitle — single-line markdown-free flattening', () => {
  it('collapses newlines and tabs to single spaces', () => {
    assert.equal(sanitizeTitle('line one\n\nline\ttwo\n  three'), 'line one line two three');
  });
  it('strips ATX heading markers', () => {
    assert.equal(sanitizeTitle('### My Heading'), 'My Heading');
  });
  it('strips fenced and inline code markers', () => {
    assert.equal(sanitizeTitle('```js\nconst x = `y`\n```'), 'const x = y');
  });
  it('strips blockquote markers', () => {
    assert.equal(sanitizeTitle('> quoted text'), 'quoted text');
  });
  it('strips unordered and ordered list markers', () => {
    assert.equal(sanitizeTitle('- first\n2. second\n* third'), 'first second third');
  });
  it('unwraps bold and italic emphasis', () => {
    assert.equal(sanitizeTitle('**bold** and _italic_ and ***both***'), 'bold and italic and both');
  });
  it('leaves a plain single-line title unchanged', () => {
    assert.equal(sanitizeTitle('Just a normal title'), 'Just a normal title');
  });
  it('returns empty string for whitespace-only input', () => {
    assert.equal(sanitizeTitle('   \n\t  '), '');
  });
});

// ---------------------------------------------------------------------------
// Title-source selection — skips meta/synthetic/tool/non-human messages
// (parity: the reference's initReplBridge backward scan + isSyntheticMessage filter)
// ---------------------------------------------------------------------------

describe('isHumanAuthoredUserMessage', () => {
  it('accepts a plain string user message', () => {
    assert.equal(isHumanAuthoredUserMessage({ role: 'user', content: 'hello' }), true);
  });
  it('accepts a multimodal user message with a text block', () => {
    assert.equal(
      isHumanAuthoredUserMessage({ role: 'user', content: [{ type: 'text', text: 'hi there' }] }),
      true,
    );
  });
  it('rejects an isMeta (engine-injected nudge) user message', () => {
    assert.equal(isHumanAuthoredUserMessage({ role: 'user', content: 'nudge', isMeta: true }), false);
  });
  it('rejects a transcript-only synthetic user message', () => {
    assert.equal(
      isHumanAuthoredUserMessage({ role: 'user', content: 'synthetic', isVisibleInTranscriptOnly: true }),
      false,
    );
  });
  it('rejects a non-human origin (task-notification/channel) user message', () => {
    assert.equal(
      isHumanAuthoredUserMessage({ role: 'user', content: 'notif', origin: { kind: 'task-notification' } }),
      false,
    );
    assert.equal(
      isHumanAuthoredUserMessage({ role: 'user', content: 'push', origin: { kind: 'channel', source: 'slack' } }),
      false,
    );
  });
  it('accepts an explicit human-origin user message', () => {
    assert.equal(
      isHumanAuthoredUserMessage({ role: 'user', content: 'from me', origin: { kind: 'user' } }),
      true,
    );
  });
  it('rejects an empty/whitespace-only user message', () => {
    assert.equal(isHumanAuthoredUserMessage({ role: 'user', content: '   ' }), false);
  });
  it('rejects assistant, tool and system messages', () => {
    assert.equal(isHumanAuthoredUserMessage({ role: 'assistant', content: 'a' }), false);
    assert.equal(isHumanAuthoredUserMessage({ role: 'tool', tool_call_id: 't', content: 'r' }), false);
    assert.equal(isHumanAuthoredUserMessage({ role: 'system', content: 's' }), false);
  });
});

describe('selectTitleSource', () => {
  it('returns the most recent human-authored user message (backward scan)', () => {
    const msgs: Message[] = [
      { role: 'user', content: 'first prompt' },
      { role: 'assistant', content: 'answer' },
      { role: 'user', content: 'second prompt' },
    ];
    assert.equal(selectTitleSource(msgs), 'second prompt');
  });
  it('skips trailing meta/synthetic/non-human messages', () => {
    const msgs: Message[] = [
      { role: 'user', content: 'real question' },
      { role: 'assistant', content: 'reply' },
      { role: 'user', content: 'injected nudge', isMeta: true },
      { role: 'user', content: 'task note', origin: { kind: 'task-notification' } },
      { role: 'tool', tool_call_id: 'x', content: 'tool output' },
    ];
    assert.equal(selectTitleSource(msgs), 'real question');
  });
  it('extracts text from a multimodal message', () => {
    const msgs: Message[] = [
      { role: 'user', content: [{ type: 'image', image: 'data' } as never, { type: 'text', text: 'describe this' }] },
    ];
    assert.equal(selectTitleSource(msgs), 'describe this');
  });
  it('returns undefined when no human-authored user message exists', () => {
    const msgs: Message[] = [
      { role: 'assistant', content: 'hi' },
      { role: 'user', content: 'nudge', isMeta: true },
    ];
    assert.equal(selectTitleSource(msgs), undefined);
  });
});

describe('countHumanUserMessages', () => {
  it('counts only human-authored user messages', () => {
    const msgs: Message[] = [
      { role: 'user', content: 'one' },
      { role: 'assistant', content: 'a' },
      { role: 'user', content: 'meta', isMeta: true },
      { role: 'user', content: 'two' },
      { role: 'user', content: 'notif', origin: { kind: 'task-notification' } },
      { role: 'user', content: 'three' },
    ];
    assert.equal(countHumanUserMessages(msgs), 3);
  });
  it('returns 0 for an empty transcript', () => {
    assert.equal(countHumanUserMessages([]), 0);
  });
});

describe('extractConversationText', () => {
  it('flattens human user + assistant messages with role prefixes, in order', () => {
    const msgs: Message[] = [
      { role: 'user', content: 'fix the bug' },
      { role: 'assistant', content: 'found it in parser.ts' },
      { role: 'user', content: 'now add a test' },
    ];
    assert.equal(
      extractConversationText(msgs),
      'User: fix the bug\nAssistant: found it in parser.ts\nUser: now add a test',
    );
  });
  it('excludes meta/synthetic/non-human user messages and tool messages', () => {
    const msgs: Message[] = [
      { role: 'user', content: 'real', },
      { role: 'user', content: 'nudge', isMeta: true },
      { role: 'tool', tool_call_id: 't', content: 'output' },
      { role: 'assistant', content: 'done' },
      { role: 'user', content: 'notif', origin: { kind: 'coordinator' } },
    ];
    assert.equal(extractConversationText(msgs), 'User: real\nAssistant: done');
  });
  it('skips empty assistant messages (null content)', () => {
    const msgs: Message[] = [
      { role: 'user', content: 'q' },
      { role: 'assistant', content: null },
    ];
    assert.equal(extractConversationText(msgs), 'User: q');
  });
});

describe('generateTitle never shows raw JSON as the title', () => {
  const reply = (raw: string) => async function* () {
    yield { type: 'content_delta', text: raw };
    yield { type: 'done' };
  } as unknown as typeof import('../src/provider').streamChatCompletion;
  const provider = { baseUrl: 'http://x', apiKey: 'k', model: 'm' } as never;
  const title = (raw: string, source = 'hello there') => generateTitle(source, provider, undefined, reply(raw));

  it('salvages the field of a reply cut off mid-string', async () => {
    assert.equal(await title('{"title": "Greeting the user'), 'Greeting the user');
    assert.equal(await title('```json\n{"title": "Add release build'), 'Add release build');
    assert.equal(await title('{"title":"Fix CI \\"flaky\\" job'), 'Fix CI "flaky" job');
  });

  it('falls back to the prompt when nothing can be salvaged', async () => {
    for (const raw of ['{"title":', '{"title": "', '{', '{"other": "x"}', '```json\n{']) {
      const t = await title(raw, 'Set up the release pipeline');
      assert.doesNotMatch(t, /[{}]|"title"/, `${JSON.stringify(raw)} → ${JSON.stringify(t)}`);
      assert.match(t, /release pipeline/i);
    }
  });

  it('a complete reply and plain prose still work', async () => {
    assert.equal(await title('{"title": "Add pgModeler release build workflow"}'), 'Add pgModeler release build workflow');
    assert.equal(await title('Debug failing CI tests'), 'Debug failing CI tests');
  });
});

describe('parseTitleJson / parseBranchJson read a truncated reply', () => {
  it('reads the field up to the cut', () => {
    assert.equal(parseTitleJson('{"title": "Greeting the'), 'Greeting the');
    assert.equal(parseTitleJson('{"title": ""'), undefined);
    assert.equal(parseTitleJson('{"title":'), undefined);
    assert.equal(parseTitleJson('no json here'), undefined);
  });
});
