import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  asyncRewakeDeliveryMessage, tryParseHookJson, parseElicitationResult, substituteHookArguments, sortMatchersByPriority,
} from '../src/hooks-async-rewake-delivery-message.ts';
import { isHookEqual } from '../src/hooks-command-hook-config.ts';
import { createPromptLineScanner, hookInputContent } from '../src/hooks-create-prompt-line-scanner.ts';
import { EventConcurrencyLimiter } from '../src/hooks-event-concurrency-limiter.ts';

test('rewake/json helpers tolerate non-string input', () => {
  assert.equal(asyncRewakeDeliveryMessage(undefined as unknown as string), undefined);
  assert.equal(tryParseHookJson(5 as unknown as string), undefined);
});

test('parseElicitationResult: JSON blockingError is surfaced', () => {
  assert.deepEqual(parseElicitationResult('{"blockingError":"no"}'), { blockingError: 'no' });
});

test('substituteHookArguments: missing positional tokens become empty', () => {
  assert.equal(substituteHookArguments('a $ARGUMENTS[3] b $5 c', 'x y'), 'a  b  c');
});

test('sortMatchersByPriority: unknown sources and unsourced matchers sort last', () => {
  const out = sortMatchersByPriority(['z', 'b', 'a'], { a: ['mystery'], b: ['config'] } as never);
  assert.deepEqual(out, ['b', 'a', 'z']);
});

test('isHookEqual: prompt, http and unknown types', () => {
  assert.equal(isHookEqual({ type: 'prompt', prompt: 'p' } as never, { type: 'prompt', prompt: 'p' } as never), true);
  assert.equal(isHookEqual({ type: 'http', url: 'u', if: 'x' } as never, { type: 'http', url: 'u' } as never), false);
  assert.equal(isHookEqual({ type: 'weird' } as never, { type: 'weird' } as never), false);
});

test('prompt line scanner: blank lines skipped; stripProcessed removes handled lines', () => {
  const seen: string[] = [];
  const s = createPromptLineScanner((r) => seen.push(r.prompt));
  const line = JSON.stringify({ prompt: 'p1', message: 'm', options: [{ key: 'k', label: 'l' }] });
  s.feed(`\n   \n${line}\nother\n`);
  assert.deepEqual(seen, ['p1']);
  assert.equal(s.stripProcessed(`${line}\nother`), 'other');
});

test('hookInputContent: falls back to joined string values', () => {
  assert.equal(hookInputContent({ a: 'x', b: 2, c: 'y' }), 'x y');
});

test('EventConcurrencyLimiter: release without acquire is a no-op', () => {
  const l = new EventConcurrencyLimiter(1);
  l.release('e');
  assert.equal(l.getActive('e'), 0);
});

import { stopHookDisplayFromConfig, firstHookJsonLine } from '../src/hooks-with-frontmatter-hook-plugin-root.ts';
import { resolvePluginId, formatHookDenyReason } from '../src/hooks-validate-hook-decision-output.ts';

test('stopHookDisplayFromConfig: prompt and agent hooks show their prompt', () => {
  assert.ok('promptText' in (stopHookDisplayFromConfig({ type: 'prompt', prompt: 'p' } as never) ?? {}));
  assert.ok('promptText' in (stopHookDisplayFromConfig({ type: 'agent', prompt: 'p' } as never) ?? {}));
});

test('firstHookJsonLine skips non-object JSON lines', () => {
  assert.deepEqual(firstHookJsonLine('{bad\n[1]\n{"ok":1}'), { ok: 1 });
  assert.equal(firstHookJsonLine('null\n{"async":true}'), undefined);
});

test('resolvePluginId: a root whose name sanitizes to nothing has no id', () => {
  assert.equal(resolvePluginId('/tmp/!!!'), undefined);
});

test('formatHookDenyReason: PostToolUse default wording', () => {
  assert.equal(formatHookDenyReason('PostToolUse'), 'PostToolUse hook blocked the result');
});
