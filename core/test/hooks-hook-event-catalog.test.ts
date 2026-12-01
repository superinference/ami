/**
 * Direct coverage of hooks-hook-event-catalog.ts (split from hooks.ts).
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  eventSupportsMatcher,
  getHookEventMetadata,
  matchesHookIf,
  normalizeMapKeyedHooks,
  parseFrontmatterHooks,
  resolveHookShell,
  translateHookMatcher,
  validateHookCommand,
} from '../src/hooks-hook-event-catalog';

describe('hooks-hook-event-catalog', () => {
  it('getHookEventMetadata documents preToolUse with exit-code semantics', () => {
    const meta = getHookEventMetadata('preToolUse', { toolNames: ['bash', 'grep'] });
    assert.ok(meta);
    assert.equal(meta!.summary, 'Before tool execution');
    assert.ok(meta!.description.includes('Exit code 2'));
    assert.deepEqual(meta!.matcherValues, ['bash', 'grep']);
  });

  it('eventSupportsMatcher reflects per-event matcher fields', () => {
    assert.equal(eventSupportsMatcher('sessionEnd'), true);
    assert.equal(eventSupportsMatcher('error'), false);
    assert.equal(eventSupportsMatcher('preToolUse'), true);
  });

  it('translateHookMatcher maps reference tool aliases', () => {
    assert.equal(translateHookMatcher('Bash|Edit'), 'bash|file_edit');
  });

  it('normalizeMapKeyedHooks flattens map-keyed hooks.json', () => {
    const out = normalizeMapKeyedHooks({
      PreToolUse: [{ matcher: 'Bash', hooks: [{ type: 'command', command: 'echo ok' }] }],
    });
    assert.equal(out.length, 1);
    assert.equal(out[0]!.event, 'preToolUse');
    assert.equal(out[0]!.matcher, 'bash');
  });

  it('parseFrontmatterHooks accepts flat JSON-string authoring', () => {
    const raw = JSON.stringify([
      { event: 'stop', hook: { type: 'command', command: 'true' } },
    ]);
    const out = parseFrontmatterHooks(raw);
    assert.equal(out.length, 1);
    assert.equal(out[0]!.event, 'stop');
  });

  it('validateHookCommand rejects blocked patterns and device writes', () => {
    assert.equal(validateHookCommand('echo hi').valid, true);
    assert.equal(validateHookCommand('rm -rf /tmp').valid, false);
    assert.equal(validateHookCommand('dd if=/dev/zero of=/dev/sda').valid, false);
  });

  it('resolveHookShell honors pwsh for powershell hooks', () => {
    const desc = resolveHookShell('Get-ChildItem', 'powershell');
    assert.equal(desc.file, 'pwsh');
    assert.deepEqual(desc.args.slice(0, 3), ['-NoProfile', '-NonInteractive', '-Command']);
  });

  it('matchesHookIf supports Tool(inner) matcher syntax', () => {
    assert.equal(matchesHookIf('Bash(git *)', 'bash', { command: 'git status' }), true);
    assert.equal(matchesHookIf('bash', 'grep', {}), false);
  });
});
