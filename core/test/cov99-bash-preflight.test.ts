/**
 * Refusal classification only: bashPreflightBlock is pure, and none of these
 * command strings is ever handed to a shell.
 */
import { describe, it, mock, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { bashPreflightBlock, bashTool, maybeBuildShellImageOutput, _bashHooks } from '../src/tools/bash';

const context = { cwd: '/nonexistent-workspace' } as never;
const verdict = (command: unknown) => bashPreflightBlock(command, context);

describe('refusals raised before any permission prompt', () => {
  afterEach(() => mock.restoreAll());

  const refused: Array<[string, string, RegExp]> = [
    ['a self-kill', `kill -9 ${process.pid}`, /kill AMI itself/],
    ['an argv0 override', 'BASH_ARGV0=x true', /^Error: .*ARGV0/i],
    ['a BASHPID override', 'BASHPID=1 true', /^Error: .*BASHPID/i],
    ['a forced push to main', 'git push --force origin main', /^Error: /],
    ['a credential write', 'echo x >> ~/.ssh/authorized_keys', /^Error: /],
    ['a transcript rewrite', 'echo x > .ami/sessions/a.json', /^Error: /],
  ];
  for (const [label, command, expected] of refused) {
    it(`refuses ${label}`, () => assert.match(verdict(command)!, expected));
  }

  it('reports an exfiltration verdict from the detector', () => {
    mock.method(_bashHooks, 'detectDataExfiltration', () => ({ blocked: true, reason: 'sends a secret away' }));
    assert.match(verdict('true')!, /sends a secret away \(data exfiltration risk\)/);
  });

  it('passes ordinary and empty commands', () => {
    assert.equal(verdict('ls -la'), null);
    assert.equal(verdict('   '), null);
    assert.equal(verdict(7), null);
  });

  it('truncates a very long blocked command in the refusal', () => {
    const message = verdict(`rm -rf / ${'#'.repeat(400)}`)!;
    assert.match(message, /nuclear blocklist/);
    assert.match(message, /\.\.\.\n/);
  });

  it('always has an activity phrase', () => {
    assert.equal(bashTool.getActivityDescription!({}), 'Running command');
    assert.match(bashTool.getActivityDescription!({ command: 'ls' }), /ls/);
  });
});

describe('images printed by a command', () => {
  it('ignores output that is not a usable image', async () => {
    assert.equal(await maybeBuildShellImageOutput('plain text'), null);
    for (const empty of ['data:image/png;base64,  ', 'data:image/png;base64,=']) {
      assert.equal(await maybeBuildShellImageOutput(empty), null);
    }
  });
});
