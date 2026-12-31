import { describe, it } from 'node:test';
import { execFileSync } from 'node:child_process';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spillToolTextWithMeta } from '../src/tools/spill-output';
import { withHttp1 } from '../src/provider-resolve-model';
import { AnalyticsTracker, toOtlpLogsPayload } from '../src/analytics';

describe('inputs passed through when there is nothing to do with them', () => {
  it('shows JSON whole when there is nowhere to save it', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-nowhere-'));
    const blocked = path.join(dir, 'a-file');
    fs.writeFileSync(blocked, '');
    const before = process.env.SUPERINFERENCE_DATA_DIR;
    process.env.SUPERINFERENCE_DATA_DIR = blocked;
    try {
      const text = JSON.stringify({ zeta: 'z'.repeat(500) });
      // No prefix and no directory of its own: the defaults, which must not change the outcome.
      assert.deepEqual(spillToolTextWithMeta('', '', text, 100), { text });
    } finally {
      if (before === undefined) delete process.env.SUPERINFERENCE_DATA_DIR;
      else process.env.SUPERINFERENCE_DATA_DIR = before;
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('leaves a request that brings its own connection, or no options, to the fetch it wraps', async () => {
    const seen: unknown[] = [];
    const wrapped = withHttp1((async (_input: unknown, init?: unknown) => { seen.push(init); return new Response(); }) as typeof fetch);
    const own = { dispatcher: { zeta: true } };
    await wrapped('http://zeta.invalid', own as never);
    assert.equal(seen[0], own);
    await wrapped('http://zeta.invalid');
    assert.ok((seen[1] as { dispatcher?: unknown }).dispatcher, 'a request without options gets an HTTP/1.1 connection');
  });

  it('sends a telemetry value that has no JSON form as empty text', () => {
    const payload = JSON.stringify(toOtlpLogsPayload({ sessionId: 's', events: [{ type: 'zeta', timestamp: 1, data: { gone: undefined } }] } as never, {}, {}));
    assert.match(payload, /"key":"gone","value":\{"stringValue":""\}/);
  });

  it('asks git for the email of the working directory when told to include it', () => {
    const repo = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-git-email-'));
    const cwd = process.cwd();
    try {
      execFileSync('git', ['init', '-q', repo]);
      execFileSync('git', ['-C', repo, 'config', 'user.email', 'zeta@example.invalid']);
      process.chdir(repo);
      const env = { AMI_OTEL_INCLUDE_GIT_USER: '1' } as NodeJS.ProcessEnv;
      const tracker = new AnalyticsTracker(undefined, { otlpEndpoint: 'http://127.0.0.1:1', env });
      const attrs = (tracker as unknown as { _otlpResourceAttrs: Record<string, string> })._otlpResourceAttrs;
      assert.ok(attrs['user.git_email']);
      assert.doesNotMatch(attrs['user.git_email']!, /zeta@/, 'only a hash is exported');
    } finally {
      process.chdir(cwd);
      fs.rmSync(repo, { recursive: true, force: true });
    }
  });
});
