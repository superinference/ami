import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  detectDeploymentEnvironment, ProcessMetricsSampler, getCiContext, isCI, getOrCreateUserId, getUserBucket,
  bucketHttpStatus, deriveHttpStatusFields, normalizeModelForAnalytics, getLanguageForAnalytics, NUM_USER_BUCKETS,
} from '../src/analytics-detect-deployment-environment';

// Every probe is injected so the answer never depends on the machine running the test.
const noHost = { readFileSync: () => { throw new Error('no such file'); }, existsSync: () => false, platform: 'aix' as const };
const detect = (env: NodeJS.ProcessEnv, deps = {}) => detectDeploymentEnvironment(env, { ...noHost, ...deps });

describe('deployment environment detection', () => {
  const table: Array<[NodeJS.ProcessEnv, string]> = [
    [{ CODESPACES: 'true' }, 'codespaces'],
    [{ GITPOD_WORKSPACE_ID: 'w' }, 'gitpod'],
    [{ REPL_ID: '1' }, 'replit'],
    [{ REPL_SLUG: 's' }, 'replit'],
    [{ PROJECT_DOMAIN: 'd' }, 'glitch'],
    [{ VERCEL: '1' }, 'vercel'],
    [{ RAILWAY_ENVIRONMENT_NAME: 'p' }, 'railway'],
    [{ RAILWAY_SERVICE_NAME: 's' }, 'railway'],
    [{ RENDER: 'true' }, 'render'],
    [{ NETLIFY: 'true' }, 'netlify'],
    [{ DYNO: 'web.1' }, 'heroku'],
    [{ FLY_APP_NAME: 'a' }, 'fly.io'],
    [{ FLY_MACHINE_ID: 'm' }, 'fly.io'],
    [{ CF_PAGES: '1' }, 'cloudflare-pages'],
    [{ DENO_DEPLOYMENT_ID: 'x' }, 'deno-deploy'],
    [{ AWS_LAMBDA_FUNCTION_NAME: 'f' }, 'aws-lambda'],
    [{ AWS_EXECUTION_ENV: 'AWS_ECS_FARGATE' }, 'aws-fargate'],
    [{ AWS_EXECUTION_ENV: 'AWS_ECS_EC2' }, 'aws-ecs'],
    [{ K_SERVICE: 's' }, 'gcp-cloud-run'],
    [{ GOOGLE_CLOUD_PROJECT: 'p' }, 'gcp'],
    [{ WEBSITE_SITE_NAME: 's' }, 'azure-app-service'],
    [{ WEBSITE_SKU: 'k' }, 'azure-app-service'],
    [{ AZURE_FUNCTIONS_ENVIRONMENT: 'Production' }, 'azure-functions'],
    [{ APP_URL: 'https://x.ondigitalocean.app' }, 'digitalocean-app-platform'],
    [{ APP_URL: 'https://example.org' }, 'unknown'],
    [{ SPACE_CREATOR_USER_ID: 'u' }, 'huggingface-spaces'],
    [{ GITHUB_ACTIONS: 'true' }, 'github-actions'],
    [{ GITLAB_CI: 'true' }, 'gitlab-ci'],
    [{ CIRCLECI: 'true' }, 'circleci'],
    [{ BUILDKITE: 'true' }, 'buildkite'],
    [{ CI: 'true' }, 'ci'],
    [{ KUBERNETES_SERVICE_HOST: '10.0.0.1' }, 'kubernetes'],
    [{}, 'unknown'],
  ];
  for (const [env, expected] of table) {
    it(`${JSON.stringify(env)} is ${expected}`, () => assert.equal(detect(env), expected));
  }

  it('uses the hypervisor, container marker and platform probes', () => {
    assert.equal(detect({}, { readFileSync: () => 'EC2abc\n' }), 'aws-ec2');
    assert.equal(detect({}, { readFileSync: () => 'other' }), 'unknown');
    assert.equal(detect({}, { existsSync: (p: string) => p === '/.dockerenv' }), 'docker');
    assert.equal(detect({}, { existsSync: () => { throw new Error('denied'); } }), 'unknown');
    for (const platform of ['darwin', 'linux', 'win32'] as const) {
      assert.equal(detect({}, { platform }), `unknown-${platform}`);
    }
  });
});

describe('process metrics sampler', () => {
  const memory = { rss: 1, heapTotal: 2, heapUsed: 3, external: 4, arrayBuffers: 5 };

  it('derives CPU percent only once wall time has advanced', () => {
    let cpu = 0;
    const clock = [1000, 1000, 2000];
    const sampler = new ProcessMetricsSampler({
      memoryUsage: () => memory, cpuUsage: () => ({ user: (cpu += 250_000), system: 0 }),
      uptime: () => 9, now: () => clock.shift()!, constrainedMemory: () => 0,
    });
    assert.equal(sampler.sample()?.cpuPercent, undefined);
    assert.equal(sampler.sample()?.cpuPercent, undefined);
    const third = sampler.sample();
    assert.equal(third?.cpuPercent, 25);
    assert.equal(third?.constrainedMemory, undefined);
  });

  it('tolerates an unsupported memory limit reader and a failing sample', () => {
    const ok = new ProcessMetricsSampler({ constrainedMemory: () => { throw new Error('unsupported'); } });
    assert.ok(ok.sample()!.rss > 0);
    const limited = new ProcessMetricsSampler({ constrainedMemory: () => 4096 });
    assert.equal(limited.sample()?.constrainedMemory, 4096);
    const broken = new ProcessMetricsSampler({ memoryUsage: () => { throw new Error('no'); } });
    assert.equal(broken.sample(), undefined);
  });
});

describe('identity and attribute helpers', () => {
  it('reports CI context only for GitHub Actions and only for set variables', () => {
    assert.equal(getCiContext({}), null);
    assert.deepEqual(getCiContext({ GITHUB_ACTIONS: 'true', GITHUB_ACTOR: 'bot' }), { ci: 'true', 'ci.actor': 'bot' });
    assert.equal(isCI({ CI: '0' }), false);
  });

  it('persists a user id, replaces a corrupt one and survives an unwritable directory', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-userid-'));
    try {
      assert.match(getOrCreateUserId(), /^[0-9a-f]{64}$/);
      const first = getOrCreateUserId(dir);
      assert.equal(getOrCreateUserId(dir), first);
      fs.writeFileSync(path.join(dir, 'telemetry-user-id'), 'garbage');
      assert.notEqual(getOrCreateUserId(dir), 'garbage');
      fs.writeFileSync(path.join(dir, 'plain'), '');
      assert.match(getOrCreateUserId(path.join(dir, 'plain', 'sub')), /^[0-9a-f]{64}$/);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('falls back to the default bucket count for nonsense input', () => {
    assert.equal(getUserBucket('u', 0), getUserBucket('u', NUM_USER_BUCKETS));
    assert.equal(getUserBucket('u', NaN), getUserBucket('u'));
    assert.equal(getUserBucket('u', 1.9), 0);
  });

  it('buckets HTTP statuses and leaves other data untouched', () => {
    for (const bad of [undefined, null, '', 'abc', 99, 600]) assert.equal(bucketHttpStatus(bad as never), undefined);
    assert.equal(bucketHttpStatus('404'), '4xx');
    const plain = { a: 1 };
    assert.equal(deriveHttpStatusFields(plain), plain);
    assert.deepEqual(deriveHttpStatusFields({ status: 502 }), { http_status: '502', http_status_range: '5xx' });
  });

  it('normalises model and language names', () => {
    assert.equal(normalizeModelForAnalytics(''), '');
    assert.equal(normalizeModelForAnalytics('Claude-Sonnet-X[1m]'), 'sonnet');
    assert.equal(normalizeModelForAnalytics('house-model'), 'other');
    assert.equal(getLanguageForAnalytics('/a/Makefile'), 'unknown');
    assert.equal(getLanguageForAnalytics('/a/x.zzz'), 'unknown');
    assert.equal(getLanguageForAnalytics('/a/x.rs'), 'Rust');
  });
});
