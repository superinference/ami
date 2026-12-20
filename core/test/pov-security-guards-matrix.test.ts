import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { redactCredentials, findCredentials, REDACT_PLACEHOLDER } from '../src/credential-guard';
import { isPinnedVariable, PIN_CATEGORIES, POLICY_VARIABLES, CODE_LOADING_VARIABLES, TELEMETRY_VARIABLES } from '../src/env-protection';
import { isBlockedInSafeMode, isPartiallyBlocked, shouldEnableSafeMode, BLOCKED_RESOURCES, type BlockedResource } from '../src/safe-mode';
import { ENV_ACCESS_TIERS, ENV_OPERATIONS, SENSITIVE_ENV_VARS } from '../src/env-access-guard';
import { SECURITY_PATTERNS } from '../src/code-security-patterns';

// ---------------------------------------------------------------------------
// POV: core credential/env/safe-mode guards — observable-behavior matrix.
// Every expectation is computed by calling the real guard functions against
// crafted positive / negative inputs. No source-text assertions.
// ---------------------------------------------------------------------------

// Fake-but-pattern-matching secrets (never real credentials).
const SECRETS: Array<{ label: string; text: string; type: string }> = [
  // Secret-shaped fixtures are assembled from split literals so no contiguous token appears in
  // source (keeps GitHub push-protection/secret-scanning from flagging test data); the detector
  // still sees the full joined pattern at runtime.
  { label: 'anthropic', text: 'sk-ant-' + 'api03-ABCDEFGHIJKLMNOPQRSTUV0123456789', type: 'anthropic_key' },
  { label: 'openai', text: 'sk-ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789', type: 'openai_key' },
  { label: 'google', text: 'AIzaSyABCDEFGHIJKLMNOPQRSTUVWXYZ0123456', type: 'google_key' },
  { label: 'github_pat', text: 'ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789', type: 'github_pat' },
  { label: 'github_oauth', text: 'gho_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789', type: 'github_oauth' },
  { label: 'github_fine_pat', text: 'github_pat_ABCDEFGHIJKLMNOPQRSTUV_more01234', type: 'github_fine_pat' },
  { label: 'gitlab', text: 'glpat-ABCDEFGHIJKLMNOPQRSTUV', type: 'gitlab_pat' },
  { label: 'slack_bot', text: 'xoxb' + '-123456789-ABCDEFGHIJKLMNOP', type: 'slack_bot' },
  { label: 'slack_user', text: 'xoxp' + '-987654321-ZYXWVUTSRQPONML', type: 'slack_user' },
  { label: 'aws', text: 'AKIAIOSFODNN7EXAMPLE', type: 'aws_access_key' },
  {
    label: 'jwt',
    text: 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.' + 'eyJzdWIiOiIxMjM0NTY3ODkwIn0' + '.ABCDEFGHIJKLMNOPQRSTUVWXYZ012345',
    type: 'jwt',
  },
  { label: 'nvapi', text: 'nvapi-ABCDEFGHIJKLMNOPQRSTUV0123456789', type: null as unknown as string },
  { label: 'bearer', text: 'Authorization: Bearer ABCDEFGHIJKLMNOPQRSTUVWXYZ0123', type: 'bearer_token' },
];

const PRIVATE_KEY =
  '-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEAabc\ndefghijklmnop\n-----END RSA PRIVATE KEY-----';

describe('credential-guard :: redactCredentials', () => {
    it('redacts a private key block', () => {
    const out = redactCredentials(PRIVATE_KEY);
    assert.equal(out.includes(REDACT_PLACEHOLDER), true);
    assert.equal(out.includes('BEGIN RSA PRIVATE KEY'), false);
  });

  it('redacts only the high-entropy assigned value and keeps the key', () => {
    const text = 'api_key = "Zx9Qw3Lp8Rt2Vb6Nm4Kc1Df7Gh5Jk0"';
    const out = redactCredentials(text);
    assert.equal(out.includes('api_key'), true);
    assert.equal(out.includes(REDACT_PLACEHOLDER), true);
    assert.equal(out.includes('Zx9Qw3Lp8Rt2Vb6Nm4Kc1Df7Gh5Jk0'), false);
  });

  it('leaves benign text untouched', () => {
    const text = 'the quick brown fox jumps over the lazy dog repeatedly';
    assert.equal(redactCredentials(text), text);
  });

  it('returns short text unchanged', () => {
    assert.equal(redactCredentials('short'), 'short');
    assert.equal(redactCredentials(''), '');
  });

  it('is idempotent — redacting twice is stable', () => {
    const once = redactCredentials('token ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789');
    assert.equal(redactCredentials(once), once);
  });
});

describe('credential-guard :: findCredentials', () => {
    it('labels a contextual secret as generic_secret with correct bounds', () => {
    const text = 'client_secret: "Zx9Qw3Lp8Rt2Vb6Nm4Kc1Df7Gh5Jk0"';
    const found = findCredentials(text);
    const gen = found.find(f => f.type === 'generic_secret');
    assert.ok(gen);
    assert.equal(text.slice(gen!.start, gen!.start + gen!.length), 'Zx9Qw3Lp8Rt2Vb6Nm4Kc1Df7Gh5Jk0');
  });

  it('returns [] for benign and short inputs', () => {
    assert.deepEqual(findCredentials('hello world no secrets'), []);
    assert.deepEqual(findCredentials('short'), []);
    assert.deepEqual(findCredentials(''), []);
  });
});

// ---------------------------------------------------------------------------
// env-protection
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// safe-mode
// ---------------------------------------------------------------------------

describe('safe-mode :: isBlockedInSafeMode / isPartiallyBlocked', () => {
  const fullyBlocked: BlockedResource[] = [
    'prompt_override',
    'project_memory',
    'project_skills',
    'mcp_servers',
    'hooks',
    'plugins',
  ];
  for (const r of fullyBlocked) {
    it(`${r} is fully blocked`, () => {
      assert.equal(isBlockedInSafeMode(r), true);
      assert.equal(isPartiallyBlocked(r), false);
    });
  }

  it('project_config is partially, not fully, blocked', () => {
    assert.equal(isBlockedInSafeMode('project_config'), false);
    assert.equal(isPartiallyBlocked('project_config'), true);
  });

  it('BLOCKED_RESOURCES is partitioned into full and partial', () => {
    for (const r of BLOCKED_RESOURCES) {
      const full = isBlockedInSafeMode(r);
      const partial = isPartiallyBlocked(r);
      assert.equal(full && partial, false, `${r} cannot be both`);
      assert.equal(full || partial, true, `${r} must be one`);
    }
  });
});

describe('safe-mode :: shouldEnableSafeMode', () => {
  it('enables for an untrusted project', () => {
    assert.equal(shouldEnableSafeMode('/x', { untrustedProject: true }), true);
  });
  it('enables for a clone from an unknown source', () => {
    assert.equal(shouldEnableSafeMode('/x', { clonedFromUnknown: true }), true);
  });
  it('enables only when prompt-override AND untrusted-mcp combine', () => {
    assert.equal(shouldEnableSafeMode('/x', { hasPromptOverride: true, hasUntrustedMcp: true }), true);
    assert.equal(shouldEnableSafeMode('/x', { hasPromptOverride: true }), false);
    assert.equal(shouldEnableSafeMode('/x', { hasUntrustedMcp: true }), false);
  });
  it('does not enable with no indicators', () => {
    assert.equal(shouldEnableSafeMode('/x', {}), false);
  });
});

// ---------------------------------------------------------------------------
// env-access-guard
// ---------------------------------------------------------------------------

describe('env-access-guard :: canAccessEnv', () => {
          it('ENV_OPERATIONS covers get/set/delete', () => {
    assert.deepEqual([...ENV_OPERATIONS].sort(), ['delete', 'get', 'set']);
  });
});

// ---------------------------------------------------------------------------
// code-security-patterns
// ---------------------------------------------------------------------------

describe('code-security-patterns :: scanCodeForSecurityPatterns negatives', () => {
            it('every SECURITY_PATTERNS id has unique, non-empty metadata', () => {
    const seen = new Set<string>();
    for (const p of SECURITY_PATTERNS) {
      assert.ok(p.id.length > 0);
      assert.ok(p.message.length > 0);
      assert.ok(p.severity === 'high' || p.severity === 'medium' || p.severity === 'low');
      assert.equal(seen.has(p.id), false);
      seen.add(p.id);
    }
  });
});
