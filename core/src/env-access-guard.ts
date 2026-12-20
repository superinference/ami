export const ENV_ACCESS_TIERS = ['builtin', 'prepend', 'user', 'append', 'engine'] as const;
export type EnvAccessTier = (typeof ENV_ACCESS_TIERS)[number];

export const ENV_OPERATIONS = ['get', 'set', 'delete'] as const;
export type EnvOperation = (typeof ENV_OPERATIONS)[number];

// Variables that describe sensitive paths — never expose values, only whether set
export const SENSITIVE_ENV_VARS = new Set([
  'API_KEY',
  'SECRET_KEY',
  'ACCESS_TOKEN',
  'PRIVATE_KEY',
  'PASSWORD',
  'CREDENTIAL',
  'AUTH_TOKEN',
  // Covers AMI_CLIENT_KEY_PASSPHRASE (mTLS client-key passphrase) and any other
  // *_PASSPHRASE secret.
  'PASSPHRASE',
]);

// Word-boundary patterns that catch common secret-bearing variable names the
// coarse SENSITIVE_ENV_VARS substring list misses: bare TOKEN/SECRET/KEY/PASSWD
// and provider-prefixed vars such as GITHUB_TOKEN, NPM_SECRET, AWS_SECRET_ACCESS_KEY.
/**
 * Secret categories used to label a redacted value. Mirrors the provider classes
 * a secret can fall into so redacted diagnostics stay self-describing instead of
 * collapsing every secret to one opaque marker.
 */
export const ENV_SECRET_CLASS = ['api_key', 'aws_key', 'gcp_key', 'gcp_service_account', 'token', 'generic'] as const;
export type EnvSecretClass = (typeof ENV_SECRET_CLASS)[number];

// Value-shape detectors: catch secrets even when the variable NAME is innocuous
// (e.g. MY_CONFIG holding an sk-ant… key, or X holding a service-account email).
// Ordered most-specific-first; the first match wins.
export interface EnvAccessEvent {
  variable: string;
  operation: EnvOperation;
  callerTier: EnvAccessTier;
  allowed: boolean;
  timestamp: number;
}

