/**
 * Clears env vars that provider inference reads so coordinator/provider tests stay
 * hermetic on developer machines with real API keys configured.
 */
import { ENV_KEYS } from '../src/provider-interactive-auth-status';

/** Every env var consulted by {@link inferProviderFromEnv} plus vertex toggles. */
export const PROVIDER_INFERENCE_ENV_KEYS: readonly string[] = [
  ...ENV_KEYS.map((e) => e.env),
  'CLAUDE_CODE_USE_VERTEX',
  'AI_MODEL',
  'AI_API_KEY',
  'AI_BASE_URL',
  'GEMINI_API_KEY',
  'TOGETHER_API_KEY',
  'NVIDIA_API_KEY',
  'AZURE_AI_FOUNDRY_API_KEY',
];

export function withProviderInferenceEnvCleared<T>(fn: () => T): T {
  const saved: Record<string, string | undefined> = {};
  for (const key of PROVIDER_INFERENCE_ENV_KEYS) {
    saved[key] = process.env[key];
    delete process.env[key];
  }
  try {
    return fn();
  } finally {
    for (const [key, val] of Object.entries(saved)) {
      if (val === undefined) delete process.env[key];
      else process.env[key] = val;
    }
  }
}