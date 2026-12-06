// Imported before any AI SDK module. The OpenAI and Anthropic SDKs each create a default instance
// when they load, and that instance reads these variables and rejects an empty one with
// "baseURL must be a non-empty string", which aborted the whole process at start-up. A variable
// exported blank (`export OPENAI_BASE_URL=`) means "not set", so it is dropped before they load.
const SDK_BASE_URL_ENV = ['OPENAI_BASE_URL', 'ANTHROPIC_BASE_URL'] as const;

export function ignoreBlankBaseUrlEnv(env: NodeJS.ProcessEnv = process.env): void {
  for (const name of SDK_BASE_URL_ENV) {
    if (env[name] !== undefined && env[name]!.trim() === '') delete env[name];
  }
}

ignoreBlankBaseUrlEnv();
