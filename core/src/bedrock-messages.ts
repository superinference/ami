/**
 * Amazon Bedrock serves Claude through the Anthropic Messages API on its
 * `bedrock-mantle` endpoint; its OpenAI-compatible APIs do not serve it at all.
 */
import { getAWSRegion } from './provider-interactive-auth-status';
import { extractModelIdFromArn } from './bedrock';
import { isAnthropicMakerModel } from './catalog-model-maker';
import type { ProviderConfig } from './types';

export interface BedrockMessagesRoute {
  baseURL: string;
  /** The name the Messages endpoint knows the model by. */
  modelId: string;
}

/**
 * Where to send `model` on the Messages API, or null when the session's wire is
 * the OpenAI-compatible one: another maker's model, or a configured gateway
 * whose base URL does not name a Messages path.
 */
export function bedrockMessagesRoute(
  config: Pick<ProviderConfig, 'provider' | 'baseUrl'>,
  model: string,
  env: NodeJS.ProcessEnv = process.env,
): BedrockMessagesRoute | null {
  if (config.provider !== 'amazon-bedrock') return null;
  const id = extractModelIdFromArn(model);
  // A Bedrock name states its maker, which also covers a model newer than the catalog.
  if (!isAnthropicMakerModel(model) && !/(^|\.)anthropic\./.test(id)) return null;
  const configured = (config.baseUrl || '').replace(/\/+$/, '');
  if (configured && !/\/anthropic(\/v1)?$/.test(configured)) return null;
  const root = configured || `https://bedrock-mantle.${getAWSRegion(env)}.api.aws/anthropic`;
  // Geography prefixes and the dated version suffix belong to the runtime API.
  const name = id.replace(/^.*?(?=anthropic\.)/, '').replace(/-v\d+:\d+$/, '').replace(/-\d{8}$/, '');
  return {
    baseURL: root.endsWith('/v1') ? root : `${root}/v1`,
    modelId: name.startsWith('anthropic.') ? name : `anthropic.${name}`,
  };
}
