// Split from manager.ts — construct per-server OAuth 2.1 MCP provider sessions.

import { McpOAuthSession, FileOAuthTokenStore, mcpTokenFileName, mcpCredentialKey } from './oauth';
import type { McpOAuthProvider, AuthorizeFn, FetchLike } from './oauth';
import { findAvailablePort, buildRedirectUri } from './oauth-port';
import { resolveConfigDir } from '../reference-journal';
import * as path from 'path';
import {
  getConfiguredOAuthCallbackPort,
  resolveMcpOAuthRedirect,
} from './manager-resolve-disabled-mcp-servers';
import type { McpServerConfig } from './manager-mcp-server-config';

export type BuildMcpOAuthProviderParams = {
  name: string;
  config: McpServerConfig;
  tokenFilePath: string;
  fetchImpl: FetchLike;
  /** New abort controller stored per-server; previous one is aborted first. */
  replaceOAuthAbort: (name: string, controller: AbortController) => void;
  onOAuthLog: (name: string, step: string, message: string, ok?: boolean, error?: string) => void;
  onAuthorizationUrl: (name: string, url: string) => void;
  oauthAuthorizer: AuthorizeFn;
};

/** Resolve the on-disk OAuth token file for a server (name + config hash). */
export function mcpOAuthTokenFilePath(name: string, config: McpServerConfig): string {
  const credentialKey = mcpCredentialKey(name, {
    type: config.transport,
    url: config.url,
    headers: config.headers,
  });
  return path.join(resolveConfigDir(), 'mcp-tokens', mcpTokenFileName(credentialKey));
}

/**
 * Build the OAuth 2.1 provider for an http/sse server that opts in, or `undefined`
 * for stdio / servers without an `oauth` block.
 */
export function buildMcpOAuthProvider(params: BuildMcpOAuthProviderParams): McpOAuthProvider | undefined {
  const { name, config } = params;
  if (!(config.oauth && (config.transport === 'http' || config.transport === 'sse') && config.url)) {
    return undefined;
  }
  const redirect = resolveMcpOAuthRedirect(config.oauth, getConfiguredOAuthCallbackPort());
  const tokenStore = new FileOAuthTokenStore(
    params.tokenFilePath,
    { skewMs: config.oauth.refreshBufferMs },
  );
  const oauthAbort = new AbortController();
  params.replaceOAuthAbort(name, oauthAbort);
  return new McpOAuthSession({
    serverUrl: config.url,
    fetchImpl: params.fetchImpl,
    store: tokenStore,
    signal: oauthAbort.signal,
    onLog: (ev) => params.onOAuthLog(name, ev.step, ev.message, ev.ok, ev.error),
    authorize: (authorizeParams) => {
      params.onAuthorizationUrl(name, authorizeParams.authorizationUrl);
      return params.oauthAuthorizer(authorizeParams);
    },
    redirectUri: redirect.redirectUri,
    resolveRedirectUri: redirect.dynamic
      ? async () => buildRedirectUri(await findAvailablePort())
      : undefined,
    clientId: config.oauth.clientId,
    clientSecret: config.oauth.clientSecret,
    clientMetadataUrl: config.oauth.clientMetadataUrl,
    scope: config.oauth.scope,
    authServerMetadataUrl: config.oauth.authServerMetadataUrl,
    loginHint: config.oauth.loginHint,
    xaa: config.oauth.xaa,
    autoRefresh: true,
  });
}