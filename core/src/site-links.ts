/**
 * Every page of the AMI website the product links to, in one place, so that a
 * diagnostic, tip or warning never points at a page that does not exist.
 *
 * The anchors are rendered by the site (superinference/site):
 * - /docs is generated from `ami --introspect`: a section per list (`#cli-…`),
 *   one entry per slash command (`#cmd-<name>`) and per config key
 *   (`#cfg-<key, lower-cased>`);
 * - /guides holds the hand-written how-to pages (`#security`, …);
 * - /schema/ami-config.json is the config JSON Schema, published from the same
 *   introspection output.
 */

export const SITE_URL = 'https://www.superinference.org';

export const DOCS_URL = `${SITE_URL}/docs/`;

/** The feedback form (a short survey), linked from the mascots' feedback ask. */
export const FEEDBACK_URL = 'https://feedback.superinference.org';

export const SITE_LINKS = {
  docs: DOCS_URL,
  /** Where settings live and every config key. */
  settings: `${DOCS_URL}#cli-settings`,
  /** Keys only an administrator's managed settings may set. */
  managedSettings: `${DOCS_URL}#cli-managed-settings`,
  hooks: `${DOCS_URL}#cli-hooks`,
  providers: `${DOCS_URL}#cli-providers`,
  /** Trust, permission modes and rules, --yolo, the sandbox. */
  security: `${SITE_URL}/guides/#security`,
  configSchema: `${SITE_URL}/schema/ami-config.json`,
} as const;

/** The reference entry of a slash command, e.g. `commandDocUrl('mcp')`. */
export function commandDocUrl(command: string): string {
  return `${DOCS_URL}#cmd-${command.replace(/^\//, '')}`;
}

/**
 * The reference entry of a config key. A nested key (`worktree.sparsePaths`,
 * `env.DEBUG`) links to its top-level key, so related errors share one link.
 */
export function configKeyDocUrl(field: string): string {
  const dot = field.indexOf('.');
  const top = dot > 0 ? field.slice(0, dot) : field;
  return `${DOCS_URL}#cfg-${top.toLowerCase()}`;
}
