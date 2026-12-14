// The permission modes, in a module with no imports so that any module (the
// config validator included) can read the list without an import cycle.
// permissions-permission-mode-aliases.ts re-exports both names.

// Each mode is a DISTINCT permission semantic (names mix AMI-native kebab and
// the reference wire-names; that is intentional). `dontAsk` was removed: it was
// a semantic DUPLICATE of `deny-all` (both deny every tool call);
// normalizePermissionMode maps the legacy spelling to deny-all.
export const PERMISSION_MODES = ['ask', 'auto', 'auto-allow', 'deny-all', 'acceptEdits', 'bypassPermissions', 'plan'] as const;

export type PermissionMode = (typeof PERMISSION_MODES)[number];
