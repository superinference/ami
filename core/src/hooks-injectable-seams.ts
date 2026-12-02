// Split from hooks.ts (hand-extracted; behavior preserved).
import * as fs from 'fs';

/**
 * Injectable plugin-discovery seam for loadFromFile / reloadPluginHooks.
 * Production defaults to `require('./plugins').discoverPlugins`; tests inject a
 * throwing discoverer to force the categorized load-failure catch.
 */
export const hookPluginDiscoverHooks: {
  discoverPlugins: (dir: string) => Array<{ name: string; root: string; hooksFile?: string }>;
} = {
  discoverPlugins: (dir: string) => {
    const { discoverPlugins } = require('./plugins');
    return discoverPlugins(dir);
  },
};

/**
 * Injectable fs seam for plugin-affecting snapshot mtimes (and related best-
 * effort stats). Production uses real `fs.statSync`; tests inject a throwing
 * stat to hit the unreadable→mtime 0 catch.
 */
export const hookFsHooks: {
  statSync: (path: string) => { mtimeMs: number };
} = { statSync: fs.statSync as typeof hookFsHooks.statSync };