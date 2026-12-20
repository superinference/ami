/**
 * LSP-plugin recommendation — the extension→plugin matching pipeline and the
 * response/anti-nag state machine.
 *
 * When a user opens or edits a file whose language has no active language server
 * but an installable LSP plugin exists (and whose server binary is already on the
 * system), AMI can proactively recommend installing it. This module is the pure,
 * dependency-light CORE building block for that flow; the marketplace scan (which
 * lives in common) feeds it {@link LspPluginCandidate} entries and the TUI/engine
 * drives the {@link LspRecommendationSession} and renders the recommendation.
 *
 * It complements the config-level gating already in `types.ts`
 * ({@link isLspRecommendationDisabled}, {@link MAX_LSP_RECOMMENDATION_IGNORED_COUNT},
 * `lspRecommendationDisabled` /
 * `lspRecommendationIgnoredCount`) by adding the parts that were missing:
 *   1. {@link getMatchingLspPlugins} — the staged, cheapest-first filter pipeline
 *      (extension match → never-list → already-installed → binary-gate → dedup →
 *      official-first ordering), mirroring the reference's
 *      `getMatchingLspPlugins` (utils/plugins/lspRecommendation.ts).
 *   2. {@link applyLspRecommendationResponse} — the pure reducer that turns a user's
 *      4-value response (`yes | no | never | disable`) into config-field updates,
 *      mirroring the menu's response schema
 *      (components/LspRecommendation/LspRecommendationMenu.tsx) and the hook's
 *      never-suggest / disable / ignored-count side effects
 *      (hooks/useLspPluginRecommendation.tsx).
 *   3. {@link LspRecommendationSession} — the once-per-session cap + checked-files
 *      dedup Set the edit-triggered loop needs so each file is examined at most
 *      once and at most one recommendation is shown per session.
 *   4. {@link formatLspRecommendationHint} — the user-facing "an LSP server for this
 *      file is available" affordance wording.
 *
 * Pure and platform-free: no engine/UI/common import. The only shared primitive it
 * reuses is the canonical {@link isBinaryInstalled} probe from `utils/which` (no
 * second `which` is re-implemented), injectable so callers/tests can seed it.
 */
import { isBinaryInstalled } from '../utils/which';
import {
  type EngineConfig,
} from '../types';

/**
 * A user's answer to an LSP-plugin recommendation, mirroring the reference's 4-value
 * menu response schema (LspRecommendationMenu.tsx `onResponse`):
 *   - `yes`     — install the plugin now,
 *   - `no`      — defer (counts as an ignore; auto-dismiss/timeout maps here too),
 *   - `never`   — never suggest THIS plugin again (persistent per-plugin opt-out),
 *   - `disable` — turn OFF all LSP recommendations (global opt-out).
 */
export const LSP_RECOMMENDATION_RESPONSES = ['yes', 'no', 'never', 'disable'] as const;
export type LspRecommendationResponse = (typeof LSP_RECOMMENDATION_RESPONSES)[number];

/** The subset of {@link EngineConfig} this module reads/writes. */
export type LspRecommendationConfig = Pick<
  EngineConfig,
  'lspRecommendationDisabled' | 'lspRecommendationIgnoredCount'
>;

/**
 * One marketplace plugin that contributes a language server, as fed in by the
 * marketplace scan (common's marketplace-manager). This is the INPUT shape for
 * {@link getMatchingLspPlugins}; keeping the scan out of core preserves the
 * `core → nothing-upward` dependency direction.
 */
export interface LspPluginCandidate {
  /** Stable id, conventionally `${pluginName}@${marketplaceName}`. */
  pluginId: string;
  /** Plugin display name. */
  pluginName: string;
  /** Marketplace the plugin came from. */
  marketplaceName: string;
  /** Optional human description shown in the recommendation. */
  description?: string;
  /** Whether the plugin's marketplace is an official/trusted one (ordering key). */
  isOfficial: boolean;
  /** File extensions the server handles (with leading dot; matched case-insensitively). */
  extensions: string[];
  /** The language-server binary — only recommended when this is already installed. */
  command: string;
  /** True when the plugin is already installed (never re-recommended). */
  installed?: boolean;
}

/**
 * A recommendation surfaced to the user. Keyed by `fileExtension` (the trigger)
 * plus the plugin identity, mirroring the menu's `Props`
 * (pluginName, pluginDescription?, fileExtension).
 */
export interface LspPluginRecommendation {
  pluginId: string;
  pluginName: string;
  marketplaceName: string;
  description?: string;
  isOfficial: boolean;
  /** All extensions the plugin handles (deduped, lowercased). */
  extensions: string[];
  /** The language-server binary (already verified installed). */
  command: string;
  /** The extension of the file that triggered this recommendation (lowercased). */
  fileExtension: string;
}

/** Options for {@link getMatchingLspPlugins}. */
export interface MatchLspPluginsOptions {
  /** Config gating (never-list / disabled / ignored-count). */
  config?: LspRecommendationConfig;
  /**
   * Binary-presence probe, injectable for tests. Defaults to the canonical
   * session-cached {@link isBinaryInstalled} — this module never re-implements a
   * second `which`.
   */
  isInstalled?: (command: string) => boolean;
}

