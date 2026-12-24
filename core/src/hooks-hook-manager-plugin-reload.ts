// Split from hooks.ts (hand-extracted; behavior preserved).
import * as fs from 'fs';
import * as path from 'path';
import { resolveConfigDir } from './reference-journal';
import { canRunHookUnderManagedOnly } from './hook-protection';
import type { HookSourceKind } from './hook-protection';
import { categorizeLoadFailure } from './error-classifier';
import { stripBom } from './config';
import { log as coreLog } from './logger';
import { HOOK_EVENTS } from './hooks-session-context';
import { normalizeMapKeyedHooks } from './hooks-hook-event-catalog';
import type { HookConfigEntry, HookConfigFile, HookDescriptor } from './hooks-with-frontmatter-hook-plugin-root';
import type {
  ConfigChangeHookFn,
  CwdChangedHookFn,
  ElicitationHookFn,
  FileChangeHookFn,
  InstructionsHookFn,
  NotificationHookFn,
  PermissionHookFn,
  PostCompactHookFn,
  PreCompactHookFn,
  SessionHookFn,
  StopFailureHookFn,
  StopHookFn,
  SubagentHookFn,
  SubagentStartHookFn,
  TaskCompletedHookFn,
  TaskEventHookFn,
  TeammateIdleHookFn,
  UserPromptHookFn,
  WorktreeCreateHookFn,
  WorktreeHookFn,
} from './hooks-stop-hook-summary';
import type { HookFn, PostToolUseHookFn, PreSamplingHookFn, PreToolUseHookFn } from './hooks-session-context';
import { hookFsHooks, hookPluginDiscoverHooks } from './hooks-injectable-seams';

/** Minimal {@link HookManager} surface for plugin reload / config-hook registry ops. */
export type HookManagerPluginReloadHost = {
  _cwd: string;
  _workspaceTrusted: boolean;
  _allowManagedHooksOnly: boolean;
  _pluginSettingsSnapshot?: string;
  _hookProvenance: WeakMap<Function, { source: string; pluginName?: string; pluginRoot?: string }>;
  _hookTiers: WeakMap<Function, string>;
  _descriptors: HookDescriptor[];
  preToolUseHooks: PreToolUseHookFn[];
  postToolUseHooks: PostToolUseHookFn[];
  preSamplingHooks: PreSamplingHookFn[];
  postSamplingHooks: HookFn[];
  stopHooks: StopHookFn[];
  errorHooks: HookFn[];
  sessionStartHooks: SessionHookFn[];
  sessionEndHooks: SessionHookFn[];
  subagentStartHooks: SubagentStartHookFn[];
  subagentStopHooks: SubagentHookFn[];
  preCompactHooks: PreCompactHookFn[];
  postCompactHooks: PostCompactHookFn[];
  permissionRequestHooks: PermissionHookFn[];
  permissionDeniedHooks: PermissionHookFn[];
  userPromptSubmitHooks: UserPromptHookFn[];
  taskCreatedHooks: TaskEventHookFn[];
  taskCompletedHooks: TaskCompletedHookFn[];
  postToolUseFailureHooks: PostToolUseHookFn[];
  teammateIdleHooks: TeammateIdleHookFn[];
  notificationHooks: NotificationHookFn[];
  setupHooks: SessionHookFn[];
  configChangeHooks: ConfigChangeHookFn[];
  instructionsLoadedHooks: InstructionsHookFn[];
  worktreeCreateHooks: WorktreeCreateHookFn[];
  worktreeRemoveHooks: WorktreeHookFn[];
  cwdChangedHooks: CwdChangedHookFn[];
  fileChangedHooks: FileChangeHookFn[];
  elicitationHooks: ElicitationHookFn[];
  elicitationResultHooks: ElicitationHookFn[];
  stopFailureHooks: StopFailureHookFn[];
  isAllHooksDisabled(): boolean;
  processHookEntry(entry: HookConfigEntry, cwd: string): void;
  recordConfigError(filePath: string, err: unknown): void;
  loadFromFile(cwd: string): void;
};

/**
 * Discover the hooks.json sources contributed by currently-ENABLED plugin bundles
 * under the user (`~/.ami/plugins`) and project (`<cwd>/.ami/plugins`) plugin
 * trees. A bundle whose root carries a `.disabled` marker (or has no hooks file)
 * contributes nothing — so a disabled plugin's hooks are never re-registered on a
 * reload. Each returned source carries the bundle's name + root so a loaded hook
 * can be attributed to, and later pruned by, its plugin (gh-36995). Shared by
 * {@link HookManager#loadFromFile} and {@link reloadPluginHooksForManager} so the
 * discovery rule has one home. Never throws: a failed discovery (optional subsystem)
 * logs a categorized remediation hint and yields no plugin sources.
 */
export function discoverPluginHookSourcesForManager(
  _host: HookManagerPluginReloadHost,
  cwd: string,
): Array<{ path: string; source: 'project' | 'user'; kind: HookSourceKind; pluginName: string; pluginRoot: string }> {
  const out: Array<{ path: string; source: 'project' | 'user'; kind: HookSourceKind; pluginName: string; pluginRoot: string }> = [];
  try {
    const pluginDirs: Array<[string, 'user' | 'project']> = [
      [path.join(resolveConfigDir(), 'plugins'), 'user'],
      [path.join(cwd, '.ami', 'plugins'), 'project'],
    ];
    for (const [dir, src] of pluginDirs) {
      for (const bundle of hookPluginDiscoverHooks.discoverPlugins(dir)) {
        if (fs.existsSync(path.join(bundle.root, '.disabled'))) {
          coreLog('hooks', `Skipping hooks from disabled plugin: ${bundle.root}`);
          continue;
        }
        if (bundle.hooksFile) out.push({ path: bundle.hooksFile, source: src, kind: 'plugin', pluginName: bundle.name, pluginRoot: bundle.root });
      }
    }
  } catch (err) {
    const { category, guidance } = categorizeLoadFailure(err);
    coreLog('hooks', `Failed to load plugin hooks (${category}): ${err instanceof Error ? err.message : String(err)}. ${guidance}`);
  }
  return out;
}

/** Resolve the per-event hook array that {@link HookManager#processHookEntry} registers into. */
export function configHookArrayForManager(host: HookManagerPluginReloadHost, event: string): Function[] | undefined {
  const map: Record<string, Function[]> = {
    preToolUse: host.preToolUseHooks as unknown as Function[],
    postToolUse: host.postToolUseHooks as unknown as Function[],
    preSampling: host.preSamplingHooks as unknown as Function[],
    postSampling: host.postSamplingHooks as unknown as Function[],
    stop: host.stopHooks as unknown as Function[],
    error: host.errorHooks as unknown as Function[],
    sessionStart: host.sessionStartHooks as unknown as Function[],
    sessionEnd: host.sessionEndHooks as unknown as Function[],
    subagentStart: host.subagentStartHooks as unknown as Function[],
    subagentStop: host.subagentStopHooks as unknown as Function[],
    preCompact: host.preCompactHooks as unknown as Function[],
    postCompact: host.postCompactHooks as unknown as Function[],
    permissionRequest: host.permissionRequestHooks as unknown as Function[],
    permissionDenied: host.permissionDeniedHooks as unknown as Function[],
    userPromptSubmit: host.userPromptSubmitHooks as unknown as Function[],
    taskCreated: host.taskCreatedHooks as unknown as Function[],
    taskCompleted: host.taskCompletedHooks as unknown as Function[],
    postToolUseFailure: host.postToolUseFailureHooks as unknown as Function[],
    teammateIdle: host.teammateIdleHooks as unknown as Function[],
    notification: host.notificationHooks as unknown as Function[],
    setup: host.setupHooks as unknown as Function[],
    configChange: host.configChangeHooks as unknown as Function[],
    instructionsLoaded: host.instructionsLoadedHooks as unknown as Function[],
    worktreeCreate: host.worktreeCreateHooks as unknown as Function[],
    worktreeRemove: host.worktreeRemoveHooks as unknown as Function[],
    cwdChanged: host.cwdChangedHooks as unknown as Function[],
    fileChanged: host.fileChangedHooks as unknown as Function[],
    elicitation: host.elicitationHooks as unknown as Function[],
    elicitationResult: host.elicitationResultHooks as unknown as Function[],
    stopFailure: host.stopFailureHooks as unknown as Function[],
  };
  return Object.prototype.hasOwnProperty.call(map, event) ? map[event] : undefined;
}

export function removeConfigHookForManager(host: HookManagerPluginReloadHost, event: string, fn: Function): boolean {
  const arr = configHookArrayForManager(host, event);
  if (!arr) return false;
  const idx = arr.indexOf(fn);
  if (idx < 0) return false;
  arr.splice(idx, 1);
  const prov = host._hookProvenance.get(fn);
  host._hookProvenance.delete(fn);
  host._hookTiers.delete(fn);
  const di = host._descriptors.findIndex(d =>
    d.event === event && (prov?.pluginName ? d.pluginName === prov.pluginName : true));
  if (di >= 0) host._descriptors.splice(di, 1);
  return true;
}

export function removeConfigHooksWhereForManager(
  host: HookManagerPluginReloadHost,
  pred: (prov: { source: string; pluginName?: string; pluginRoot?: string }) => boolean,
): number {
  let removed = 0;
  for (const event of HOOK_EVENTS) {
    // Every HOOK_EVENTS entry has an array in the map, so this is always set.
    const arr = configHookArrayForManager(host, event)!;
    for (const fn of [...arr]) {
      const prov = host._hookProvenance.get(fn);
      if (prov && pred(prov)) {
        if (removeConfigHookForManager(host, event, fn)) removed++;
      }
    }
  }
  return removed;
}

export function clearPluginHooksForManager(host: HookManagerPluginReloadHost): number {
  const removed = removeConfigHooksWhereForManager(
    host,
    prov => prov.pluginName !== undefined || prov.pluginRoot !== undefined,
  );
  if (removed > 0) coreLog('hooks', `Cleared ${removed} plugin hook(s)`);
  return removed;
}

export function clearConfigHooksForManager(host: HookManagerPluginReloadHost): number {
  const removed = removeConfigHooksWhereForManager(host, () => true);
  if (removed > 0) coreLog('hooks', `Cleared ${removed} config hook(s)`);
  return removed;
}

export function reloadFromDiskForManager(
  host: HookManagerPluginReloadHost,
  cwd: string = host._cwd,
): { cleared: number; registered: number } {
  const cleared = clearConfigHooksForManager(host);
  host.loadFromFile(cwd);
  let registered = 0;
  for (const event of HOOK_EVENTS) {
    // Every HOOK_EVENTS entry has an array in the map, so this is always set.
    const arr = configHookArrayForManager(host, event)!;
    for (const fn of arr) if (host._hookProvenance.has(fn)) registered++;
  }
  coreLog('hooks', `reloadFromDisk: cleared ${cleared}, registered ${registered} config hook(s)`);
  return { cleared, registered };
}

export function pruneRemovedPluginHooksForManager(
  host: HookManagerPluginReloadHost,
  enabledRoots: readonly string[],
): number {
  const enabled = new Set(enabledRoots.map(r => path.resolve(r)));
  let removed = 0;
  for (const event of HOOK_EVENTS) {
    // Every HOOK_EVENTS entry has an array in the map, so this is always set.
    const arr = configHookArrayForManager(host, event)!;
    for (const fn of [...arr]) {
      const prov = host._hookProvenance.get(fn);
      if (!prov?.pluginRoot) continue;
      if (!enabled.has(path.resolve(prov.pluginRoot))) {
        if (removeConfigHookForManager(host, event, fn)) removed++;
      }
    }
  }
  if (removed > 0) coreLog('hooks', `Pruned ${removed} hook(s) from disabled/removed plugins`);
  return removed;
}

export function reloadPluginHooksForManager(
  host: HookManagerPluginReloadHost,
  cwd: string = host._cwd,
): { cleared: number; registered: number } {
  const cleared = clearPluginHooksForManager(host);
  let registered = 0;
  if (!canRunHookUnderManagedOnly('plugin', host._allowManagedHooksOnly)) {
    coreLog('hooks', 'reloadPluginHooks: plugin hooks disabled by allowManagedHooksOnly policy');
    return { cleared, registered };
  }
  for (const { path: p, source, pluginName, pluginRoot } of discoverPluginHookSourcesForManager(host, cwd)) {
    let raw: string;
    try {
      raw = fs.readFileSync(p, 'utf-8');
    } catch {
      continue;
    }
    try {
      const config: HookConfigFile = JSON.parse(stripBom(raw));
      const entries = Array.isArray(config.hooks) ? config.hooks : normalizeMapKeyedHooks(config.hooks);
      for (const entry of entries) {
        entry._source = source;
        entry.pluginName = pluginName;
        entry.pluginRoot = pluginRoot;
        if (entry.hook && entry.hook.type === 'command') entry.hook.pluginRoot = pluginRoot;
        if (source === 'project' && !host._workspaceTrusted) continue;
        host.processHookEntry(entry, cwd);
        registered++;
      }
    } catch (err) {
      host.recordConfigError(p, err);
    }
  }
  coreLog('hooks', `reloadPluginHooks: cleared ${cleared}, registered ${registered} plugin hook(s)`);
  return { cleared, registered };
}

export function getPluginAffectingSettingsSnapshotForManager(
  host: HookManagerPluginReloadHost,
  cwd: string = host._cwd,
): string {
  const sources = discoverPluginHookSourcesForManager(host, cwd)
    .map((s) => {
      let mtimeMs = 0;
      try { mtimeMs = hookFsHooks.statSync(s.path).mtimeMs; } catch { /* unreadable → 0 */ }
      return `${s.source}:${s.pluginName}:${s.path}:${mtimeMs}`;
    })
    .sort();
  const snap: Record<string, unknown> = {
    allowManagedHooksOnly: host._allowManagedHooksOnly,
    disableAllHooks: host.isAllHooksDisabled(),
    sources,
    workspaceTrusted: host._workspaceTrusted,
  };
  return JSON.stringify(snap, Object.keys(snap).sort());
}

export function reloadPluginHooksIfChangedForManager(
  host: HookManagerPluginReloadHost,
  cwd: string = host._cwd,
): { cleared: number; registered: number; skipped: boolean } {
  const snapshot = getPluginAffectingSettingsSnapshotForManager(host, cwd);
  if (host._pluginSettingsSnapshot === snapshot) {
    coreLog('hooks', 'Plugin hooks: skipping reload, plugin-affecting settings unchanged');
    return { cleared: 0, registered: 0, skipped: true };
  }
  coreLog('hooks', 'Plugin hooks: reloading, plugin-affecting settings changed');
  const { cleared, registered } = reloadPluginHooksForManager(host, cwd);
  host._pluginSettingsSnapshot = getPluginAffectingSettingsSnapshotForManager(host, cwd);
  return { cleared, registered, skipped: false };
}

export function primePluginHookSnapshotForManager(
  host: HookManagerPluginReloadHost,
  cwd: string = host._cwd,
): string {
  const snapshot = getPluginAffectingSettingsSnapshotForManager(host, cwd);
  host._pluginSettingsSnapshot = snapshot;
  return snapshot;
}