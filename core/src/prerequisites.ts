/**
 * Prerequisites AMI sets up for itself — ripgrep for fast search, a language server per
 * language — and whether each one actually works. Installing them is automatic; what must
 * never happen is a silent failure, because the agent then searches slowly or has no code
 * intelligence and nobody knows why. Every install outcome is recorded here, and every
 * surface (the model's tool result, the TUI, detached runs, `/doctor`, `--introspect`)
 * renders the SAME text from {@link describePrerequisite}.
 */

/**
 * ok          — present and usable
 * installing  — an install is running
 * installed   — AMI installed it just now
 * failed      — the install was tried and did not work
 * declined    — not installed on purpose (policy, or the offer was not confirmed in time)
 * unavailable — nothing AMI can install on this machine
 */
export const PREREQUISITE_STATES = ['ok', 'installing', 'installed', 'failed', 'declined', 'unavailable'] as const;
export type PrerequisiteState = (typeof PREREQUISITE_STATES)[number];

export interface PrerequisiteStatus {
  /** `ripgrep` or `lsp:<language>`. */
  id: string;
  /** Short name for messages (`ripgrep`, `TypeScript language server`). */
  label: string;
  state: PrerequisiteState;
  /** Why it failed / was not installed. */
  reason?: string;
  /** What the user can run themselves, for this OS. */
  fix?: string;
  at: number;
}

export type PrerequisiteInput = Omit<PrerequisiteStatus, 'at'>;

const statuses = new Map<string, PrerequisiteStatus>();
const listeners = new Set<(status: PrerequisiteStatus) => void>();

/** States the user has to know about: the prerequisite is missing and AMI could not fix it. */
export function isProblem(state: PrerequisiteState): boolean {
  return state === 'failed' || state === 'unavailable' || state === 'declined';
}

/** Record an outcome. A repeat of the same state and reason is not reported twice. */
export function recordPrerequisite(input: PrerequisiteInput, now: number = Date.now()): PrerequisiteStatus {
  const previous = statuses.get(input.id);
  const status: PrerequisiteStatus = { ...input, at: now };
  statuses.set(input.id, status);
  if (previous && previous.state === status.state && previous.reason === status.reason) return status;
  for (const listener of [...listeners]) {
    try { listener(status); } catch { /* a bad listener must not break the install flow */ }
  }
  return status;
}

export function getPrerequisites(): PrerequisiteStatus[] {
  return [...statuses.values()].sort((a, b) => a.id.localeCompare(b.id));
}

/** The prerequisites that are missing and that AMI could not install. */
export function prerequisiteProblems(): PrerequisiteStatus[] {
  return getPrerequisites().filter((s) => isProblem(s.state));
}

/** Subscribe to state changes. Returns the unsubscribe function. */
export function onPrerequisiteChange(listener: (status: PrerequisiteStatus) => void): () => void {
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}

/** Forget everything (tests; also a new session). */
export function resetPrerequisites(): void {
  statuses.clear();
  listeners.clear();
}

/** One line for the user or the model; the same text on every surface. */
export function describePrerequisite(s: PrerequisiteStatus): string {
  const why = s.reason ? ` (${s.reason})` : '';
  switch (s.state) {
    case 'ok': return `${s.label} is available`;
    case 'installing': return `Installing ${s.label}…`;
    case 'installed': return `Installed ${s.label}`;
    case 'failed': return `${s.label} could not be installed${why}${s.fix ? ` — install it yourself: ${s.fix}` : ''}`;
    case 'declined': return `${s.label} is not installed${why}${s.fix ? ` — to install it: ${s.fix}` : ''}`;
    case 'unavailable': return `${s.label} is not installed and AMI has no installer for this machine${why}${s.fix ? ` — ${s.fix}` : ''}`;
  }
}

/** The install command a person would run for ripgrep on this OS. */
export function ripgrepInstallHint(platform: NodeJS.Platform = process.platform): string {
  switch (platform) {
    case 'darwin': return 'brew install ripgrep';
    case 'win32': return 'winget install BurntSushi.ripgrep.MSVC (or: scoop install ripgrep)';
    default: return 'apt install ripgrep (Debian/Ubuntu), dnf install ripgrep (Fedora), pacman -S ripgrep (Arch), or see https://github.com/BurntSushi/ripgrep#installation';
  }
}
