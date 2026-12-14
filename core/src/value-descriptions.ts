/**
 * What each value of AMI's user-facing enumerations means. The generated reference
 * (`ami --introspect` → `documentation.values`, rendered on the website's /docs)
 * reads these; so can anything else that has to explain a value. Every map is keyed
 * by its whole enumeration, so a value added without a description does not compile.
 *
 * Enumerations described elsewhere are not repeated here: thinking levels
 * (THINKING_LEVEL_DESCRIPTIONS), themes (THEME_LABELS), output styles (common's
 * BUILTIN_DESCRIPTIONS) and hook events (getHookEventMetadata).
 */
import type { PermissionMode } from './permission-modes';
import type { ExitReason } from './types-provider-config';
import type { EngineEvent } from './types-engine-event';
import type { InputFormat, NotificationChannel, OutputFormat } from './types-transcript-meta';
import type { McpTransport } from './mcp/client-mcp-elicitation-request';
import type { HookConfigType } from './hooks-session-context';
import type { SettingsTier } from './settings-guard-validate-managed-policy-values';

export const PERMISSION_MODE_DESCRIPTIONS: Record<PermissionMode, string> = {
  ask: 'Asks before each tool call that no rule allows. The default in the interactive interface.',
  auto: 'Runs without asking, but screens every call for risk and prompt injection and blocks the ones it judges risky.',
  'auto-allow': 'Runs every tool call without asking, except calls blocked by a deny rule, a hardline rule or a sensitive-path check. --yolo selects it.',
  'deny-all': 'Refuses every tool call that changes something unless an allow rule permits it; read-only tools still run. The default for --prompt runs.',
  acceptEdits: 'Accepts file edits without asking and asks before anything else.',
  bypassPermissions: 'Runs tool calls without asking, while still applying deny and ask rules, the hardline rules and the safety classifier.',
  plan: 'Reads and plans without changing anything: tools that modify files or run commands are refused.',
};

export const EXIT_REASON_DESCRIPTIONS: Record<ExitReason, string> = {
  completed: 'The model finished its answer.',
  max_turns: 'The turn limit (--max-turns) was reached.',
  error: 'An error ended the run.',
  abort: 'The run was interrupted (Ctrl+C, a signal, or an abort from the caller).',
  session_timeout: 'The session time limit was reached.',
  max_steps: 'The tool-call step limit (--max-steps) was reached; the model was asked to summarize and no more tools ran.',
  budget_exceeded: 'The cost budget (maxBudgetUsd) or the prompt\'s output-token budget was used up.',
  hook_denied: 'A userPromptSubmit hook refused the prompt, so no model call was made.',
  superinference_stop: 'The SuperInference stop policy ended the run; the stop reason says why (confidence counts as success).',
  consecutive_errors: 'Too many turns in a row had only failing tool calls.',
  escalation_terminate: 'The guardrails blocked too many consecutive actions and ended the session.',
  no_edit_stall: 'A run that has to change files kept working without making any edit.',
  keepalive_exhausted: 'A run that has to change files kept answering with text only after repeated reminders.',
  context_too_small: 'The model\'s context window cannot hold the prompt, even after compaction.',
  usage_limit_watchdog: 'A usage-limit reset is further away than the run is allowed to wait.',
};

export const ENGINE_EVENT_DESCRIPTIONS: Record<EngineEvent['type'], string> = {
  text_delta: 'A piece of the assistant\'s reply as it streams.',
  thinking_delta: 'A piece of the model\'s reasoning as it streams.',
  tool_call_generating: 'The model is writing the arguments of a tool call (streamed).',
  tool_use_start: 'A tool call starts, with its name and input.',
  tool_use_progress: 'Progress of a running tool call: output so far, elapsed time and line count.',
  tool_use_result: 'A tool call finished, with its output and whether it failed.',
  turn_complete: 'A model turn finished, with its text, tool calls and finish reason.',
  usage_update: 'Updated token and cost totals.',
  error: 'An error message.',
  retry_attempt: 'A failed request is retried, with the attempt number, delay and cause.',
  error_classified: 'An error was classified (rate limit, authentication, network, …), with whether it will be retried.',
  provider_changed: 'The provider or model changed, for example on a fallback, with the reason.',
  checkpoint_created: 'Files were snapshotted before a change, so it can be undone.',
  analytics_summary: 'Counters collected during the turn.',
  superinference_state: 'The SuperInference belief state after a step (value, entropy, expected information gain) and its stop verdict.',
  suggest_file_save: 'A long reply that could be saved to a file, with a suggested path.',
  user_question: 'The model asks the user a question, with the options to choose from.',
  session_title: 'The session got a title.',
  session_init: 'First event of a session: id, working directory, model, permission mode, tools, MCP servers and version.',
  memory_warning: 'Memory use crossed a warning level, with recovery steps.',
  plan_mode_changed: 'Plan mode was turned on or off.',
  task_updated: 'A tracked task changed status.',
  skill_activated: 'A skill was loaded, by the model or by the user.',
  subagent_start: 'A subagent started, with its prompt, type and model.',
  subagent_progress: 'What a running subagent is doing, with its token usage so far.',
  subagent_result: 'A subagent finished, with its status, summary and usage.',
  todo_update: 'The todo list changed.',
  mcp_resource_update: 'An MCP server reported that a resource, or its resource list, changed.',
  mcp_polling_update: 'A polled MCP tool returned new output.',
  mcp_connection_changed: 'An MCP server connection was lost, recovered or given up on.',
  external_import_blocked: 'An instruction file imported files outside the workspace; those imports were left out.',
  peer_message: 'A message from a teammate agent arrived.',
  background_task_complete: 'A background task (shell command, agent or monitor) finished, failed or was stopped.',
  hook_response: 'A hook ran, with its outcome and output.',
  max_turns_reached: 'The turn limit was reached.',
  classifier_checking: 'The safety classifier started or finished checking a tool call.',
  skill_improvement: 'A possible improvement to a skill was detected, or the user answered the suggestion.',
  agent_turn_stop: 'A teammate agent stopped its turn and filed a report.',
  done: 'Last event of a run: the number of turns and the exit reason.',
};

export const OUTPUT_FORMAT_DESCRIPTIONS: Record<OutputFormat, string> = {
  json: 'One JSON object when the run ends: the response, exit reason, exit code and usage.',
  jsonl: 'One JSON object per line for every engine event, as it happens.',
  text: 'The final response as plain text.',
  streamlined: 'The final response in full, with each tool call reduced to a one-line summary and reasoning left out.',
};

export const INPUT_FORMAT_DESCRIPTIONS: Record<InputFormat, string> = {
  text: 'One prompt, from --prompt or standard input.',
  'stream-json': 'A session driven over standard input: one JSON message per line.',
};

export const NOTIFICATION_CHANNEL_DESCRIPTIONS: Record<NotificationChannel, string> = {
  auto: 'Desktop notifications over D-Bus where available, otherwise the best mechanism for the detected terminal.',
  dbus: 'Linux desktop notifications over D-Bus.',
  iterm2: 'Notifications in iTerm2.',
  iterm2_with_bell: 'Notifications in iTerm2, plus the terminal bell.',
  kitty: 'Notifications in kitty.',
  ghostty: 'Notifications in Ghostty.',
  terminal_bell: 'The terminal bell only.',
  off: 'No notifications.',
};

export const MCP_TRANSPORT_DESCRIPTIONS: Record<McpTransport, string> = {
  stdio: 'Starts the server as a local process and talks to it over standard input and output.',
  sse: 'Connects to a remote server over HTTP with server-sent events.',
  http: 'Connects to a remote server over streamable HTTP.',
  ws: 'Connects to a server over WebSocket.',
  wss: 'Connects to a server over WebSocket with TLS.',
  inprocess: 'A server that runs inside AMI itself; not configurable by users.',
};

export const HOOK_CONFIG_TYPE_DESCRIPTIONS: Record<HookConfigType, string> = {
  command: 'Runs a shell command; the event arrives as JSON on standard input and the exit code decides the outcome.',
  prompt: 'Asks a model a single question about the event; it answers whether the action may go ahead.',
  http: 'Sends the event as JSON to a URL; the response decides the outcome.',
  agent: 'Runs a subagent that can use tools and read the transcript before deciding, for example whether work is really finished.',
};

export const SETTINGS_TIER_DESCRIPTIONS: Record<SettingsTier, string> = {
  plugin: 'Defaults contributed by installed plugins; every other layer overrides them.',
  managed: 'The administrator\'s managed settings file. Policy keys are read only from here.',
  global: 'Your user settings, ~/.ami/config.json.',
  project: 'The project\'s shared settings, .ami/config.json.',
  local: 'Your personal settings for the project, .ami/config.local.json (kept out of git).',
  flag: 'A settings file passed with --settings.',
  env: 'Environment variables.',
  cli: 'Command-line flags.',
};
