// Split from send-message.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { normalizePermissionMode, PermissionMode, PERMISSION_MODES } from '../permissions';
import { processSandboxPermissionResponse } from './sandbox-permission-registry';
import { coerceApprove, compactInput, formatTaskCompleted } from './send-message-agent-message';
import type { IdleNotification, IncomingRelay, StructuredMessage, TeamPermissionUpdate } from './send-message-agent-message';

const STRUCTURED_TYPES = new Set([
  'shutdown_request', 'shutdown_response', 'plan_approval_request',
  'plan_approval_response', 'permission_request', 'permission_response',
  'sandbox_permission_request', 'sandbox_permission_response',
  'team_permission_update',
  'task_assignment', 'idle_notification', 'mode_set_request',
  'teammate_terminated',
]);

const IDLE_REASONS = new Set(['available', 'interrupted', 'failed']);
const COMPLETED_STATUSES = new Set(['resolved', 'blocked', 'failed']);
const PERMISSION_BEHAVIORS = new Set(['allow', 'deny', 'ask']);

/**
 * Parse+validate a structured control message from raw content. Returns the
 * typed message, `{ error }` when the discriminator is known but the payload is
 * malformed, or `null` when the content is just plain text.
 */
export function parseStructuredMessage(content: string): StructuredMessage | { error: string } | null {
  let parsed: unknown;
  try { parsed = JSON.parse(content); } catch { return null; }
  if (!parsed || typeof parsed !== 'object') return null;
  const o = parsed as Record<string, unknown>;
  const type = o.type;
  if (typeof type !== 'string' || !STRUCTURED_TYPES.has(type)) return null;
  const requestId = (o.requestId ?? o.request_id);
  // Request-type messages may omit requestId — execute() auto-generates a
  // structured id before queueing (see generateRequestId). Response-type
  // messages MUST echo the id they are answering, so it stays required there.
  const optionalReqId = typeof requestId === 'string' ? requestId : undefined;
  switch (type) {
    case 'shutdown_request':
      return {
        type,
        requestId: optionalReqId,
        reason: typeof o.reason === 'string' ? o.reason : undefined,
        from: typeof o.from === 'string' ? o.from : undefined,
      };
    case 'shutdown_response':
      if (typeof requestId !== 'string') return { error: 'shutdown_response requires a requestId' };
      return {
        type,
        requestId,
        approve: coerceApprove(o),
        reason: typeof o.reason === 'string' ? o.reason : undefined,
        paneId: typeof o.paneId === 'string' ? o.paneId : undefined,
        backendType: typeof o.backendType === 'string' ? o.backendType : undefined,
      };
    case 'plan_approval_request':
      if (typeof o.planContent !== 'string' || !o.planContent.trim()) return { error: 'plan_approval_request requires planContent' };
      return { type, requestId: optionalReqId, planContent: o.planContent, planFilePath: typeof o.planFilePath === 'string' ? o.planFilePath : undefined };
    case 'plan_approval_response': {
      if (typeof requestId !== 'string') return { error: 'plan_approval_response requires a requestId' };
      let permissionMode: PermissionMode | undefined;
      if (o.permissionMode !== undefined) {
        if (typeof o.permissionMode !== 'string') return { error: 'plan_approval_response permissionMode must be a string' };
        const norm = normalizePermissionMode(o.permissionMode);
        if (!norm) return { error: `plan_approval_response permissionMode must be one of: ${PERMISSION_MODES.join(', ')}` };
        permissionMode = norm;
      }
      return { type, requestId, approve: coerceApprove(o), feedback: typeof o.feedback === 'string' ? o.feedback : undefined, permissionMode };
    }
    case 'permission_request': {
      if (typeof o.tool !== 'string') return { error: 'permission_request requires a tool' };
      // The pending tool's arguments the lead is asked to approve — a plain object
      // only (a string/array/primitive is dropped so a malformed `input` can't be
      // forwarded as the args a worker would run).
      const reqInput = (o.input && typeof o.input === 'object' && !Array.isArray(o.input))
        ? (o.input as Record<string, unknown>)
        : undefined;
      return {
        type,
        requestId: optionalReqId,
        tool: o.tool,
        description: typeof o.description === 'string' ? o.description : '',
        toolUseId: typeof o.toolUseId === 'string' ? o.toolUseId : undefined,
        input: reqInput,
      };
    }
    case 'permission_response': {
      if (typeof requestId !== 'string') return { error: 'permission_response requires a requestId' };
      // A resolver-edited tool input must be a plain object (never a string/array/
      // primitive) so a malformed `updatedInput` can't be forwarded as the input a
      // worker runs. A bad shape is ignored rather than fatal (the approve/deny
      // decision still stands).
      const updatedInput = (o.updatedInput && typeof o.updatedInput === 'object' && !Array.isArray(o.updatedInput))
        ? (o.updatedInput as Record<string, unknown>)
        : undefined;
      // Who resolved it: only the explicit enum values are honored; anything else
      // (incl. absent) leaves it undefined → treated as a leader decision.
      const resolvedBy = (o.resolvedBy === 'leader' || o.resolvedBy === 'worker')
        ? o.resolvedBy
        : undefined;
      return {
        type,
        requestId,
        approve: coerceApprove(o),
        feedback: typeof o.feedback === 'string' ? o.feedback : undefined,
        updatedInput,
        resolvedBy,
      };
    }
    case 'sandbox_permission_request': {
      // Accept both AMI's flat `host` and the reference's nested `hostPattern.host` so a
      // cross-framework payload parses identically.
      const hostPattern = (o.hostPattern && typeof o.hostPattern === 'object')
        ? (o.hostPattern as Record<string, unknown>).host
        : undefined;
      const host = typeof o.host === 'string' ? o.host : (typeof hostPattern === 'string' ? hostPattern : undefined);
      if (!host || !host.trim()) return { error: 'sandbox_permission_request requires a host' };
      return { type, requestId: optionalReqId, host };
    }
    case 'sandbox_permission_response': {
      if (typeof requestId !== 'string') return { error: 'sandbox_permission_response requires a requestId' };
      if (typeof o.host !== 'string' || !o.host.trim()) return { error: 'sandbox_permission_response requires a host' };
      // `allow` is the decision key; also accept the reference's `approved` field for
      // cross-framework compatibility. Either may arrive as a boolean or string.
      const allow = o.allow === true || o.allow === 'true' || o.approved === true || o.approved === 'true';
      return { type, requestId, host: o.host, allow };
    }
    case 'team_permission_update': {
      // Accept both AMI's flat shape and the reference's nested permissionUpdate.{rules,behavior}.
      const pu = (o.permissionUpdate && typeof o.permissionUpdate === 'object')
        ? (o.permissionUpdate as Record<string, unknown>)
        : undefined;
      let toolName = typeof o.toolName === 'string' ? o.toolName : undefined;
      let rule = typeof o.rule === 'string' ? o.rule : (typeof o.ruleContent === 'string' ? o.ruleContent : undefined);
      if (pu && Array.isArray(pu.rules) && pu.rules.length > 0) {
        const first = pu.rules[0] as Record<string, unknown>;
        if (!toolName && typeof first.toolName === 'string') toolName = first.toolName;
        if (!rule && typeof first.ruleContent === 'string') rule = first.ruleContent;
      }
      const behavior = typeof o.behavior === 'string' ? o.behavior : (pu && typeof pu.behavior === 'string' ? pu.behavior : undefined);
      if (!toolName || !toolName.trim()) return { error: 'team_permission_update requires a toolName' };
      if (!behavior || !PERMISSION_BEHAVIORS.has(behavior)) {
        return { error: `team_permission_update behavior must be one of: ${[...PERMISSION_BEHAVIORS].join(', ')}` };
      }
      return {
        type,
        toolName,
        behavior: behavior as TeamPermissionUpdate['behavior'],
        rule,
        directoryPath: typeof o.directoryPath === 'string' ? o.directoryPath : undefined,
      };
    }
    case 'task_assignment': {
      if (typeof o.taskId !== 'string' || !o.taskId.trim()) return { error: 'task_assignment requires a taskId' };
      if (typeof o.subject !== 'string' || !o.subject.trim()) return { error: 'task_assignment requires a subject' };
      return {
        type,
        taskId: o.taskId,
        subject: o.subject,
        description: typeof o.description === 'string' ? o.description : undefined,
        assignedBy: typeof o.assignedBy === 'string' ? o.assignedBy : undefined,
      };
    }
    case 'idle_notification': {
      // All fields optional (an idle teammate may report nothing but "I'm idle"),
      // but a PRESENT enum field must be valid — a bad value is rejected with a
      // self-correcting message rather than silently coerced.
      if (o.idleReason !== undefined && (typeof o.idleReason !== 'string' || !IDLE_REASONS.has(o.idleReason))) {
        return { error: `idle_notification idleReason must be one of: ${[...IDLE_REASONS].join(', ')}` };
      }
      if (o.completedStatus !== undefined && (typeof o.completedStatus !== 'string' || !COMPLETED_STATUSES.has(o.completedStatus))) {
        return { error: `idle_notification completedStatus must be one of: ${[...COMPLETED_STATUSES].join(', ')}` };
      }
      return {
        type,
        idleReason: o.idleReason as IdleNotification['idleReason'],
        summary: typeof o.summary === 'string' ? o.summary : undefined,
        completedTaskId: typeof o.completedTaskId === 'string' ? o.completedTaskId : undefined,
        completedStatus: o.completedStatus as IdleNotification['completedStatus'],
        failureReason: typeof o.failureReason === 'string' ? o.failureReason : undefined,
      };
    }
    case 'mode_set_request': {
      if (typeof o.mode !== 'string') return { error: 'mode_set_request requires a mode' };
      const norm = normalizePermissionMode(o.mode);
      if (!norm) return { error: `mode_set_request mode must be one of: ${PERMISSION_MODES.join(', ')}` };
      return { type, mode: norm };
    }
    case 'teammate_terminated':
      // A pure lifecycle notice — every field optional (a bare termination signal
      // carries no `message`). `message` is coerced to a string or dropped.
      return { type, message: typeof o.message === 'string' ? o.message : undefined };
    default:
      return null;
  }
}

/**
 * True when raw content is a structured control-plane message (a known protocol
 * discriminator), as opposed to plain conversational text. Mirrors the reference's
 * teammateMailbox.isStructuredProtocolMessage: such a message must be ROUTED and
 * rendered concisely, never dumped as raw JSON into the model's context — bundling
 * it as opaque text both leaks control-plane noise into the LLM and bypasses its
 * intended handling. Returns true for both a well-formed protocol message and one
 * whose discriminator is recognized but payload is malformed (parseStructuredMessage
 * returns `{ error }`), since either way it is control-plane, not conversation.
 */
export function isStructuredProtocolMessage(content: string): boolean {
  return parseStructuredMessage(content) !== null;
}

/**
 * True when raw content is a permission-DECISION message routed back to a worker —
 * either an ordinary tool `permission_response` OR a `sandbox_permission_response`
 * (per-host network egress). Mirrors the reference's inProcessTeammateHelpers
 * `isPermissionRelatedResponse`, which deliberately special-cases BOTH kinds so a
 * worker that forwarded a permission/sandbox prompt to the lead can recognize the
 * reply and unblock. Distinct from {@link isStructuredProtocolMessage} (true for
 * EVERY control type): this picks out only the two response types a blocked worker
 * is waiting on, so the drain can prioritize them (see {@link drainMailboxPrioritized}).
 */
export function isPermissionRelatedResponse(content: string): boolean {
  const m = parseStructuredMessage(content);
  if (!m || 'error' in m) return false;
  return m.type === 'permission_response' || m.type === 'sandbox_permission_response';
}

/**
 * A brief, one-line summary of a shutdown message with a distinct format per state
 * (request / approved / rejected), for inbox/queue listings and concise relay into
 * context. Returns null when the content is not a shutdown message. Mirrors the reference
 * Code's ShutdownMessage.getShutdownMessageSummary; `from` (the envelope sender) is
 * woven into the summary the way the reference reads it off the payload.
 */
export function getShutdownMessageSummary(content: string, from?: string): string | null {
  const parsed = parseStructuredMessage(content);
  if (!parsed || 'error' in parsed) return null;
  if (parsed.type === 'shutdown_request') {
    // Prefer the self-describing payload `from` (set at send time) over the
    // envelope sender so the summary names the requester even when read off a
    // relayed/forwarded copy. Mirrors the reference reading `from` off the payload.
    const requester = parsed.from ?? from;
    const who = requester ? ` from ${requester}` : '';
    return `[Shutdown Request${who}]${parsed.reason ? ` ${parsed.reason}` : ''}`;
  }
  if (parsed.type === 'shutdown_response') {
    if (parsed.approve) {
      // Teardown-routing hint so the lead knows which backend/pane to reclaim.
      const teardown = parsed.backendType || parsed.paneId
        ? ` (teardown: ${[parsed.backendType, parsed.paneId].filter(Boolean).join(' ')})`
        : '';
      return `[Shutdown Approved]${from ? ` ${from} is now exiting` : ''}${teardown}`;
    }
    // Rejection carries the required reason plus the non-fatal fallback boundary
    // ("continue working; request again later") so a requester reading the queue
    // knows the worker declined and how to proceed. Mirrors ShutdownRejectedDisplay.
    const reasonTag = parsed.reason ? `: ${parsed.reason}` : '';
    return `[Shutdown Rejected]${from ? ` ${from}` : ''}${reasonTag} — teammate is continuing to work; you may request shutdown again later`;
  }
  return null;
}

/**
 * A concise, human/model-readable one-line summary of any structured control
 * message, used to relay it into context WITHOUT exposing the raw JSON. Returns
 * null for plain text or a malformed protocol payload (nothing meaningful to
 * summarize). Shutdown messages delegate to getShutdownMessageSummary so the
 * per-state wording stays single-sourced.
 */
export function summarizeStructuredMessage(content: string, from?: string): string | null {
  const m = parseStructuredMessage(content);
  if (!m || 'error' in m) return null;
  switch (m.type) {
    case 'shutdown_request':
    case 'shutdown_response':
      return getShutdownMessageSummary(content, from);
    case 'plan_approval_request':
      return `[Plan Approval Request]${m.planFilePath ? ` (${m.planFilePath})` : ''} — teammate submitted a plan for review`;
    case 'plan_approval_response':
      return m.approve
        ? `[Plan Approved] You can now proceed with implementation${m.permissionMode ? ` (mode: ${m.permissionMode})` : ''}`
        // Default guidance when a plan is rejected with empty/missing feedback, so
        // the teammate always has an actionable next step (mirrors the reference's
        // PlanApprovalMessage: `[Plan Rejected] ${feedback || 'Please revise your plan'}`).
        : `[Plan Rejected] ${m.feedback || 'Please revise your plan'} — revise and call ExitPlanMode again`;
    case 'permission_request': {
      // Surface the pending tool's args (compact one-line projection) so the lead
      // sees WHAT it is approving, not just which tool. Mirrors the reference showing the
      // request `input` in the leader's permission prompt.
      const argTag = m.input ? ` args: ${compactInput(m.input)}` : '';
      return `[Permission Request] tool "${m.tool}"${m.description ? `: ${m.description}` : ''}${argTag}`;
    }
    case 'permission_response': {
      const edited = m.updatedInput ? ' (input edited by approver)' : '';
      const byTag = m.resolvedBy === 'worker' ? ' (resolved by worker)' : '';
      if (m.approve) return `[Permission Granted]${edited}${byTag}`;
      // Default a missing rejection feedback to actionable guidance so the worker
      // always has a next step, mirroring the reference's feedback fallback.
      return `[Permission Denied] ${m.feedback || 'request refused by the team lead'}${byTag}`;
    }
    case 'sandbox_permission_request':
      return `[Sandbox Egress Request]${from ? ` from ${from}` : ''} — approve outbound network access to host "${m.host}"?`;
    case 'sandbox_permission_response':
      return `[Sandbox Egress ${m.allow ? 'Granted' : 'Denied'}] host "${m.host}"`;
    case 'team_permission_update': {
      const scope = m.directoryPath ? ` in ${m.directoryPath}` : '';
      const ruleTag = m.rule ? ` (${m.rule})` : '';
      return `[Team Permission Update] ${m.behavior} "${m.toolName}"${ruleTag}${scope}`;
    }
    case 'task_assignment':
      return `[Task Assigned] #${m.taskId} - ${m.subject}`;
    case 'idle_notification': {
      const parts: string[] = [];
      if (m.completedTaskId) parts.push(`#${m.completedTaskId} ${m.completedStatus ?? 'completed'}`);
      if (m.failureReason) parts.push(`failed: ${m.failureReason}`);
      if (m.summary) parts.push(m.summary);
      const whoIdle = from ? ` ${from}` : '';
      const reason = m.idleReason ? ` (${m.idleReason})` : '';
      return `[Teammate Idle${whoIdle}]${reason}${parts.length ? ` — ${parts.join(' · ')}` : ''}`;
    }
    case 'mode_set_request':
      return `[Mode Set Request]${from ? ` from ${from}` : ''} → ${m.mode}`;
    case 'teammate_terminated':
      return `[Teammate Terminated]${from ? ` ${from}` : ''}${m.message ? ` — ${m.message}` : ''}`;
  }
}

/**
 * Compact, per-message-type natural-language PROJECTION of a send_message call for
 * the permission auto-classifier. Mirrors the reference's SendMessageTool
 * `toAutoClassifierInput`: the classifier that decides whether a send is auto-
 * allowable should see a short, intent-revealing phrase ("shutdown_request to X",
 * "plan_approval approve to X") rather than a raw JSON control blob (which both
 * bloats the classifier input and lets a crafted payload obscure intent). Plain
 * text projects as `to <recipient>: <text>`; a structured control message projects
 * to a terse `<type> <decision?> <recipient-or-id>` phrase. Distinct from
 * {@link summarizeStructuredMessage} (human/model-facing inbox wording with "[...]"
 * tags) — this is the classifier-facing projection keyed on the OUTBOUND `to`.
 */
export function toAutoClassifierInput(content: string, to: string): string {
  const m = parseStructuredMessage(content);
  if (!m || 'error' in m) return `to ${to}: ${content}`;
  switch (m.type) {
    case 'shutdown_request':
      return `shutdown_request to ${to}`;
    case 'shutdown_response':
      return `shutdown_response ${m.approve ? 'approve' : 'reject'} ${m.requestId}`;
    case 'plan_approval_request':
      return `plan_approval_request to ${to}`;
    case 'plan_approval_response':
      return `plan_approval ${m.approve ? 'approve' : 'reject'} to ${to}`;
    case 'permission_request':
      return `permission_request "${m.tool}" to ${to}`;
    case 'permission_response':
      return `permission_response ${m.approve ? 'grant' : 'deny'} ${m.requestId}`;
    case 'sandbox_permission_request':
      return `sandbox_permission_request host "${m.host}" to ${to}`;
    case 'sandbox_permission_response':
      return `sandbox_permission_response ${m.allow ? 'allow' : 'deny'} host "${m.host}"`;
    case 'team_permission_update':
      return `team_permission_update ${m.behavior} "${m.toolName}" to ${to}`;
    case 'task_assignment':
      return `task_assignment #${m.taskId} to ${to}`;
    case 'idle_notification':
      return `idle_notification to ${to}`;
    case 'mode_set_request':
      return `mode_set_request ${m.mode} to ${to}`;
    case 'teammate_terminated':
      return `teammate_terminated to ${to}`;
  }
}

/**
 * Ordered receive-side router: given a raw mailbox message, decide whether it is
 * relayed into the consumer's context and, if so, as what concise body. Mirrors
 * the reference's UserTeammateMessage ordered dispatch so a raw control-plane JSON
 * blob is never fed to the model. Resolution order (first match wins):
 *  1. `teammate_terminated` (Claude-compatible exit notice) → dropped (handled by
 *     the process layer, never surfaced as chatter).
 *  2. an APPROVED `shutdown_response` → dropped (the teammate is exiting; the
 *     approval is processed silently, mirroring the reference's isShutdownApproved pre-filter).
 *  3. `idle_notification` → a terse `✓ Completed task #id` line when it carries a
 *     completed task (AMI folds the reference's separate `task_completed` into
 *     idle_notification's `completedTaskId`), otherwise dropped (silent "I'm idle").
 *  4. any other structured control message → its concise summary (never raw JSON).
 *  5. a Claude-compatible `task_completed` message (not part of AMI's own union,
 *     but a cross-framework peer may emit it) → the same terse completion line.
 *  6. plain conversational text → relayed verbatim.
 */
export function relayIncomingMessage(content: string, from?: string): IncomingRelay {
  // Probe for a JSON discriminator covering BOTH AMI's structured protocol and
  // Claude-compatible lifecycle types a cross-framework peer may emit.
  let type: string | undefined;
  let obj: Record<string, unknown> | undefined;
  try {
    const p = JSON.parse(content);
    if (p && typeof p === 'object') {
      obj = p as Record<string, unknown>;
      if (typeof obj.type === 'string') type = obj.type;
    }
  } catch { /* plain conversational text */ }

  if (type === 'teammate_terminated') return { drop: true };

  const parsed = parseStructuredMessage(content);
  if (parsed && !('error' in parsed)) {
    if (parsed.type === 'shutdown_response' && parsed.approve) return { drop: true };
    // A sandbox egress decision is APPLIED by the worker's poll: record the
    // leader's grant in the session-scoped registry (so the worker's next
    // sandboxed command can reach the host) and drop it — it is machinery, not
    // conversational text. The request direction (seen by the leader) still
    // summarizes below. Wires the U022 transport to the U117 grant registry.
    if (parsed.type === 'sandbox_permission_response') {
      processSandboxPermissionResponse({ requestId: parsed.requestId, host: parsed.host, allow: parsed.allow });
      return { drop: true };
    }
    if (parsed.type === 'idle_notification') {
      if (parsed.completedTaskId) {
        return { drop: false, text: formatTaskCompleted(parsed.completedTaskId, parsed.summary) };
      }
      return { drop: true };
    }
    return { drop: false, text: summarizeStructuredMessage(content, from) ?? content };
  }

  if (type === 'task_completed' && obj) {
    const taskId = typeof obj.taskId === 'string' ? obj.taskId : undefined;
    const subject = typeof obj.taskSubject === 'string'
      ? obj.taskSubject
      : (typeof obj.subject === 'string' ? obj.subject : undefined);
    return { drop: false, text: formatTaskCompleted(taskId, subject) };
  }
  // A malformed/foreign idle_notification JSON (rejected by AMI's parser) is still
  // a silent lifecycle signal, never relayed as raw JSON.
  if (type === 'idle_notification') return { drop: true };

  return { drop: false, text: content };
}
