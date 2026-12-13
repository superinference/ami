// Thinking blocks of a streamed response, kept so they can be sent back within the
// assistant trajectory (the reference keeps them for the turn, its tool_result and
// the following assistant message). Only COMPLETE blocks are kept: a signed thinking
// block or a redacted one. A block cut off before its signature (an interrupted or
// failed stream) would be rejected as modified, so it is dropped.
import type { AssistantMessage, Message, StreamChunk, ThinkingBlock } from './types';

/** Collects the thinking blocks of one streamed response from its thinking_delta chunks. */
export class ThinkingBlockAccumulator {
  private readonly order: string[] = [];
  private readonly byId = new Map<string, ThinkingBlock>();

  add(chunk: StreamChunk): void {
    if (chunk.type !== 'thinking_delta' || chunk.thinkingBlockId === undefined) return;
    let block = this.byId.get(chunk.thinkingBlockId);
    if (!block) {
      block = { text: '' };
      this.byId.set(chunk.thinkingBlockId, block);
      this.order.push(chunk.thinkingBlockId);
    }
    if (chunk.redactedData) {
      block.redactedData = chunk.redactedData;
      return;
    }
    if (chunk.text) block.text += chunk.text;
    if (chunk.signature) block.signature = chunk.signature;
  }

  /** The complete blocks, in stream order. */
  blocks(): ThinkingBlock[] {
    const out: ThinkingBlock[] = [];
    for (const id of this.order) {
      const b = this.byId.get(id)!;
      if (b.redactedData) out.push({ text: '', redactedData: b.redactedData });
      else if (b.signature) out.push({ text: b.text, signature: b.signature });
    }
    return out;
  }
}

/** An AI SDK assistant reasoning part carrying an Anthropic signature or redacted data. */
export interface ReasoningPart { type: 'reasoning'; text: string; providerOptions: { anthropic: Record<string, string> } }

/**
 * The AI SDK reasoning parts to send for an assistant message, or [] when none may be
 * sent: the request must carry thinking for `thinkingModel` (undefined = no thinking),
 * the message must come from that same model (signatures are model-bound), and it must
 * have text or a tool call (a thinking-only message is never sent with its thinking).
 */
export function thinkingPartsFor(
  msg: AssistantMessage,
  thinkingModel: string | undefined,
): ReasoningPart[] {
  if (!thinkingModel || !msg.thinking?.length || msg.model !== thinkingModel) return [];
  if (!msg.content?.trim() && !msg.tool_calls?.length) return [];
  return msg.thinking.flatMap((b): ReasoningPart[] => {
    if (b.redactedData) return [{ type: 'reasoning' as const, text: '', providerOptions: { anthropic: { redactedData: b.redactedData } } }];
    if (b.signature) return [{ type: 'reasoning' as const, text: b.text, providerOptions: { anthropic: { signature: b.signature } } }];
    return [];
  });
}

/** The message without its thinking blocks (what is persisted to disk). */
export function withoutThinking(msg: Message): Message {
  if (msg.role !== 'assistant' || msg.thinking === undefined) return msg;
  const { thinking: _dropped, ...rest } = msg;
  return rest;
}
