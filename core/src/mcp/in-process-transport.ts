/**
 * in-process-transport.ts — the contract for a bidirectional, in-process MCP
 * transport. AMI ships only the interface; the embedding host supplies the pair.
 *
 * Parity with the reference's `services/mcp/InProcessTransport.ts` (the linked
 * client/server transport pair) and `SdkControlTransport.ts` (in-process / SDK
 * control transport): two linked {@link InProcessTransport} objects where `send()`
 * on one delivers to the other's `onmessage`, so an MCP server and client can run
 * in the SAME process with zero subprocess/socket overhead. This enables lightweight
 * in-process MCP hosting and subprocess-free deterministic testing of the MCP wire.
 *
 * A pair implementing this contract is expected to provide three guarantees:
 *   1. `send()` delivers via `queueMicrotask` (NOT synchronously), deliberately
 *      breaking the call stack so a synchronous request→response round-trip between
 *      the two linked ends never overflows stack depth (InProcessTransport.ts:L32-34).
 *   2. `close()` propagates SYMMETRICALLY and exactly-once: it marks itself closed,
 *      fires its own `onclose`, then flips the peer's closed flag and fires the
 *      peer's `onclose` — but only if the peer had not already closed, so closing
 *      either end tears both down once (InProcessTransport.ts:L37-48).
 *   3. `send()` after close throws `'Transport is closed'`, a closed-state guard
 *      (InProcessTransport.ts:L27-29, SdkControlTransport.ts:L75-77/L121-123).
 */

/**
 * The minimal transport surface an {@link McpClient} drives for an in-process MCP
 * server: lifecycle (`start`/`close`), outbound `send`, and inbound callbacks
 * (`onmessage`/`onclose`/`onerror`). Intentionally a structural subset of the MCP
 * SDK `Transport` interface so a linked pair can bridge a client and a server with
 * no process boundary. `closed` lets a caller guard a send without catching a throw.
 */
export interface InProcessTransport {
  /** Delivered a message sent by the peer end. */
  onmessage?: (message: unknown) => void;
  /** Fired exactly once when either end closes the pair. */
  onclose?: () => void;
  /** Fired when a delivery callback throws (never crashes the microtask). */
  onerror?: (error: Error) => void;
  /** Whether this end has been closed. */
  readonly closed: boolean;
  /** Begin accepting messages. A no-op for the in-process pair (no handshake). */
  start(): Promise<void>;
  /** Deliver `message` to the peer's `onmessage` on a fresh microtask. Throws when closed. */
  send(message: unknown): Promise<void>;
  /** Close this end and (exactly once) the peer. Idempotent. */
  close(): Promise<void>;
}
