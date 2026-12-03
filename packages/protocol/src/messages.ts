// Wire protocol v1: constants and message shapes shared by the broker and the SDK.
//
// Framing: newline-delimited UTF-8 JSON. One JSON object per frame, frames separated by
// byte 0x0A. Requests carry a client-chosen string `id`; each response echoes it.
// Payload bytes travel as standard base64 strings.
//
// Durability (Step 7): a broker started with a data directory answers with DISTINCT durable
// outcomes, sent only after the journal write and sync succeeded: "declare_confirmed",
// "bind_confirmed", "confirmed" (publish) and "ack_confirmed" (acknowledge). A broker without a
// data directory keeps answering "declared", "bound", "enqueued" and "accepted", which mean only
// that volatile state changed. The two sets never mix, so a response's kind says which guarantee
// it carries. Like the other additions to v1 this adds outcomes without a version bump (no
// released client exists); a client built before it treats a durable broker's answers as a
// protocol violation, so run the matching SDK.

// Heartbeats (Step 6) follow the same policy: connection-level "ping"/"pong" frames were added to
// v1 without a version bump. They are sent automatically, with no negotiation, so a client that
// neither answers nor sends other traffic is closed after the broker's idle interval plus grace.
// See the README for what raw clients must do.
//
// Compatibility rule: PROTOCOL_VERSION is the only version. A request whose "v" differs is
// refused with unsupported_version. Step 5 added response outcomes (claim: "at_limit";
// publish: "rejected") and a delivery field ("redelivered") WITHOUT bumping the version,
// because broker and SDK are developed and shipped together and no released client exists.
// Once a client can outlive its broker, a new response outcome needs a version bump or
// negotiation, since an old client treats an unknown outcome as a protocol violation.

export const PROTOCOL_VERSION = 1;

/** Max bytes in one frame, excluding the terminating newline. Applies in both directions. */
export const MAX_FRAME_BYTES = 512 * 1024;

/**
 * Max raw payload bytes per message. Base64 inflates this to about 349,528 characters,
 * which leaves roughly 175 KB of the frame limit for the JSON envelope (a few hundred
 * bytes in practice), so a maximum-size delivery response always fits in one frame.
 */
export const MAX_PAYLOAD_BYTES = 256 * 1024;

/** Max UTF-8 bytes for a queue name, routing key or delivery ID. */
export const MAX_NAME_BYTES = 255;

/** Max characters in a request ID. */
export const MAX_REQUEST_ID_LENGTH = 64;

export const OPERATIONS = ["declareQueue", "bind", "publish", "claim", "acknowledge"] as const;
export type Operation = (typeof OPERATIONS)[number];

/** A validated request with payload bytes already decoded. */
export type Request =
  | { readonly op: "declareQueue"; readonly queue: string }
  | { readonly op: "bind"; readonly queue: string; readonly routingKey: string }
  | { readonly op: "publish"; readonly routingKey: string; readonly payload: Uint8Array }
  | { readonly op: "claim"; readonly queue: string }
  | { readonly op: "acknowledge"; readonly queue: string; readonly deliveryId: string };

/**
 * Stable error codes. Codes marked fatal close the connection after the error is sent;
 * all others leave it open.
 *
 * - malformed_frame: not valid UTF-8 / JSON / a JSON object (id is null)
 * - unsupported_version: `v` is not a version this broker speaks
 * - unknown_operation: `op` is not one of OPERATIONS
 * - invalid_request: missing, extra or badly typed fields, bad base64, bad names or id
 * - payload_too_large: payload exceeds MAX_PAYLOAD_BYTES
 * - frame_too_large (fatal): a frame, terminated or not, exceeded MAX_FRAME_BYTES (id is null)
 * - unknown_queue: the named queue has not been declared
 * - internal_error: unexpected broker fault
 */
export const ERROR_CODES = [
  "malformed_frame",
  "unsupported_version",
  "unknown_operation",
  "invalid_request",
  "payload_too_large",
  "frame_too_large",
  "unknown_queue",
  "internal_error",
] as const;
export type ErrorCode = (typeof ERROR_CODES)[number];

/**
 * Why a publish was refused. All mean nothing was recorded and no capacity was used.
 * "record_size": durable mode only; the message and its destination names would not fit in one
 * journal record (more destinations than the record limit allows).
 * "disk_space": durable mode only; free disk space is below the broker's reserve. Acknowledgements
 * are still accepted, and publishing works again once space is freed (workers acknowledging and
 * the journal compacting).
 */
export const REJECT_REASONS = ["copy_budget", "byte_budget", "record_size", "disk_space"] as const;
export type RejectReason = (typeof REJECT_REASONS)[number];

/** Result bodies as they appear on the wire (payload is base64). */
export type WireResult =
  | { readonly kind: "declared" }
  | { readonly kind: "bound" }
  | { readonly kind: "enqueued"; readonly messageId: string; readonly queues: readonly string[] }
  // Durable mode only. Each is sent after the record is on disk and synced.
  | { readonly kind: "declare_confirmed" }
  | { readonly kind: "bind_confirmed" }
  | { readonly kind: "confirmed"; readonly messageId: string; readonly queues: readonly string[] }
  | { readonly kind: "ack_confirmed" }
  | { readonly kind: "unroutable" }
  | { readonly kind: "rejected"; readonly reason: RejectReason }
  | {
      readonly kind: "delivery";
      readonly queue: string;
      readonly messageId: string;
      readonly deliveryId: string;
      readonly payload: string;
      /** true guarantees an earlier attempt existed; false guarantees nothing. */
      readonly redelivered: boolean;
    }
  | { readonly kind: "empty" }
  | { readonly kind: "at_limit" }
  | { readonly kind: "accepted" }
  | { readonly kind: "stale" };

export interface OkResponse {
  readonly v: typeof PROTOCOL_VERSION;
  readonly id: string;
  readonly ok: true;
  readonly result: WireResult;
}

export interface ErrorResponse {
  readonly v: typeof PROTOCOL_VERSION;
  /** null when the request could not be correlated (for example malformed_frame). */
  readonly id: string | null;
  readonly ok: false;
  readonly error: { readonly code: ErrorCode; readonly message: string };
}

export type Response = OkResponse | ErrorResponse;
