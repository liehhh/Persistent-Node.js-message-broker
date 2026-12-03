import { encodeFrame } from "./frame.ts";
import {
  ERROR_CODES,
  MAX_NAME_BYTES,
  MAX_PAYLOAD_BYTES,
  MAX_REQUEST_ID_LENGTH,
  OPERATIONS,
  PROTOCOL_VERSION,
  REJECT_REASONS,
  type RejectReason,
  type ErrorCode,
  type Operation,
  type Request,
  type Response,
  type WireResult,
} from "./messages.ts";

const MAX_PAYLOAD_BASE64_CHARS = 4 * Math.ceil(MAX_PAYLOAD_BYTES / 3);
const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export type ParsedRequest =
  | { readonly ok: true; readonly id: string; readonly request: Request }
  | { readonly ok: false; readonly id: string | null; readonly code: ErrorCode; readonly message: string };

const FIELDS: Record<Operation, readonly string[]> = {
  declareQueue: ["queue"],
  bind: ["queue", "routingKey"],
  publish: ["routingKey", "payload"],
  claim: ["queue"],
  acknowledge: ["queue", "deliveryId"],
};

function fail(id: string | null, code: ErrorCode, message: string): ParsedRequest {
  return { ok: false, id, code, message };
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isName(value: unknown, allowEmpty: boolean): value is string {
  return typeof value === "string" && (allowEmpty || value.length > 0) && Buffer.byteLength(value, "utf8") <= MAX_NAME_BYTES;
}

/** Canonical-looking standard base64: alphabet, padding only at the end, length a multiple of 4. */
function isBase64(value: string): boolean {
  return value.length % 4 === 0 && /^[A-Za-z0-9+/]*={0,2}$/.test(value);
}

/**
 * Validates one request frame completely before anything touches the core: UTF-8, JSON,
 * request ID, version, operation, exact field set, field types and limits, and payload.
 */
export function parseRequestFrame(frame: Uint8Array): ParsedRequest {
  const value = decodeJson(frame);
  if (value === undefined) return fail(null, "malformed_frame", "frame is not valid UTF-8 JSON");
  return parseRequestValue(value);
}

/** UTF-8 + JSON decode. Returns undefined when the bytes are not valid. */
function decodeJson(frame: Uint8Array): unknown {
  try {
    return JSON.parse(utf8.decode(frame));
  } catch {
    return undefined;
  }
}

function parseRequestValue(value: unknown): ParsedRequest {
  if (!isPlainObject(value)) return fail(null, "malformed_frame", "frame must be a JSON object");

  const rawId = value["id"];
  const id = typeof rawId === "string" && rawId.length >= 1 && rawId.length <= MAX_REQUEST_ID_LENGTH ? rawId : null;
  if (id === null) return fail(null, "invalid_request", `id must be a string of 1-${MAX_REQUEST_ID_LENGTH} characters`);

  if (value["v"] !== PROTOCOL_VERSION) {
    return fail(id, "unsupported_version", `supported protocol version: ${PROTOCOL_VERSION}`);
  }

  const op = value["op"];
  if (typeof op !== "string" || !(OPERATIONS as readonly string[]).includes(op)) {
    return fail(id, "unknown_operation", `op must be one of: ${OPERATIONS.join(", ")}`);
  }
  const operation = op as Operation;

  const allowed = new Set(["v", "id", "op", ...FIELDS[operation]]);
  for (const key of Object.keys(value)) {
    if (!allowed.has(key)) return fail(id, "invalid_request", `unexpected field: ${JSON.stringify(key)}`);
  }

  const queue = value["queue"];
  const routingKey = value["routingKey"];
  const queueOk = isName(queue, false);
  const keyOk = isName(routingKey, true);
  const nameError = (field: string) =>
    fail(id, "invalid_request", `${field} must be a string of at most ${MAX_NAME_BYTES} UTF-8 bytes`);

  switch (operation) {
    case "declareQueue":
    case "claim":
      if (!queueOk) return nameError("queue (non-empty)");
      return { ok: true, id, request: { op: operation, queue } };
    case "bind":
      if (!queueOk) return nameError("queue (non-empty)");
      if (!keyOk) return nameError("routingKey");
      return { ok: true, id, request: { op: "bind", queue, routingKey } };
    case "acknowledge": {
      const deliveryId = value["deliveryId"];
      if (!queueOk) return nameError("queue (non-empty)");
      if (!isName(deliveryId, false)) return nameError("deliveryId (non-empty)");
      return { ok: true, id, request: { op: "acknowledge", queue, deliveryId } };
    }
    case "publish": {
      const payload = value["payload"];
      if (!keyOk) return nameError("routingKey");
      if (typeof payload !== "string") return fail(id, "invalid_request", "payload must be a base64 string");
      if (payload.length > MAX_PAYLOAD_BASE64_CHARS) {
        return fail(id, "payload_too_large", `payload exceeds ${MAX_PAYLOAD_BYTES} bytes`);
      }
      if (!isBase64(payload)) return fail(id, "invalid_request", "payload is not valid base64");
      const bytes = Buffer.from(payload, "base64");
      if (bytes.length > MAX_PAYLOAD_BYTES) {
        return fail(id, "payload_too_large", `payload exceeds ${MAX_PAYLOAD_BYTES} bytes`);
      }
      return { ok: true, id, request: { op: "publish", routingKey, payload: new Uint8Array(bytes) } };
    }
  }
}

/** Builds a request frame. Throws RangeError if a limit would be exceeded. */
export function encodeRequestFrame(id: string, request: Request): Buffer {
  const { op, ...fields } = request;
  const wire: Record<string, unknown> = { v: PROTOCOL_VERSION, id, op, ...fields };
  if (request.op === "publish") {
    if (request.payload.byteLength > MAX_PAYLOAD_BYTES) {
      throw new RangeError(`payload exceeds ${MAX_PAYLOAD_BYTES} bytes`);
    }
    wire["payload"] = Buffer.from(request.payload.buffer, request.payload.byteOffset, request.payload.byteLength).toString("base64");
  }
  return encodeFrame(wire);
}

export function encodeOk(id: string, result: WireResult): Buffer {
  return encodeFrame({ v: PROTOCOL_VERSION, id, ok: true, result } satisfies Response);
}

export function encodeError(id: string | null, code: ErrorCode, message: string): Buffer {
  return encodeFrame({ v: PROTOCOL_VERSION, id, ok: false, error: { code, message } } satisfies Response);
}

/** Base64 for a payload on the wire. */
export function payloadToBase64(payload: Uint8Array): string {
  return Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength).toString("base64");
}

/** Decodes a response's base64 payload into a private Uint8Array. */
export function payloadFromBase64(encoded: string): Uint8Array {
  return new Uint8Array(Buffer.from(encoded, "base64"));
}

export type ParsedResponse = { readonly ok: true; readonly response: Response } | { readonly ok: false };

const isString = (v: unknown): v is string => typeof v === "string";

/** Validates a response frame's structure. Returns ok:false for anything unexpected. */
export function parseResponseFrame(frame: Uint8Array): ParsedResponse {
  const value = decodeJson(frame);
  return value === undefined ? { ok: false } : parseResponseValue(value);
}

function parseResponseValue(value: unknown): ParsedResponse {
  if (!isPlainObject(value) || value["v"] !== PROTOCOL_VERSION) return { ok: false };

  const id = value["id"];
  if (value["ok"] === false) {
    const error = value["error"];
    if (!(id === null || isString(id)) || !isPlainObject(error)) return { ok: false };
    const code = error["code"];
    if (!isString(code) || !(ERROR_CODES as readonly string[]).includes(code) || !isString(error["message"])) {
      return { ok: false };
    }
    return { ok: true, response: { v: PROTOCOL_VERSION, id, ok: false, error: { code: code as ErrorCode, message: error["message"] } } };
  }

  const result = value["result"];
  if (value["ok"] !== true || !isString(id) || !isPlainObject(result)) return { ok: false };
  switch (result["kind"]) {
    case "declared":
    case "bound":
    case "declare_confirmed":
    case "bind_confirmed":
    case "ack_confirmed":
    case "unroutable":
    case "empty":
    case "at_limit":
    case "accepted":
    case "stale":
      return { ok: true, response: { v: PROTOCOL_VERSION, id, ok: true, result: { kind: result["kind"] } } };
    case "enqueued":
    case "confirmed": {
      const queues = result["queues"];
      if (!isString(result["messageId"]) || !Array.isArray(queues) || !queues.every(isString)) return { ok: false };
      return { ok: true, response: { v: PROTOCOL_VERSION, id, ok: true, result: { kind: result["kind"], messageId: result["messageId"], queues } } };
    }
    case "rejected": {
      const reason = result["reason"];
      if (!isString(reason) || !(REJECT_REASONS as readonly string[]).includes(reason)) return { ok: false };
      return { ok: true, response: { v: PROTOCOL_VERSION, id, ok: true, result: { kind: "rejected", reason: reason as RejectReason } } };
    }
    case "delivery": {
      const { queue, messageId, deliveryId, payload, redelivered } = result;
      if (!isString(queue) || !isString(messageId) || !isString(deliveryId) || !isString(payload) || typeof redelivered !== "boolean") {
        return { ok: false };
      }
      return {
        ok: true,
        response: { v: PROTOCOL_VERSION, id, ok: true, result: { kind: "delivery", queue, messageId, deliveryId, payload, redelivered } },
      };
    }
    default:
      return { ok: false };
  }
}

// ---------------------------------------------------------------------------------------
// Heartbeats: connection-level frames, separate from requests and responses.
//
//   broker -> client   {"v":1,"heartbeat":"ping"}
//   client -> broker   {"v":1,"heartbeat":"pong"}
//
// They carry no id, op or ok, never reach the core, consume no credit, and can never settle
// a request. Any inbound bytes also count as evidence of liveness; pong is simply the
// cheapest frame a client can send when it has nothing else to say.
// ---------------------------------------------------------------------------------------

export const PING_FRAME: Buffer = encodeFrame({ v: PROTOCOL_VERSION, heartbeat: "ping" });
export const PONG_FRAME: Buffer = encodeFrame({ v: PROTOCOL_VERSION, heartbeat: "pong" });

/** What the broker can receive: a heartbeat reply, or an ordinary request (valid or not). */
export type ClientFrame = { readonly kind: "pong" } | ({ readonly kind: "request" } & ParsedRequest);

export function parseClientFrame(frame: Uint8Array): ClientFrame {
  const value = decodeJson(frame);
  if (value === undefined) return { kind: "request", ...fail(null, "malformed_frame", "frame is not valid UTF-8 JSON") };
  if (isPlainObject(value) && "heartbeat" in value) {
    const exact = Object.keys(value).length === 2 && value["v"] === PROTOCOL_VERSION && value["heartbeat"] === "pong";
    return exact ? { kind: "pong" } : { kind: "request", ...fail(null, "invalid_request", 'heartbeat frames from clients must be exactly {"v":1,"heartbeat":"pong"}') };
  }
  return { kind: "request", ...parseRequestValue(value) };
}

/** What a client can receive: a heartbeat probe, a response, or something unintelligible. */
export type ServerFrame =
  | { readonly kind: "ping" }
  | { readonly kind: "response"; readonly response: Response }
  | { readonly kind: "invalid" };

export function parseServerFrame(frame: Uint8Array): ServerFrame {
  const value = decodeJson(frame);
  if (value === undefined) return { kind: "invalid" };
  if (isPlainObject(value) && "heartbeat" in value) {
    const exact = Object.keys(value).length === 2 && value["v"] === PROTOCOL_VERSION && value["heartbeat"] === "ping";
    return exact ? { kind: "ping" } : { kind: "invalid" };
  }
  const parsed = parseResponseValue(value);
  return parsed.ok ? { kind: "response", response: parsed.response } : { kind: "invalid" };
}
