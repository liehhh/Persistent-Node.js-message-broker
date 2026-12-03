import assert from "node:assert/strict";
import { test } from "node:test";
import {
  encodeOk,
  encodeRequestFrame,
  FrameDecoder,
  MAX_FRAME_BYTES,
  MAX_NAME_BYTES,
  MAX_PAYLOAD_BYTES,
  parseClientFrame,
  parseRequestFrame,
  parseResponseFrame,
  parseServerFrame,
  PING_FRAME,
  PONG_FRAME,
  payloadToBase64,
} from "../src/index.ts";

const frame = (value: unknown) => Buffer.from(JSON.stringify(value), "utf8");
const text = (b: Buffer) => b.toString("utf8");
const req = (extra: Record<string, unknown>) => ({ v: 1, id: "1", ...extra });

function failure(value: Buffer | unknown) {
  const parsed = parseRequestFrame(Buffer.isBuffer(value) ? value : frame(value));
  assert.equal(parsed.ok, false);
  return parsed as Extract<typeof parsed, { ok: false }>;
}

test("decoder: a frame split across reads, byte by byte", () => {
  const decoder = new FrameDecoder(1024);
  const bytes = Buffer.from('{"a":1}\n');
  const frames: string[] = [];
  for (const byte of bytes) {
    const batch = decoder.push(Buffer.from([byte]));
    assert.equal(batch.overflow, false);
    frames.push(...batch.frames.map(text));
  }
  assert.deepEqual(frames, ['{"a":1}']);
});

test("decoder: several frames in one read, plus a partial frame that completes later", () => {
  const decoder = new FrameDecoder(1024);
  const first = decoder.push(Buffer.from('{"n":1}\n{"n":2}\n{"n":'));
  assert.deepEqual(first.frames.map(text), ['{"n":1}', '{"n":2}']);
  const second = decoder.push(Buffer.from("3}\n"));
  assert.deepEqual(second.frames.map(text), ['{"n":3}']);
});

test("decoder: multibyte characters split across reads decode intact", () => {
  const decoder = new FrameDecoder(1024);
  const bytes = Buffer.from('{"k":"é🔑ключ"}\n', "utf8");
  const frames: Buffer[] = [];
  for (const byte of bytes) frames.push(...decoder.push(Buffer.from([byte])).frames);

  assert.equal(frames.length, 1);
  assert.deepEqual(JSON.parse(text(frames[0]!)), { k: "é🔑ключ" });
});

test("decoder: limit counts frame bytes without the newline", () => {
  const exact = new FrameDecoder(8);
  assert.deepEqual(exact.push(Buffer.from("12345678\n")).frames.map(text), ["12345678"]);

  const over = new FrameDecoder(8);
  assert.equal(over.push(Buffer.from("123456789\n")).overflow, true);
});

test("decoder: an unterminated frame overflows as soon as it passes the limit", () => {
  const decoder = new FrameDecoder(8);
  assert.equal(decoder.push(Buffer.from("12345678")).overflow, false);
  assert.equal(decoder.push(Buffer.from("9")).overflow, true);
  assert.equal(decoder.push(Buffer.from("\n")).overflow, true, "stays failed");
});

test("decoder: overflow still reports frames completed before it", () => {
  const decoder = new FrameDecoder(4);
  const batch = decoder.push(Buffer.from("ok\ntoolong"));
  assert.deepEqual(batch.frames.map(text), ["ok"]);
  assert.equal(batch.overflow, true);
});

test("request: valid requests parse, including binary payloads", () => {
  const payload = Uint8Array.from({ length: 256 }, (_, i) => i);
  const parsed = parseRequestFrame(encodeRequestFrame("7", { op: "publish", routingKey: "k", payload }).subarray(0, -1));
  assert.ok(parsed.ok && parsed.request.op === "publish");
  assert.equal(parsed.id, "7");
  assert.deepEqual([...parsed.request.payload], [...payload]);

  const bind = parseRequestFrame(frame(req({ op: "bind", queue: "q", routingKey: "" })));
  assert.ok(bind.ok && bind.request.op === "bind" && bind.request.routingKey === "");
});

test("request: malformed frames get malformed_frame with a null id", () => {
  for (const bad of [Buffer.from("not json"), Buffer.from("[1,2]"), Buffer.from("null"), Buffer.from([0x7b, 0xff, 0x7d])]) {
    const f = failure(bad);
    assert.equal(f.code, "malformed_frame");
    assert.equal(f.id, null);
  }
});

test("request: id, version and operation are checked, echoing a usable id", () => {
  assert.equal(failure({ v: 1, op: "claim", queue: "q" }).code, "invalid_request");
  assert.equal(failure({ v: 1, id: 5, op: "claim", queue: "q" }).id, null);
  assert.equal(failure({ v: 1, id: "x".repeat(65), op: "claim", queue: "q" }).code, "invalid_request");

  const version = failure({ v: 2, id: "1", op: "claim", queue: "q" });
  assert.deepEqual([version.code, version.id], ["unsupported_version", "1"]);
  assert.equal(failure({ id: "1", op: "claim", queue: "q" }).code, "unsupported_version");

  const op = failure(req({ op: "delete", queue: "q" }));
  assert.deepEqual([op.code, op.id], ["unknown_operation", "1"]);
  assert.equal(failure(req({ queue: "q" })).code, "unknown_operation");
});

test("request: fields must match the operation exactly", () => {
  assert.equal(failure(req({ op: "claim" })).code, "invalid_request");
  assert.equal(failure(req({ op: "claim", queue: "" })).code, "invalid_request");
  assert.equal(failure(req({ op: "claim", queue: 3 })).code, "invalid_request");
  assert.equal(failure(req({ op: "bind", queue: "q" })).code, "invalid_request");
  assert.equal(failure(req({ op: "acknowledge", queue: "q" })).code, "invalid_request");
  // A client must not be able to name its own consumer identity.
  assert.equal(failure(req({ op: "claim", queue: "q", consumer: "someone-else" })).code, "invalid_request");
  assert.equal(failure(req({ op: "claim", queue: "é".repeat(MAX_NAME_BYTES) })).code, "invalid_request");
});

test("request: payload must be canonical base64 within the limit", () => {
  for (const payload of ["!!!!", "abc", "ab=c", "====", 12, null]) {
    assert.equal(failure(req({ op: "publish", routingKey: "k", payload })).code, "invalid_request", String(payload));
  }
  assert.equal(failure(req({ op: "publish", routingKey: "k" })).code, "invalid_request");

  const atLimit = Buffer.alloc(MAX_PAYLOAD_BYTES, 1).toString("base64");
  assert.equal(parseRequestFrame(frame(req({ op: "publish", routingKey: "k", payload: atLimit }))).ok, true);

  const overLimit = Buffer.alloc(MAX_PAYLOAD_BYTES + 1, 1).toString("base64");
  assert.equal(failure(req({ op: "publish", routingKey: "k", payload: overLimit })).code, "payload_too_large");
  assert.equal(failure(req({ op: "publish", routingKey: "k", payload: "A".repeat(10 * MAX_FRAME_BYTES) })).code, "payload_too_large");
});

test("a maximum-size delivery response, with worst-case names, fits in one frame", () => {
  const long = "é".repeat(Math.floor(MAX_NAME_BYTES / 2));
  const response = encodeOk("9".repeat(64), {
    kind: "delivery",
    queue: long,
    messageId: "m".repeat(MAX_NAME_BYTES),
    deliveryId: "d".repeat(MAX_NAME_BYTES),
    payload: payloadToBase64(new Uint8Array(MAX_PAYLOAD_BYTES).fill(255)),
    redelivered: true,
  });
  assert.ok(response.length - 1 <= MAX_FRAME_BYTES, `${response.length} bytes`);

  const decoder = new FrameDecoder(MAX_FRAME_BYTES);
  const batch = decoder.push(response);
  assert.equal(batch.overflow, false);
  assert.equal(parseResponseFrame(batch.frames[0]!).ok, true);
});

test("request encoding refuses oversize payloads", () => {
  assert.throws(
    () => encodeRequestFrame("1", { op: "publish", routingKey: "k", payload: new Uint8Array(MAX_PAYLOAD_BYTES + 1) }),
    RangeError,
  );
});

test("response parsing accepts valid shapes and rejects unexpected ones", () => {
  const ok = parseResponseFrame(frame({ v: 1, id: "1", ok: true, result: { kind: "empty" } }));
  assert.ok(ok.ok && ok.response.ok && ok.response.result.kind === "empty");

  const err = parseResponseFrame(frame({ v: 1, id: null, ok: false, error: { code: "frame_too_large", message: "x" } }));
  assert.ok(err.ok && !err.response.ok && err.response.error.code === "frame_too_large");

  const rejected = parseResponseFrame(frame({ v: 1, id: "1", ok: true, result: { kind: "rejected", reason: "copy_budget" } }));
  assert.ok(rejected.ok && rejected.response.ok && rejected.response.result.kind === "rejected");
  const atLimit = parseResponseFrame(frame({ v: 1, id: "1", ok: true, result: { kind: "at_limit" } }));
  assert.ok(atLimit.ok && atLimit.response.ok && atLimit.response.result.kind === "at_limit");
  const delivery = parseResponseFrame(
    frame({ v: 1, id: "1", ok: true, result: { kind: "delivery", queue: "q", messageId: "m", deliveryId: "d", payload: "", redelivered: true } }),
  );
  assert.ok(delivery.ok && delivery.response.ok && delivery.response.result.kind === "delivery" && delivery.response.result.redelivered);

  for (const bad of [
    { v: 1, id: "1", ok: true, result: { kind: "rejected", reason: "because" } },
    { v: 1, id: "1", ok: true, result: { kind: "rejected" } },
    { v: 1, id: "1", ok: true, result: { kind: "delivery", queue: "q", messageId: "m", deliveryId: "d", payload: "" } }, // no redelivered
    { v: 1, id: "1", ok: true, result: { kind: "delivery", queue: "q", messageId: "m", deliveryId: "d", payload: "", redelivered: "yes" } },
    { v: 2, id: "1", ok: true, result: { kind: "empty" } },
    { v: 1, id: "1", ok: true, result: { kind: "mystery" } },
    { v: 1, id: "1", ok: true, result: { kind: "delivery", queue: "q" } },
    { v: 1, id: "1", ok: false, error: { code: "made_up", message: "x" } },
    { v: 1, id: null, ok: true, result: { kind: "empty" } },
    [],
  ]) {
    assert.equal(parseResponseFrame(frame(bad)).ok, false, JSON.stringify(bad));
  }
  assert.equal(parseResponseFrame(Buffer.from("nope")).ok, false);
});

test("heartbeat frames are separate from requests and responses", () => {
  assert.deepEqual(parseClientFrame(PONG_FRAME.subarray(0, -1)), { kind: "pong" });
  assert.deepEqual(parseServerFrame(PING_FRAME.subarray(0, -1)), { kind: "ping" });

  // A ping is not a response and a pong is not a request, and neither carries an id.
  assert.equal(parseResponseFrame(PING_FRAME.subarray(0, -1)).ok, false);
  assert.equal(parseRequestFrame(PONG_FRAME.subarray(0, -1)).ok, false);

  // Anything else that mentions "heartbeat" is rejected rather than treated as liveness.
  for (const bad of [{ v: 1, heartbeat: "ping" }, { v: 1, heartbeat: "pong", id: "1" }, { v: 2, heartbeat: "pong" }, { v: 1, heartbeat: 1 }]) {
    const client = parseClientFrame(frame(bad));
    assert.ok(client.kind === "request" && !client.ok, JSON.stringify(bad));
  }
  assert.equal(parseServerFrame(frame({ v: 1, heartbeat: "pong" })).kind, "invalid");
  assert.equal(parseServerFrame(frame({ v: 1, heartbeat: "ping", extra: 1 })).kind, "invalid");

  // Ordinary traffic still parses through the same entry points.
  const request = parseClientFrame(frame({ v: 1, id: "1", op: "claim", queue: "q" }));
  assert.ok(request.kind === "request" && request.ok);
  const response = parseServerFrame(frame({ v: 1, id: "1", ok: true, result: { kind: "empty" } }));
  assert.equal(response.kind, "response");
});
