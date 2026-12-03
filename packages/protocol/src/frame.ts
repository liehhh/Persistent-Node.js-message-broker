const NEWLINE = 0x0a;

export interface FrameBatch {
  /** Complete frames found so far, newline removed, in arrival order. */
  readonly frames: Buffer[];
  /** True once a frame exceeded the limit. The decoder is unusable after that. */
  readonly overflow: boolean;
}

/**
 * Splits a TCP byte stream into newline-delimited frames.
 *
 * It works on raw bytes and never decodes text itself. Byte 0x0A cannot occur inside a
 * multibyte UTF-8 sequence, so a character split across reads is reassembled correctly
 * when the complete frame is decoded afterwards.
 *
 * The limit counts frame bytes excluding the newline and is enforced as bytes arrive, so
 * an unterminated frame cannot make the buffer grow past `maxFrameBytes`.
 */
export class FrameDecoder {
  readonly #maxFrameBytes: number;
  #pending: Buffer[] = [];
  #pendingBytes = 0;
  #overflowed = false;

  constructor(maxFrameBytes: number) {
    this.#maxFrameBytes = maxFrameBytes;
  }

  push(chunk: Uint8Array): FrameBatch {
    const frames: Buffer[] = [];
    if (this.#overflowed) return { frames, overflow: true };

    let rest = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    for (;;) {
      const newline = rest.indexOf(NEWLINE);
      if (newline === -1) break;

      if (this.#pendingBytes + newline > this.#maxFrameBytes) return this.#overflow(frames);
      frames.push(Buffer.concat([...this.#pending, rest.subarray(0, newline)], this.#pendingBytes + newline));
      this.#pending = [];
      this.#pendingBytes = 0;
      rest = rest.subarray(newline + 1);
    }

    if (rest.length > 0) {
      if (this.#pendingBytes + rest.length > this.#maxFrameBytes) return this.#overflow(frames);
      // Copy so a retained slice never pins a large socket buffer.
      this.#pending.push(Buffer.from(rest));
      this.#pendingBytes += rest.length;
    }
    return { frames, overflow: false };
  }

  #overflow(frames: Buffer[]): FrameBatch {
    this.#overflowed = true;
    this.#pending = [];
    this.#pendingBytes = 0;
    return { frames, overflow: true };
  }
}

/** Serializes one message as a frame: compact JSON, UTF-8, plus the terminating newline. */
export function encodeFrame(message: unknown): Buffer {
  return Buffer.from(JSON.stringify(message) + "\n", "utf8");
}
