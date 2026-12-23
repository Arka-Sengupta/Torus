import { describe, expect, it } from 'vitest';
import {
  AES_GCM_IV_BYTES,
  AES_GCM_TAG_BYTES,
  decodeChunkFrame,
  decodeControlFrame,
  encodeChunkFrame,
  encodeControlFrame,
} from '../src/datachannel.js';

describe('datachannel binary framing', () => {
  it('round-trips a chunk frame', () => {
    const iv = new Uint8Array(AES_GCM_IV_BYTES).fill(0xaa);
    const tag = new Uint8Array(AES_GCM_TAG_BYTES).fill(0xbb);
    const cipher = new Uint8Array([1, 2, 3, 4, 5]);

    const encoded = encodeChunkFrame(42, iv, tag, cipher);
    const decoded = decodeChunkFrame(encoded);

    expect(decoded.chunkIndex).toBe(42);
    expect(Array.from(decoded.iv)).toEqual(Array.from(iv));
    expect(Array.from(decoded.authTag)).toEqual(Array.from(tag));
    expect(Array.from(decoded.ciphertext)).toEqual([1, 2, 3, 4, 5]);
  });

  it('round-trips a control frame', () => {
    const iv = new Uint8Array(AES_GCM_IV_BYTES).fill(0x11);
    const tag = new Uint8Array(AES_GCM_TAG_BYTES).fill(0x22);
    const cipher = new Uint8Array([9, 8, 7]);

    const encoded = encodeControlFrame(iv, tag, cipher);
    const decoded = decodeControlFrame(encoded);

    expect(Array.from(decoded.iv)).toEqual(Array.from(iv));
    expect(Array.from(decoded.authTag)).toEqual(Array.from(tag));
    expect(Array.from(decoded.ciphertext)).toEqual([9, 8, 7]);
  });

  it('rejects malformed frames', () => {
    expect(() => decodeChunkFrame(new Uint8Array([0x01, 0x00]))).toThrow();
    expect(() => decodeControlFrame(new Uint8Array([0x01, ...new Uint8Array(40)]))).toThrow();
  });
});
