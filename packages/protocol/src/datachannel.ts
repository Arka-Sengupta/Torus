import type { FileManifest } from './manifest.js';

export const FRAME_TYPE_CHUNK = 0x01;
export const FRAME_TYPE_CONTROL = 0x02;

export const AES_GCM_IV_BYTES = 12;
export const AES_GCM_TAG_BYTES = 16;

/**
 * Binary chunk frame layout:
 * [type: 1B = 0x01][chunkIndex: 4B uint32 BE][iv: 12B][authTag: 16B][ciphertext: N B]
 */
export const CHUNK_FRAME_HEADER_BYTES = 1 + 4 + AES_GCM_IV_BYTES + AES_GCM_TAG_BYTES;

/**
 * Encrypted control frame layout:
 * [type: 1B = 0x02][iv: 12B][authTag: 16B][ciphertext: N B]
 */
export const CONTROL_FRAME_HEADER_BYTES = 1 + AES_GCM_IV_BYTES + AES_GCM_TAG_BYTES;

export interface DecodedChunkFrame {
  chunkIndex: number;
  iv: Uint8Array;
  authTag: Uint8Array;
  ciphertext: Uint8Array;
}

export interface DecodedControlFrame {
  iv: Uint8Array;
  authTag: Uint8Array;
  ciphertext: Uint8Array;
}

export type ControlMessage =
  | { type: 'manifest'; manifest: FileManifest }
  | { type: 'accept'; resumeBitmapBase64?: string }
  | { type: 'reject'; reason?: string }
  | { type: 'resume-bitmap'; bitmapBase64: string }
  | { type: 'chunk-ack'; chunkIndex: number }
  | { type: 'chunk-nack'; chunkIndex: number; reason: 'hash-mismatch' | 'decrypt-failed' }
  | { type: 'pause' }
  | { type: 'resume' }
  | { type: 'cancel'; reason?: string }
  | { type: 'transfer-complete' }
  | { type: 'transfer-verified'; fileHash: string }
  | { type: 'transfer-error'; message: string };

export function encodeChunkFrame(
  chunkIndex: number,
  iv: Uint8Array,
  authTag: Uint8Array,
  ciphertext: Uint8Array
): Uint8Array {
  if (!Number.isInteger(chunkIndex) || chunkIndex < 0 || chunkIndex > 0xffffffff) {
    throw new RangeError(`Invalid chunkIndex: ${chunkIndex}`);
  }
  if (iv.byteLength !== AES_GCM_IV_BYTES) {
    throw new RangeError(`Expected ${AES_GCM_IV_BYTES}-byte IV, got ${iv.byteLength}`);
  }
  if (authTag.byteLength !== AES_GCM_TAG_BYTES) {
    throw new RangeError(`Expected ${AES_GCM_TAG_BYTES}-byte authTag, got ${authTag.byteLength}`);
  }

  const out = new Uint8Array(CHUNK_FRAME_HEADER_BYTES + ciphertext.byteLength);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  out[0] = FRAME_TYPE_CHUNK;
  view.setUint32(1, chunkIndex, false);
  out.set(iv, 5);
  out.set(authTag, 5 + AES_GCM_IV_BYTES);
  out.set(ciphertext, CHUNK_FRAME_HEADER_BYTES);
  return out;
}

export function decodeChunkFrame(frame: Uint8Array): DecodedChunkFrame {
  if (frame.byteLength < CHUNK_FRAME_HEADER_BYTES) {
    throw new Error(`Chunk frame too short: ${frame.byteLength} bytes`);
  }
  if (frame[0] !== FRAME_TYPE_CHUNK) {
    throw new Error(`Unexpected frame type for chunk: 0x${frame[0].toString(16)}`);
  }

  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  const chunkIndex = view.getUint32(1, false);
  const ivStart = 5;
  const tagStart = ivStart + AES_GCM_IV_BYTES;
  const dataStart = tagStart + AES_GCM_TAG_BYTES;

  return {
    chunkIndex,
    iv: frame.subarray(ivStart, tagStart),
    authTag: frame.subarray(tagStart, dataStart),
    ciphertext: frame.subarray(dataStart),
  };
}

export function encodeControlFrame(
  iv: Uint8Array,
  authTag: Uint8Array,
  ciphertext: Uint8Array
): Uint8Array {
  if (iv.byteLength !== AES_GCM_IV_BYTES) {
    throw new RangeError(`Expected ${AES_GCM_IV_BYTES}-byte IV, got ${iv.byteLength}`);
  }
  if (authTag.byteLength !== AES_GCM_TAG_BYTES) {
    throw new RangeError(`Expected ${AES_GCM_TAG_BYTES}-byte authTag, got ${authTag.byteLength}`);
  }

  const out = new Uint8Array(CONTROL_FRAME_HEADER_BYTES + ciphertext.byteLength);
  out[0] = FRAME_TYPE_CONTROL;
  out.set(iv, 1);
  out.set(authTag, 1 + AES_GCM_IV_BYTES);
  out.set(ciphertext, CONTROL_FRAME_HEADER_BYTES);
  return out;
}

export function decodeControlFrame(frame: Uint8Array): DecodedControlFrame {
  if (frame.byteLength < CONTROL_FRAME_HEADER_BYTES) {
    throw new Error(`Control frame too short: ${frame.byteLength} bytes`);
  }
  if (frame[0] !== FRAME_TYPE_CONTROL) {
    throw new Error(`Unexpected frame type for control: 0x${frame[0].toString(16)}`);
  }

  const ivStart = 1;
  const tagStart = ivStart + AES_GCM_IV_BYTES;
  const dataStart = tagStart + AES_GCM_TAG_BYTES;

  return {
    iv: frame.subarray(ivStart, tagStart),
    authTag: frame.subarray(tagStart, dataStart),
    ciphertext: frame.subarray(dataStart),
  };
}
