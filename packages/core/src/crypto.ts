import { createCipheriv, createDecipheriv, randomBytes } from 'node:crypto';
import {
  AES_GCM_IV_BYTES,
  AES_GCM_TAG_BYTES,
  decodeChunkFrame,
  decodeControlFrame,
  encodeChunkFrame,
  encodeControlFrame,
  type ControlMessage,
} from '@torus/protocol';
import { KEY_BYTES } from './share-token.js';

const CIPHER_ALGO = 'aes-256-gcm';
const CONTROL_AAD = Buffer.from('torus-control-v1', 'utf8');

function assertValidKey(key: Uint8Array): void {
  if (key.byteLength !== KEY_BYTES) {
    throw new RangeError(`Expected ${KEY_BYTES}-byte AES-256 key, got ${key.byteLength}`);
  }
}

function buildChunkAad(transferId: string, chunkIndex: number): Buffer {
  const idBytes = Buffer.from(transferId, 'utf8');
  const aad = Buffer.allocUnsafe(idBytes.byteLength + 4);
  idBytes.copy(aad, 0);
  aad.writeUInt32BE(chunkIndex, idBytes.byteLength);
  return aad;
}

export function encryptChunk(
  chunkIndex: number,
  plaintext: Uint8Array,
  key: Uint8Array,
  transferId: string
): Uint8Array {
  assertValidKey(key);
  const iv = randomBytes(AES_GCM_IV_BYTES);
  const cipher = createCipheriv(CIPHER_ALGO, key, iv, {
    authTagLength: AES_GCM_TAG_BYTES,
  });
  cipher.setAAD(buildChunkAad(transferId, chunkIndex));

  const encrypted = Buffer.concat([cipher.update(plaintext), cipher.final()]);
  const authTag = cipher.getAuthTag();
  return encodeChunkFrame(chunkIndex, iv, authTag, encrypted);
}

export function decryptChunk(
  frame: Uint8Array,
  key: Uint8Array,
  transferId: string
): { chunkIndex: number; plaintext: Buffer } {
  assertValidKey(key);
  const { chunkIndex, iv, authTag, ciphertext } = decodeChunkFrame(frame);

  const decipher = createDecipheriv(CIPHER_ALGO, key, iv, {
    authTagLength: AES_GCM_TAG_BYTES,
  });
  decipher.setAAD(buildChunkAad(transferId, chunkIndex));
  decipher.setAuthTag(authTag);

  const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  return { chunkIndex, plaintext };
}

export function encryptControl(message: ControlMessage, key: Uint8Array): Uint8Array {
  assertValidKey(key);
  const iv = randomBytes(AES_GCM_IV_BYTES);
  const cipher = createCipheriv(CIPHER_ALGO, key, iv, {
    authTagLength: AES_GCM_TAG_BYTES,
  });
  cipher.setAAD(CONTROL_AAD);

  const payload = Buffer.from(JSON.stringify(message), 'utf8');
  const encrypted = Buffer.concat([cipher.update(payload), cipher.final()]);
  const authTag = cipher.getAuthTag();
  return encodeControlFrame(iv, authTag, encrypted);
}

export function decryptControl(frame: Uint8Array, key: Uint8Array): ControlMessage {
  assertValidKey(key);
  const { iv, authTag, ciphertext } = decodeControlFrame(frame);

  const decipher = createDecipheriv(CIPHER_ALGO, key, iv, {
    authTagLength: AES_GCM_TAG_BYTES,
  });
  decipher.setAAD(CONTROL_AAD);
  decipher.setAuthTag(authTag);

  const plaintext = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  return JSON.parse(plaintext.toString('utf8')) as ControlMessage;
}
