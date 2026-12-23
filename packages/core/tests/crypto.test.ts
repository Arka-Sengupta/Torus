import { randomBytes } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { decryptChunk, decryptControl, encryptChunk, encryptControl } from '../src/crypto.js';

describe('AES-256-GCM chunk and control encryption', () => {
  it('encrypts and decrypts a chunk round-trip', () => {
    const key = new Uint8Array(randomBytes(32));
    const plaintext = randomBytes(1024);
    const frame = encryptChunk(3, plaintext, key, 'transfer-1');

    const decrypted = decryptChunk(frame, key, 'transfer-1');
    expect(decrypted.chunkIndex).toBe(3);
    expect(decrypted.plaintext.equals(plaintext)).toBe(true);
  });

  it('fails decryption on bit flip, wrong key, wrong transferId, or tampered chunkIndex', () => {
    const key = new Uint8Array(randomBytes(32));
    const wrongKey = new Uint8Array(randomBytes(32));
    const plaintext = Buffer.from('sensitive payload bytes');
    const frame = encryptChunk(7, plaintext, key, 'transfer-abc');

    // Bit flip in ciphertext
    const flipped = new Uint8Array(frame);
    flipped[flipped.length - 1] ^= 0x01;
    expect(() => decryptChunk(flipped, key, 'transfer-abc')).toThrow();

    // Tampered chunkIndex in frame header (AAD mismatch)
    const swappedIndex = new Uint8Array(frame);
    swappedIndex[4] ^= 0x01;
    expect(() => decryptChunk(swappedIndex, key, 'transfer-abc')).toThrow();

    // Wrong key
    expect(() => decryptChunk(frame, wrongKey, 'transfer-abc')).toThrow();

    // Wrong transferId
    expect(() => decryptChunk(frame, key, 'transfer-xyz')).toThrow();
  });

  it('encrypts and decrypts control messages and rejects tampering', () => {
    const key = new Uint8Array(randomBytes(32));
    const frame = encryptControl({ type: 'chunk-nack', chunkIndex: 5, reason: 'hash-mismatch' }, key);
    const msg = decryptControl(frame, key);
    expect(msg).toEqual({ type: 'chunk-nack', chunkIndex: 5, reason: 'hash-mismatch' });

    const tampered = new Uint8Array(frame);
    tampered[tampered.length - 2] ^= 0xff;
    expect(() => decryptControl(tampered, key)).toThrow();
  });
});
