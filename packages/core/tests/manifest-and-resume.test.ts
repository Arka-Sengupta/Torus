import { randomBytes } from 'node:crypto';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MIN_CHUNK_SIZE } from '@torus/protocol';
import { afterEach, describe, expect, it } from 'vitest';
import { ChunkBitmap } from '../src/bitmap.js';
import { decryptChunk, encryptChunk } from '../src/crypto.js';
import {
  buildManifestFromFile,
  readFileChunk,
  sanitizeFileName,
  verifyChunkHash,
  verifyFileIntegrity,
  writeFileChunk,
} from '../src/manifest.js';
import { JsonTransferStore } from '../src/store.js';

const tempDirs: string[] = [];

async function makeTempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), 'torus-core-test-'));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await rm(dir, { recursive: true, force: true });
  }
});

describe('manifest, chunking, bit-flip detection, and resume store', () => {
  it('sanitizes unsafe file names against path traversal', () => {
    expect(sanitizeFileName('../../etc/passwd')).toBe('passwd');
    expect(sanitizeFileName('C:\\Users\\Alice\\movie:final?.mp4')).toBe('movie_final_.mp4');
    expect(sanitizeFileName('..')).toBe('received-file');
  });

  it('transfers, detects a mid-transfer bit flip, resumes, and verifies whole-file hash', async () => {
    const dir = await makeTempDir();
    const srcPath = join(dir, 'sample.bin');
    const partPath = join(dir, 'sample.bin.part');

    // 3 full chunks + 1 partial chunk using MIN_CHUNK_SIZE (64 KiB)
    const fileBytes = randomBytes(MIN_CHUNK_SIZE * 3 + 12345);
    await writeFile(srcPath, fileBytes);

    const progressUpdates: number[] = [];
    const manifest = await buildManifestFromFile(srcPath, {
      chunkSize: MIN_CHUNK_SIZE,
      onProgress: (done) => progressUpdates.push(done),
    });

    expect(manifest.fileName).toBe('sample.bin');
    expect(manifest.fileSize).toBe(fileBytes.byteLength);
    expect(manifest.chunkCount).toBe(4);
    expect(manifest.chunkHashes).toHaveLength(4);
    expect(progressUpdates.at(-1)).toBe(fileBytes.byteLength);

    const key = new Uint8Array(randomBytes(32));
    const store = new JsonTransferStore(join(dir, 'state'));
    const bitmap = new ChunkBitmap(manifest.chunkCount);

    // Phase 1: send chunks 0 and 1 before simulated disconnect
    for (const idx of [0, 1]) {
      const raw = await readFileChunk(srcPath, idx, manifest.chunkSize, manifest.fileSize);
      const frame = encryptChunk(idx, raw, key, manifest.transferId);
      const { plaintext } = decryptChunk(frame, key, manifest.transferId);
      expect(verifyChunkHash(plaintext, manifest.chunkHashes[idx])).toBe(true);
      await writeFileChunk(partPath, idx, manifest.chunkSize, plaintext);
      bitmap.markReceived(idx);
    }

    await store.save({
      version: 1,
      transferId: manifest.transferId,
      roomId: 'ABCD-EFGH',
      role: 'receiver',
      filePath: partPath,
      manifest,
      bitmapBase64: bitmap.toBase64(),
      status: 'paused',
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    });

    // Phase 2: simulate restart by reloading from JsonTransferStore
    const reloaded = await store.load(manifest.transferId);
    expect(reloaded).not.toBeNull();
    const resumedBitmap = ChunkBitmap.fromBase64(
      reloaded!.manifest.chunkCount,
      reloaded!.bitmapBase64
    );
    expect(resumedBitmap.receivedCount).toBe(2);
    expect(resumedBitmap.getMissingIndices()).toEqual([2, 3]);

    // Phase 3: deliberate bit flip in chunk 2 plaintext (simulating corruption before hash check)
    const rawChunk2 = await readFileChunk(srcPath, 2, manifest.chunkSize, manifest.fileSize);
    const corruptedChunk2 = Buffer.from(rawChunk2);
    corruptedChunk2[100] ^= 0x01;
    expect(verifyChunkHash(corruptedChunk2, manifest.chunkHashes[2])).toBe(false);
    expect(resumedBitmap.has(2)).toBe(false);

    // Re-request valid chunks 3 and 2 (out of order)
    for (const idx of [3, 2]) {
      const raw = await readFileChunk(srcPath, idx, manifest.chunkSize, manifest.fileSize);
      const frame = encryptChunk(idx, raw, key, manifest.transferId);
      const { plaintext } = decryptChunk(frame, key, manifest.transferId);
      expect(verifyChunkHash(plaintext, manifest.chunkHashes[idx])).toBe(true);
      await writeFileChunk(partPath, idx, manifest.chunkSize, plaintext);
      resumedBitmap.markReceived(idx);
    }

    expect(resumedBitmap.isComplete()).toBe(true);
    const integrity = await verifyFileIntegrity(partPath, manifest);
    expect(integrity.ok).toBe(true);
    expect(integrity.actualFileHash).toBe(manifest.fileHash);

    // Whole-file check also catches post-write disk corruption
    await writeFileChunk(partPath, 0, manifest.chunkSize, Buffer.from([0x00]));
    const corruptedIntegrity = await verifyFileIntegrity(partPath, manifest);
    expect(corruptedIntegrity.ok).toBe(false);
  });

  it('handles zero-byte files cleanly', async () => {
    const dir = await makeTempDir();
    const emptyPath = join(dir, 'empty.txt');
    await writeFile(emptyPath, Buffer.alloc(0));

    const manifest = await buildManifestFromFile(emptyPath, { chunkSize: MIN_CHUNK_SIZE });
    expect(manifest.fileSize).toBe(0);
    expect(manifest.chunkCount).toBe(0);
    expect(manifest.chunkHashes).toEqual([]);

    const integrity = await verifyFileIntegrity(emptyPath, manifest);
    expect(integrity.ok).toBe(true);

    const bitmap = new ChunkBitmap(0);
    expect(bitmap.isComplete()).toBe(true);
    expect(bitmap.getMissingIndices()).toEqual([]);
  });

  it('masks trailing bits when deserializing ChunkBitmap', () => {
    const bitmap = new ChunkBitmap(10);
    bitmap.markReceived(0);
    bitmap.markReceived(9);
    const restored = ChunkBitmap.fromBase64(10, bitmap.toBase64());
    expect(restored.receivedCount).toBe(2);
    expect(restored.has(0)).toBe(true);
    expect(restored.has(9)).toBe(true);
    expect(restored.getMissingIndices()).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
  });
});
