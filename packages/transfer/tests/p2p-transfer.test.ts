import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { JsonTransferStore } from '@torus/core';
import { MIN_CHUNK_SIZE } from '@torus/protocol';
import { createSignalingServer, type SignalingServerInstance } from '@torus/signaling';
import { afterAll, afterEach, describe, expect, it } from 'vitest';
import { cleanupWebRtcRuntime } from '../src/peer-transport.js';
import {
  ReceiverSession,
  SenderSession,
  type TransferProgress,
} from '../src/transfer-session.js';

const tempDirs: string[] = [];
const servers: SignalingServerInstance[] = [];

async function makeTempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), 'torus-p2p-test-'));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  while (servers.length > 0) {
    await servers.pop()!.close();
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

afterAll(() => {
  cleanupWebRtcRuntime();
});

describe('end-to-end WebRTC P2P file transfer', () => {
  it('transfers a multi-chunk file encrypted end-to-end and verifies integrity', async () => {
    const dir = await makeTempDir();
    const srcPath = join(dir, 'video-clip.bin');
    const destDir = join(dir, 'downloads');

    // ~530 KiB across 9 chunks (each > 64 KiB SCTP default maxMessageSize once framed)
    const original = randomBytes(MIN_CHUNK_SIZE * 8 + 5432);
    await writeFile(srcPath, original);

    const server = await createSignalingServer({ port: 0, host: '127.0.0.1' });
    servers.push(server);
    const signalingUrl = `ws://127.0.0.1:${server.port}`;

    const senderProgress: TransferProgress[] = [];
    const receiverProgress: TransferProgress[] = [];

    const sender = new SenderSession({
      filePath: srcPath,
      chunkSize: MIN_CHUNK_SIZE,
      signalingUrl,
      iceServers: [],
      onProgress: (p) => senderProgress.push(p),
    });

    const { share } = await sender.prepare();

    const receiver = new ReceiverSession({
      shareInput: share.shareCode,
      destinationDir: destDir,
      signalingUrl,
      iceServers: [],
      autoAccept: true,
      onProgress: (p) => receiverProgress.push(p),
    });

    try {
      const [, finalPath] = await Promise.all([sender.start(), receiver.start()]);
      const received = await readFile(finalPath);
      expect(received.equals(original)).toBe(true);
      expect(senderProgress.at(-1)?.status).toBe('completed');
      expect(receiverProgress.at(-1)?.status).toBe('completed');
      expect(receiverProgress.at(-1)?.statusMessage).toBe('Verified, file is intact');
    } finally {
      sender.close();
      receiver.close();
    }
  }, 20_000);

  it('catches a deliberate mid-transfer bit flip via chunk hash and retries', async () => {
    const dir = await makeTempDir();
    const srcPath = join(dir, 'dataset.bin');
    const destDir = join(dir, 'downloads');
    const original = randomBytes(MIN_CHUNK_SIZE * 4 + 999);
    await writeFile(srcPath, original);

    const server = await createSignalingServer({ port: 0, host: '127.0.0.1' });
    servers.push(server);
    const signalingUrl = `ws://127.0.0.1:${server.port}`;

    let chunk2Attempts = 0;
    const sender = new SenderSession({
      filePath: srcPath,
      chunkSize: MIN_CHUNK_SIZE,
      signalingUrl,
      iceServers: [],
      beforeChunkEncrypt: (idx, buf) => {
        if (idx === 2) {
          chunk2Attempts++;
          if (chunk2Attempts === 1) {
            const corrupted = Buffer.from(buf);
            corrupted[42] ^= 0x01;
            return corrupted;
          }
        }
        return buf;
      },
    });

    const { share } = await sender.prepare();

    const receiver = new ReceiverSession({
      shareInput: share.shareLink,
      destinationDir: destDir,
      signalingUrl,
      iceServers: [],
      autoAccept: true,
    });

    try {
      const [, finalPath] = await Promise.all([sender.start(), receiver.start()]);
      expect(chunk2Attempts).toBe(2);
      const received = await readFile(finalPath);
      expect(received.equals(original)).toBe(true);
    } finally {
      sender.close();
      receiver.close();
    }
  }, 20_000);

  it('resumes after a mid-transfer disconnect without re-sending confirmed chunks', async () => {
    const dir = await makeTempDir();
    const srcPath = join(dir, 'archive.bin');
    const destDir = join(dir, 'downloads');
    const senderStore = new JsonTransferStore(join(dir, 'sender-store'));
    const receiverStore = new JsonTransferStore(join(dir, 'receiver-store'));

    const original = randomBytes(MIN_CHUNK_SIZE * 8);
    await writeFile(srcPath, original);

    const server = await createSignalingServer({ port: 0, host: '127.0.0.1' });
    servers.push(server);
    const signalingUrl = `ws://127.0.0.1:${server.port}`;

    // Phase 1: abort receiver after >= 3 chunks are confirmed and persisted
    const sender1 = new SenderSession({
      filePath: srcPath,
      chunkSize: MIN_CHUNK_SIZE,
      signalingUrl,
      iceServers: [],
      store: senderStore,
      windowSize: 1,
    });
    const { share, manifest } = await sender1.prepare();

    let aborted = false;
    const receiver1 = new ReceiverSession({
      shareInput: share.shareCode,
      destinationDir: destDir,
      signalingUrl,
      iceServers: [],
      store: receiverStore,
      persistEveryChunks: 1,
      autoAccept: true,
      onProgress: (p) => {
        if (!aborted && p.chunksConfirmed >= 3) {
          aborted = true;
          receiver1.close();
        }
      },
    });

    await Promise.allSettled([sender1.start(), receiver1.start()]);
    sender1.close();
    receiver1.close();

    const savedReceiverState = await receiverStore.load(manifest.transferId);
    expect(savedReceiverState).not.toBeNull();

    // Phase 2: resume with fresh sessions using the persisted store & same share token
    const resentIndices: number[] = [];
    const sender2 = new SenderSession({
      filePath: srcPath,
      chunkSize: MIN_CHUNK_SIZE,
      signalingUrl,
      iceServers: [],
      store: senderStore,
      resumeToken: share.shareCode,
      resumeTransferId: manifest.transferId,
      beforeChunkEncrypt: (idx, buf) => {
        resentIndices.push(idx);
        return buf;
      },
    });

    let sawResumeManifest = false;
    const receiver2 = new ReceiverSession({
      shareInput: share.shareCode,
      destinationDir: destDir,
      signalingUrl,
      iceServers: [],
      store: receiverStore,
      autoAccept: true,
      onManifest: (_m, isResume) => {
        sawResumeManifest = isResume;
      },
    });

    try {
      const [, finalPath] = await Promise.all([sender2.start(), receiver2.start()]);
      expect(sawResumeManifest).toBe(true);
      // Confirmed chunks from Phase 1 (at least 0, 1, 2) must not be re-sent
      expect(resentIndices.length).toBeLessThan(manifest.chunkCount);
      expect(resentIndices).not.toContain(0);
      expect(resentIndices).not.toContain(1);
      expect(resentIndices).not.toContain(2);

      const received = await readFile(finalPath);
      expect(received.equals(original)).toBe(true);
    } finally {
      sender2.close();
      receiver2.close();
    }
  }, 25_000);
});
