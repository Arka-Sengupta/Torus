import { mkdir, rename } from 'node:fs/promises';
import { join } from 'node:path';
import {
  ChunkBitmap,
  buildManifestFromFile,
  decryptChunk,
  decryptControl,
  encryptChunk,
  encryptControl,
  generateShareToken,
  parseShareToken,
  readFileChunk,
  sanitizeFileName,
  verifyChunkHash,
  verifyFileIntegrity,
  writeFileChunk,
  type ParsedShareToken,
  type TransferStore,
} from '@torus/core';
import {
  FRAME_TYPE_CHUNK,
  FRAME_TYPE_CONTROL,
  type ConnectionType,
  type ControlMessage,
  type FileManifest,
  type PersistedTransferState,
  type ShareTokenParts,
  type TransferStatus,
} from '@torus/protocol';
import type { IceServer, TransportPolicy } from 'node-datachannel';
import { PeerTransport } from './peer-transport.js';
import { SignalingClient } from './signaling-client.js';

export interface TransferProgress {
  transferId: string;
  status: TransferStatus;
  connectionType: ConnectionType;
  bytesTransferred: number;
  totalBytes: number;
  chunksConfirmed: number;
  totalChunks: number;
  speedBytesPerSec: number;
  etaSeconds: number | null;
  statusMessage: string;
}

export interface CommonSessionOptions {
  signalingUrl: string;
  iceServers?: Array<string | IceServer>;
  iceTransportPolicy?: TransportPolicy;
  store?: TransferStore;
  onProgress?: (progress: TransferProgress) => void;
  onError?: (err: Error) => void;
}

export interface SenderSessionOptions extends CommonSessionOptions {
  filePath: string;
  chunkSize?: number;
  /** Optional existing token/manifest when resuming an interrupted sender session */
  resumeToken?: string;
  resumeTransferId?: string;
  /** Max concurrent in-flight unacknowledged chunks */
  windowSize?: number;
  /** Test hook: allows transforming plaintext chunk bytes before encryption (e.g., bit-flip tests) */
  beforeChunkEncrypt?: (chunkIndex: number, data: Buffer) => Buffer;
}

export interface ReceiverSessionOptions extends CommonSessionOptions {
  shareInput: string;
  destinationDir: string;
  /** Set true to automatically accept after manifest arrives; otherwise call accept() */
  autoAccept?: boolean;
  /** How often (in chunks) to flush resume state to disk; defaults to 8 */
  persistEveryChunks?: number;
  onManifest?: (manifest: FileManifest, isResume: boolean) => void;
}

function statusToPlainMessage(
  status: TransferStatus,
  connectionType: ConnectionType
): string {
  switch (status) {
    case 'waiting-for-peer':
      return 'Waiting for your friend to connect…';
    case 'connecting':
      return 'Connecting to your friend…';
    case 'awaiting-acceptance':
      return 'Waiting for receiver to accept the file…';
    case 'transferring':
      return connectionType === 'relay'
        ? 'Direct connection not possible, using a relay — this may be slower'
        : 'Connected directly — transferring securely';
    case 'paused':
      return 'Transfer paused — ready to resume from last confirmed chunk';
    case 'verifying':
      return 'Verifying file integrity…';
    case 'completed':
      return 'Verified, file is intact';
    case 'cancelled':
      return 'Transfer cancelled';
    case 'failed':
      return 'Transfer failed';
  }
}

class ProgressTracker {
  private readonly startTime = Date.now();
  private sessionBytes = 0;

  public recordBytes(bytes: number): void {
    this.sessionBytes += bytes;
  }

  public snapshot(
    transferId: string,
    status: TransferStatus,
    connectionType: ConnectionType,
    bitmap: ChunkBitmap,
    manifest: FileManifest,
    customMessage?: string
  ): TransferProgress {
    const confirmedBytes = Math.min(
      manifest.fileSize,
      bitmap.receivedCount * manifest.chunkSize
    );
    const elapsedSec = Math.max(0.05, (Date.now() - this.startTime) / 1000);
    const speedBytesPerSec = this.sessionBytes / elapsedSec;
    const remainingBytes = Math.max(0, manifest.fileSize - confirmedBytes);
    const etaSeconds =
      speedBytesPerSec > 0 ? Math.ceil(remainingBytes / speedBytesPerSec) : null;

    return {
      transferId,
      status,
      connectionType,
      bytesTransferred: confirmedBytes,
      totalBytes: manifest.fileSize,
      chunksConfirmed: bitmap.receivedCount,
      totalChunks: manifest.chunkCount,
      speedBytesPerSec,
      etaSeconds,
      statusMessage: customMessage ?? statusToPlainMessage(status, connectionType),
    };
  }
}

export class SenderSession {
  private readonly options: SenderSessionOptions;
  private readonly token: ParsedShareToken;
  private readonly signaling: SignalingClient;
  private readonly progressTracker = new ProgressTracker();

  private manifest: FileManifest | null = null;
  private bitmap: ChunkBitmap | null = null;
  private transport: PeerTransport | null = null;
  private status: TransferStatus = 'waiting-for-peer';
  private connectionType: ConnectionType = 'connecting';

  private paused = false;
  private cancelled = false;
  private aborted = false;
  private pauseWaiters: Array<() => void> = [];
  private acceptPromise: Promise<string | undefined> | null = null;
  private resolveAccept!: (resumeBitmapBase64?: string) => void;
  private rejectAccept!: (err: Error) => void;

  private pendingAckWaiters = new Map<number, () => void>();
  private retryQueue: number[] = [];
  private verifiedPromise!: Promise<void>;
  private resolveVerified!: () => void;
  private rejectVerified!: (err: Error) => void;
  private verifiedSettled = false;

  constructor(options: SenderSessionOptions) {
    this.options = options;
    this.token = options.resumeToken ? parseShareToken(options.resumeToken) : generateShareToken();
    this.signaling = new SignalingClient(options.signalingUrl, {
      onError: (err) => this.fail(err),
      onServerError: (code, msg) => this.fail(new Error(`Signaling error (${code}): ${msg}`)),
    });
  }

  public getShareToken(): ShareTokenParts {
    return {
      roomId: this.token.roomId,
      keyBase64Url: this.token.keyBase64Url,
      shareLink: this.token.shareLink,
      shareCode: this.token.shareCode,
    };
  }

  public getManifest(): FileManifest | null {
    return this.manifest;
  }

  private emitProgress(customMessage?: string): void {
    if (!this.manifest || !this.bitmap) return;
    this.options.onProgress?.(
      this.progressTracker.snapshot(
        this.manifest.transferId,
        this.status,
        this.connectionType,
        this.bitmap,
        this.manifest,
        customMessage
      )
    );
  }

  private async persistState(): Promise<void> {
    if (!this.options.store || !this.manifest || !this.bitmap) return;
    const existing = await this.options.store.load(this.manifest.transferId);
    const now = new Date().toISOString();
    const state: PersistedTransferState = {
      version: 1,
      transferId: this.manifest.transferId,
      roomId: this.token.roomId,
      role: 'sender',
      filePath: this.options.filePath,
      manifest: this.manifest,
      bitmapBase64: this.bitmap.toBase64(),
      status: this.status,
      createdAt: existing?.createdAt ?? now,
      updatedAt: now,
    };
    await this.options.store.save(state);
  }

  public async prepare(): Promise<{ share: ShareTokenParts; manifest: FileManifest }> {
    const existing =
      this.options.store && this.options.resumeTransferId
        ? await this.options.store.load(this.options.resumeTransferId)
        : null;

    if (existing && existing.role === 'sender') {
      this.manifest = existing.manifest;
      this.bitmap = ChunkBitmap.fromBase64(existing.manifest.chunkCount, existing.bitmapBase64);
    } else {
      this.manifest = await buildManifestFromFile(this.options.filePath, {
        chunkSize: this.options.chunkSize,
        transferId: this.options.resumeTransferId,
      });
      this.bitmap = new ChunkBitmap(this.manifest.chunkCount);
      await this.persistState();
    }

    return { share: this.getShareToken(), manifest: this.manifest };
  }

  public async start(): Promise<void> {
    if (!this.manifest || !this.bitmap) {
      await this.prepare();
    }
    const manifest = this.manifest!;
    const bitmap = this.bitmap!;

    this.verifiedPromise = new Promise<void>((resolve, reject) => {
      this.resolveVerified = resolve;
      this.rejectVerified = reject;
    });
    this.verifiedPromise.catch(() => undefined);

    this.acceptPromise = new Promise<string | undefined>((resolve, reject) => {
      this.resolveAccept = resolve;
      this.rejectAccept = reject;
    });
    this.acceptPromise.catch(() => undefined);

    await this.signaling.connect();
    this.status = 'waiting-for-peer';
    this.emitProgress();

    this.transport = new PeerTransport({
      role: 'sender',
      roomId: this.token.roomId,
      signaling: this.signaling,
      iceServers: this.options.iceServers,
      iceTransportPolicy: this.options.iceTransportPolicy,
      onFrame: (frame) => this.handleIncomingFrame(frame),
      onConnectionTypeChange: (type) => {
        this.connectionType = type;
        this.emitProgress();
      },
      onPeerDisconnected: () => {
        if (!this.cancelled && this.status !== 'completed' && this.status !== 'failed') {
          this.status = 'paused';
          void this.persistState().catch(() => undefined);
          this.emitProgress('Connection lost — transfer paused and saved for resume');
          this.fail(new Error('Peer disconnected mid-transfer'));
        }
      },
      onError: (err) => this.fail(err),
    });

    this.signaling.createRoom(this.token.roomId);
    await this.transport.waitForOpen();
    this.connectionType = this.transport.getConnectionType();

    this.status = 'awaiting-acceptance';
    this.emitProgress();
    await this.sendControl({ type: 'manifest', manifest });

    const receiverBitmapBase64 = await this.acceptPromise;
    if (receiverBitmapBase64) {
      this.bitmap = ChunkBitmap.fromBase64(manifest.chunkCount, receiverBitmapBase64);
    }

    this.status = 'transferring';
    this.emitProgress();

    await this.sendMissingChunks();

    if (this.cancelled || this.aborted) {
      throw new Error(this.cancelled ? 'Transfer cancelled' : 'Transfer aborted');
    }

    await this.sendControl({ type: 'transfer-complete' });
    this.status = 'verifying';
    this.emitProgress();

    await this.verifiedPromise;
    this.status = 'completed';
    await this.persistState();
    this.emitProgress();
  }

  private async sendControl(message: ControlMessage): Promise<void> {
    if (!this.transport) return;
    const frame = encryptControl(message, this.token.key);
    await this.transport.sendFrame(frame);
  }

  private handleIncomingFrame(frame: Uint8Array): void {
    if (frame.byteLength === 0 || frame[0] !== FRAME_TYPE_CONTROL) return;

    let msg: ControlMessage;
    try {
      msg = decryptControl(frame, this.token.key);
    } catch {
      this.fail(new Error('Received invalid or tampered control message'));
      return;
    }

    switch (msg.type) {
      case 'accept':
        this.resolveAccept(msg.resumeBitmapBase64);
        break;
      case 'reject':
        this.rejectAccept(new Error(msg.reason ?? 'Receiver declined the file'));
        break;
      case 'resume-bitmap':
        if (this.manifest) {
          this.bitmap = ChunkBitmap.fromBase64(this.manifest.chunkCount, msg.bitmapBase64);
        }
        break;
      case 'chunk-ack': {
        this.bitmap?.markReceived(msg.chunkIndex);
        if (this.manifest) {
          const chunkLen = Math.min(
            this.manifest.chunkSize,
            this.manifest.fileSize - msg.chunkIndex * this.manifest.chunkSize
          );
          this.progressTracker.recordBytes(Math.max(0, chunkLen));
        }
        const waiter = this.pendingAckWaiters.get(msg.chunkIndex);
        if (waiter) {
          this.pendingAckWaiters.delete(msg.chunkIndex);
          waiter();
        }
        this.emitProgress();
        break;
      }
      case 'chunk-nack': {
        this.bitmap?.clear(msg.chunkIndex);
        this.retryQueue.push(msg.chunkIndex);
        const waiter = this.pendingAckWaiters.get(msg.chunkIndex);
        if (waiter) {
          this.pendingAckWaiters.delete(msg.chunkIndex);
          waiter();
        }
        break;
      }
      case 'pause':
        this.paused = true;
        this.status = 'paused';
        void this.persistState().catch(() => undefined);
        this.emitProgress();
        break;
      case 'resume':
        this.paused = false;
        this.status = 'transferring';
        this.flushPauseWaiters();
        this.emitProgress();
        break;
      case 'cancel':
        this.cancelled = true;
        this.status = 'cancelled';
        this.flushPauseWaiters();
        this.fail(new Error(msg.reason ?? 'Transfer cancelled by receiver'));
        break;
      case 'transfer-verified':
        if (!this.verifiedSettled) {
          this.verifiedSettled = true;
          this.resolveVerified();
        }
        break;
      case 'transfer-error':
        this.fail(new Error(msg.message));
        break;
    }
  }

  private async waitIfPaused(): Promise<void> {
    while (this.paused && !this.cancelled && !this.aborted) {
      await new Promise<void>((resolve) => {
        this.pauseWaiters.push(resolve);
      });
    }
  }

  private flushPauseWaiters(): void {
    const list = this.pauseWaiters;
    this.pauseWaiters = [];
    for (const resolve of list) resolve();
  }

  private async sendMissingChunks(): Promise<void> {
    const manifest = this.manifest!;
    const windowSize = this.options.windowSize ?? 4;

    while (!this.cancelled && !this.aborted) {
      const bitmap = this.bitmap!;
      if (bitmap.isComplete() && this.retryQueue.length === 0) {
        break;
      }

      await this.waitIfPaused();
      if (this.cancelled || this.aborted) break;

      const batch: number[] = [];
      while (batch.length < windowSize && this.retryQueue.length > 0) {
        const idx = this.retryQueue.shift()!;
        if (!batch.includes(idx)) batch.push(idx);
      }
      if (batch.length < windowSize) {
        const missing = bitmap.getMissingIndices(windowSize - batch.length);
        for (const idx of missing) {
          if (!batch.includes(idx)) batch.push(idx);
        }
      }

      if (batch.length === 0) break;

      const ackPromises = batch.map(
        (idx) =>
          new Promise<void>((resolve) => {
            this.pendingAckWaiters.set(idx, resolve);
          })
      );

      for (const idx of batch) {
        if (this.cancelled || this.aborted) break;
        await this.waitIfPaused();
        if (this.cancelled || this.aborted) break;
        const raw = await readFileChunk(
          this.options.filePath,
          idx,
          manifest.chunkSize,
          manifest.fileSize
        );
        const payload = this.options.beforeChunkEncrypt
          ? this.options.beforeChunkEncrypt(idx, raw)
          : raw;
        const frame = encryptChunk(idx, payload, this.token.key, manifest.transferId);
        await this.transport!.sendFrame(frame);
      }

      await Promise.all(ackPromises);
      await this.persistState();
    }
  }

  public async pause(): Promise<void> {
    if (this.paused || this.cancelled) return;
    this.paused = true;
    this.status = 'paused';
    await this.persistState();
    this.emitProgress();
    await this.sendControl({ type: 'pause' }).catch(() => undefined);
  }

  public async resume(): Promise<void> {
    if (!this.paused || this.cancelled) return;
    this.paused = false;
    this.status = 'transferring';
    this.flushPauseWaiters();
    this.emitProgress();
    await this.sendControl({ type: 'resume' }).catch(() => undefined);
  }

  public async cancel(): Promise<void> {
    if (this.cancelled) return;
    this.cancelled = true;
    this.status = 'cancelled';
    this.flushPauseWaiters();
    await this.sendControl({ type: 'cancel', reason: 'Cancelled by sender' }).catch(() => undefined);
    this.fail(new Error('Transfer cancelled'));
  }

  private fail(err: Error): void {
    this.aborted = true;
    for (const resolve of this.pendingAckWaiters.values()) {
      resolve();
    }
    this.pendingAckWaiters.clear();
    if (!this.verifiedSettled) {
      this.verifiedSettled = true;
      this.rejectVerified(err);
    }
    this.rejectAccept?.(err);
    this.flushPauseWaiters();
    if (this.status !== 'cancelled' && this.status !== 'paused' && this.status !== 'completed') {
      this.status = 'failed';
      this.emitProgress(err.message);
    }
    this.options.onError?.(err);
  }

  public close(): void {
    this.aborted = true;
    this.transport?.close();
    this.signaling.leaveRoom(this.token.roomId);
    this.signaling.close();
  }
}

export class ReceiverSession {
  private readonly options: ReceiverSessionOptions;
  private readonly token: ParsedShareToken;
  private readonly signaling: SignalingClient;
  private readonly progressTracker = new ProgressTracker();

  private manifest: FileManifest | null = null;
  private bitmap: ChunkBitmap | null = null;
  private partPath: string | null = null;
  private finalPath: string | null = null;
  private transport: PeerTransport | null = null;
  private status: TransferStatus = 'connecting';
  private connectionType: ConnectionType = 'connecting';

  private accepted = false;
  private cancelled = false;
  private aborted = false;
  private chunksSincePersist = 0;
  private joinRetriesLeft = 5;
  private joinRetryTimer: ReturnType<typeof setTimeout> | null = null;

  private manifestPromise!: Promise<FileManifest>;
  private resolveManifest!: (manifest: FileManifest) => void;
  private rejectManifest!: (err: Error) => void;
  private manifestSettled = false;

  private acceptGatePromise!: Promise<void>;
  private resolveAcceptGate!: () => void;
  private rejectAcceptGate!: (err: Error) => void;
  private acceptGateSettled = false;

  private completePromise!: Promise<string>;
  private resolveComplete!: (finalPath: string) => void;
  private rejectComplete!: (err: Error) => void;
  private completeSettled = false;

  // Serialize disk writes and verification cleanly in arrival order
  private frameQueue: Promise<void> = Promise.resolve();

  constructor(options: ReceiverSessionOptions) {
    this.options = options;
    this.token = parseShareToken(options.shareInput);
    this.signaling = new SignalingClient(options.signalingUrl, {
      onError: (err) => this.fail(err),
      onServerError: (code, msg) => {
        if (code === 'ROOM_NOT_FOUND' && this.joinRetriesLeft > 0 && !this.aborted && !this.cancelled) {
          this.joinRetriesLeft--;
          this.joinRetryTimer = setTimeout(() => {
            if (!this.aborted && !this.cancelled) {
              try {
                this.signaling.joinRoom(this.token.roomId);
              } catch (err) {
                this.fail(err instanceof Error ? err : new Error(String(err)));
              }
            }
          }, 100);
          return;
        }
        this.fail(new Error(`Signaling error (${code}): ${msg}`));
      },
    });
  }

  private emitProgress(customMessage?: string): void {
    if (!this.manifest || !this.bitmap) return;
    this.options.onProgress?.(
      this.progressTracker.snapshot(
        this.manifest.transferId,
        this.status,
        this.connectionType,
        this.bitmap,
        this.manifest,
        customMessage
      )
    );
  }

  private async persistState(): Promise<void> {
    if (!this.options.store || !this.manifest || !this.bitmap || !this.partPath) return;
    const existing = await this.options.store.load(this.manifest.transferId);
    const now = new Date().toISOString();
    const state: PersistedTransferState = {
      version: 1,
      transferId: this.manifest.transferId,
      roomId: this.token.roomId,
      role: 'receiver',
      filePath: this.partPath,
      finalPath: this.finalPath ?? undefined,
      manifest: this.manifest,
      bitmapBase64: this.bitmap.toBase64(),
      status: this.status,
      createdAt: existing?.createdAt ?? now,
      updatedAt: now,
    };
    await this.options.store.save(state);
  }

  public async start(): Promise<string> {
    this.manifestPromise = new Promise<FileManifest>((resolve, reject) => {
      this.resolveManifest = resolve;
      this.rejectManifest = reject;
    });
    this.manifestPromise.catch(() => undefined);

    this.acceptGatePromise = new Promise<void>((resolve, reject) => {
      this.resolveAcceptGate = resolve;
      this.rejectAcceptGate = reject;
    });
    this.acceptGatePromise.catch(() => undefined);

    this.completePromise = new Promise<string>((resolve, reject) => {
      this.resolveComplete = resolve;
      this.rejectComplete = reject;
    });
    this.completePromise.catch(() => undefined);

    await mkdir(this.options.destinationDir, { recursive: true });
    await this.signaling.connect();

    this.transport = new PeerTransport({
      role: 'receiver',
      roomId: this.token.roomId,
      signaling: this.signaling,
      iceServers: this.options.iceServers,
      iceTransportPolicy: this.options.iceTransportPolicy,
      onFrame: (frame) => {
        this.frameQueue = this.frameQueue
          .then(() => this.handleIncomingFrame(frame))
          .catch((err) => this.fail(err instanceof Error ? err : new Error(String(err))));
      },
      onConnectionTypeChange: (type) => {
        this.connectionType = type;
        this.emitProgress();
      },
      onPeerDisconnected: () => {
        if (!this.cancelled && this.status !== 'completed' && this.status !== 'failed') {
          this.status = 'paused';
          void this.persistState().catch(() => undefined);
          this.emitProgress('Connection lost — transfer paused and saved for resume');
          this.fail(new Error('Sender disconnected mid-transfer'));
        }
      },
      onError: (err) => this.fail(err),
    });

    this.signaling.joinRoom(this.token.roomId);
    await this.transport.waitForOpen();
    this.connectionType = this.transport.getConnectionType();

    const manifest = await this.manifestPromise;

    if (this.options.autoAccept) {
      await this.accept();
    } else {
      await this.acceptGatePromise;
    }

    return await this.completePromise;
  }

  public async accept(): Promise<void> {
    if (this.accepted || !this.manifest || !this.bitmap) return;
    this.accepted = true;
    this.status = 'transferring';
    this.emitProgress();
    await this.sendControl({
      type: 'accept',
      resumeBitmapBase64: this.bitmap.toBase64(),
    });
    if (!this.acceptGateSettled) {
      this.acceptGateSettled = true;
      this.resolveAcceptGate();
    }
  }

  public async reject(reason = 'Declined by receiver'): Promise<void> {
    this.cancelled = true;
    this.status = 'cancelled';
    await this.sendControl({ type: 'reject', reason }).catch(() => undefined);
    if (!this.acceptGateSettled) {
      this.acceptGateSettled = true;
      this.rejectAcceptGate(new Error(reason));
    }
    this.fail(new Error(reason));
  }

  public async pause(): Promise<void> {
    if (this.cancelled) return;
    this.status = 'paused';
    await this.persistState();
    this.emitProgress();
    await this.sendControl({ type: 'pause' }).catch(() => undefined);
  }

  public async resume(): Promise<void> {
    if (this.cancelled) return;
    this.status = 'transferring';
    this.emitProgress();
    await this.sendControl({ type: 'resume' }).catch(() => undefined);
  }

  public async cancel(): Promise<void> {
    this.cancelled = true;
    this.status = 'cancelled';
    await this.sendControl({ type: 'cancel', reason: 'Cancelled by receiver' }).catch(() => undefined);
    this.fail(new Error('Transfer cancelled'));
  }

  private async sendControl(message: ControlMessage): Promise<void> {
    if (!this.transport) return;
    const frame = encryptControl(message, this.token.key);
    await this.transport.sendFrame(frame);
  }

  private async handleIncomingFrame(frame: Uint8Array): Promise<void> {
    if (frame.byteLength === 0 || this.cancelled) return;

    if (frame[0] === FRAME_TYPE_CONTROL) {
      let msg: ControlMessage;
      try {
        msg = decryptControl(frame, this.token.key);
      } catch {
        this.fail(new Error('Received invalid or tampered control message'));
        return;
      }
      await this.handleControlMessage(msg);
      return;
    }

    if (frame[0] === FRAME_TYPE_CHUNK) {
      await this.handleChunkFrame(frame);
    }
  }

  private async handleControlMessage(msg: ControlMessage): Promise<void> {
    switch (msg.type) {
      case 'manifest': {
        const manifest = msg.manifest;
        this.manifest = manifest;
        const safeName = sanitizeFileName(manifest.fileName);
        this.finalPath = join(this.options.destinationDir, safeName);
        this.partPath = join(this.options.destinationDir, `${safeName}.${manifest.transferId}.part`);

        const saved = this.options.store
          ? await this.options.store.load(manifest.transferId)
          : null;
        const isResume = Boolean(
          saved &&
            saved.role === 'receiver' &&
            saved.manifest.fileHash === manifest.fileHash &&
            saved.manifest.chunkCount === manifest.chunkCount
        );

        if (isResume && saved) {
          this.partPath = saved.filePath;
          this.bitmap = ChunkBitmap.fromBase64(manifest.chunkCount, saved.bitmapBase64);
        } else {
          this.bitmap = new ChunkBitmap(manifest.chunkCount);
          await this.persistState();
        }

        this.status = 'awaiting-acceptance';
        this.emitProgress();
        this.options.onManifest?.(manifest, isResume);
        if (!this.manifestSettled) {
          this.manifestSettled = true;
          this.resolveManifest(manifest);
        }
        break;
      }
      case 'pause':
        this.status = 'paused';
        await this.persistState();
        this.emitProgress();
        break;
      case 'resume':
        this.status = 'transferring';
        this.emitProgress();
        break;
      case 'cancel':
        this.cancelled = true;
        this.status = 'cancelled';
        this.fail(new Error(msg.reason ?? 'Transfer cancelled by sender'));
        break;
      case 'transfer-complete':
        await this.tryFinalizeTransfer();
        break;
    }
  }

  private async handleChunkFrame(frame: Uint8Array): Promise<void> {
    if (!this.manifest || !this.bitmap || !this.partPath) return;

    let chunkIndex: number;
    let plaintext: Buffer;
    try {
      const decrypted = decryptChunk(frame, this.token.key, this.manifest.transferId);
      chunkIndex = decrypted.chunkIndex;
      plaintext = decrypted.plaintext;
    } catch {
      // Decryption/GCM failure: extract index if header is readable, otherwise fail
      if (frame.byteLength >= 5) {
        const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
        const suspectIdx = view.getUint32(1, false);
        await this.sendControl({
          type: 'chunk-nack',
          chunkIndex: suspectIdx,
          reason: 'decrypt-failed',
        });
      }
      return;
    }

    if (chunkIndex < 0 || chunkIndex >= this.manifest.chunkCount) {
      return;
    }

    if (!verifyChunkHash(plaintext, this.manifest.chunkHashes[chunkIndex])) {
      await this.sendControl({
        type: 'chunk-nack',
        chunkIndex,
        reason: 'hash-mismatch',
      });
      return;
    }

    await writeFileChunk(this.partPath, chunkIndex, this.manifest.chunkSize, plaintext);
    const newlyMarked = this.bitmap.markReceived(chunkIndex);
    if (newlyMarked) {
      this.progressTracker.recordBytes(plaintext.byteLength);
    }

    this.chunksSincePersist++;
    const persistInterval = this.options.persistEveryChunks ?? 8;
    if (this.chunksSincePersist >= persistInterval || this.bitmap.isComplete()) {
      this.chunksSincePersist = 0;
      await this.persistState();
    }

    this.emitProgress();
    await this.sendControl({ type: 'chunk-ack', chunkIndex });
  }

  private async tryFinalizeTransfer(): Promise<void> {
    if (!this.manifest || !this.bitmap || !this.partPath || !this.finalPath) return;
    if (!this.bitmap.isComplete()) {
      // Wait for NACKed chunks to arrive and be acked
      return;
    }

    this.status = 'verifying';
    this.emitProgress();

    // Handle zero-byte file where no chunk writes created .part yet
    if (this.manifest.fileSize === 0) {
      await writeFileChunk(this.partPath, 0, this.manifest.chunkSize, new Uint8Array(0));
    }

    const integrity = await verifyFileIntegrity(this.partPath, this.manifest);
    if (!integrity.ok) {
      const msg = `Whole-file hash verification failed (expected ${integrity.expectedFileHash}, got ${integrity.actualFileHash})`;
      await this.sendControl({ type: 'transfer-error', message: msg }).catch(() => undefined);
      this.fail(new Error(msg));
      return;
    }

    await rename(this.partPath, this.finalPath);
    this.status = 'completed';
    await this.persistState();
    this.emitProgress();
    await this.sendControl({
      type: 'transfer-verified',
      fileHash: this.manifest.fileHash,
    });

    if (!this.completeSettled) {
      this.completeSettled = true;
      this.resolveComplete(this.finalPath);
    }
  }

  private fail(err: Error): void {
    this.aborted = true;
    if (this.joinRetryTimer) {
      clearTimeout(this.joinRetryTimer);
      this.joinRetryTimer = null;
    }
    if (!this.manifestSettled) {
      this.manifestSettled = true;
      this.rejectManifest(err);
    }
    if (!this.acceptGateSettled) {
      this.acceptGateSettled = true;
      this.rejectAcceptGate(err);
    }
    if (!this.completeSettled) {
      this.completeSettled = true;
      this.rejectComplete(err);
    }
    if (this.status !== 'cancelled' && this.status !== 'paused' && this.status !== 'completed') {
      this.status = 'failed';
      this.emitProgress(err.message);
    }
    this.options.onError?.(err);
  }

  public close(): void {
    this.aborted = true;
    if (this.joinRetryTimer) {
      clearTimeout(this.joinRetryTimer);
      this.joinRetryTimer = null;
    }
    this.transport?.close();
    this.signaling.leaveRoom(this.token.roomId);
    this.signaling.close();
  }
}
