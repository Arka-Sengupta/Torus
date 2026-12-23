import type { FileManifest } from './manifest.js';
import type { PeerRole } from './signaling.js';

export type ConnectionType = 'connecting' | 'direct' | 'relay';

export type TransferStatus =
  | 'waiting-for-peer'
  | 'connecting'
  | 'awaiting-acceptance'
  | 'transferring'
  | 'paused'
  | 'verifying'
  | 'completed'
  | 'failed'
  | 'cancelled';

export interface PersistedTransferState {
  version: 1;
  transferId: string;
  roomId: string;
  role: PeerRole;
  /** Source file path (sender) or partial destination path (receiver) */
  filePath: string;
  /** Final destination path once verified (receiver) */
  finalPath?: string;
  manifest: FileManifest;
  /** Base64-encoded bitset of chunks confirmed/received */
  bitmapBase64: string;
  status: TransferStatus;
  createdAt: string;
  updatedAt: string;
  errorMessage?: string;
}

export interface ShareTokenParts {
  roomId: string;
  /** Raw 32-byte AES-256-GCM key encoded as base64url (never sent to signaling) */
  keyBase64Url: string;
  /** Canonical share link: torus://<roomId>#<keyBase64Url> */
  shareLink: string;
  /** Compact copyable share code: <roomId>.<keyBase64Url> */
  shareCode: string;
}
