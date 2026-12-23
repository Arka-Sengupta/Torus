export const DEFAULT_CHUNK_SIZE = 1024 * 1024; // 1 MiB
export const MIN_CHUNK_SIZE = 64 * 1024; // 64 KiB
export const MAX_CHUNK_SIZE = 16 * 1024 * 1024; // 16 MiB

export interface FileManifest {
  /** Schema version for forward compatibility */
  version: 1;
  /** Deterministic or unique transfer identifier (hex SHA-256 prefix or UUID) */
  transferId: string;
  /** Sanitized base file name (no directory traversal) */
  fileName: string;
  /** Total file size in bytes */
  fileSize: number;
  /** Fixed chunk size in bytes (last chunk may be smaller) */
  chunkSize: number;
  /** Total number of chunks */
  chunkCount: number;
  /** Lowercase hex SHA-256 hash per chunk, indexed by chunkIndex */
  chunkHashes: string[];
  /** Lowercase hex SHA-256 hash of the entire file */
  fileHash: string;
}
