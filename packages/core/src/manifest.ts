import { createHash, randomUUID } from 'node:crypto';
import { open, type FileHandle } from 'node:fs/promises';
import { basename } from 'node:path';
import {
  DEFAULT_CHUNK_SIZE,
  MAX_CHUNK_SIZE,
  MIN_CHUNK_SIZE,
  type FileManifest,
} from '@torus/protocol';

export interface BuildManifestOptions {
  chunkSize?: number;
  transferId?: string;
  onProgress?: (bytesProcessed: number, totalBytes: number) => void;
}

export interface IntegrityResult {
  ok: boolean;
  expectedFileHash: string;
  actualFileHash: string;
}

export function sha256Hex(data: Uint8Array): string {
  return createHash('sha256').update(data).digest('hex');
}

export function verifyChunkHash(data: Uint8Array, expectedHex: string): boolean {
  return sha256Hex(data) === expectedHex.toLowerCase();
}

export function sanitizeFileName(rawPathOrName: string): string {
  // Handle both Windows and POSIX separators regardless of current OS
  const normalized = rawPathOrName.replace(/\\/g, '/');
  const base = basename(normalized).replace(/[\x00-\x1f<>:"/\\|?*]/g, '_').trim();
  if (!base || base === '.' || base === '..') {
    return 'received-file';
  }
  return base;
}

async function readExactAt(
  handle: FileHandle,
  buffer: Buffer,
  length: number,
  position: number
): Promise<number> {
  let totalRead = 0;
  while (totalRead < length) {
    const { bytesRead } = await handle.read(
      buffer,
      totalRead,
      length - totalRead,
      position + totalRead
    );
    if (bytesRead === 0) break;
    totalRead += bytesRead;
  }
  return totalRead;
}

async function writeExactAt(
  handle: FileHandle,
  data: Uint8Array,
  position: number
): Promise<void> {
  let totalWritten = 0;
  while (totalWritten < data.byteLength) {
    const { bytesWritten } = await handle.write(
      data,
      totalWritten,
      data.byteLength - totalWritten,
      position + totalWritten
    );
    if (bytesWritten === 0) {
      throw new Error(`Short write at byte offset ${position + totalWritten}`);
    }
    totalWritten += bytesWritten;
  }
}

export async function buildManifestFromFile(
  filePath: string,
  options: BuildManifestOptions = {}
): Promise<FileManifest> {
  const chunkSize = options.chunkSize ?? DEFAULT_CHUNK_SIZE;
  if (!Number.isInteger(chunkSize) || chunkSize < MIN_CHUNK_SIZE || chunkSize > MAX_CHUNK_SIZE) {
    throw new RangeError(
      `chunkSize must be between ${MIN_CHUNK_SIZE} and ${MAX_CHUNK_SIZE} bytes`
    );
  }

  const handle = await open(filePath, 'r');
  try {
    const stat = await handle.stat();
    const fileSize = stat.size;
    const chunkCount = fileSize === 0 ? 0 : Math.ceil(fileSize / chunkSize);
    const chunkHashes: string[] = new Array(chunkCount);
    const fileHasher = createHash('sha256');
    const buffer = Buffer.allocUnsafe(Math.min(chunkSize, Math.max(fileSize, 1)));

    let offset = 0;
    for (let i = 0; i < chunkCount; i++) {
      const targetLen = Math.min(chunkSize, fileSize - offset);
      const bytesRead = await readExactAt(handle, buffer, targetLen, offset);
      if (bytesRead !== targetLen) {
        throw new Error(`Unexpected EOF while reading chunk ${i} of ${filePath}`);
      }
      const slice = buffer.subarray(0, bytesRead);
      chunkHashes[i] = sha256Hex(slice);
      fileHasher.update(slice);
      offset += bytesRead;
      options.onProgress?.(offset, fileSize);
    }

    const fileHash = fileHasher.digest('hex');
    return {
      version: 1,
      transferId: options.transferId ?? randomUUID(),
      fileName: sanitizeFileName(filePath),
      fileSize,
      chunkSize,
      chunkCount,
      chunkHashes,
      fileHash,
    };
  } finally {
    await handle.close();
  }
}

export async function readFileChunk(
  filePath: string,
  chunkIndex: number,
  chunkSize: number,
  fileSize: number
): Promise<Buffer> {
  const offset = chunkIndex * chunkSize;
  if (offset < 0 || offset >= fileSize) {
    throw new RangeError(`Chunk ${chunkIndex} offset ${offset} out of bounds for size ${fileSize}`);
  }
  const targetLen = Math.min(chunkSize, fileSize - offset);
  const buffer = Buffer.allocUnsafe(targetLen);

  const handle = await open(filePath, 'r');
  try {
    const bytesRead = await readExactAt(handle, buffer, targetLen, offset);
    if (bytesRead !== targetLen) {
      throw new Error(`Unexpected EOF reading chunk ${chunkIndex}: got ${bytesRead}/${targetLen}`);
    }
    return buffer;
  } finally {
    await handle.close();
  }
}

export async function writeFileChunk(
  filePath: string,
  chunkIndex: number,
  chunkSize: number,
  data: Uint8Array
): Promise<void> {
  const offset = chunkIndex * chunkSize;
  // Use 'r+' if file exists, otherwise create with 'w+'
  let handle: FileHandle;
  try {
    handle = await open(filePath, 'r+');
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === 'ENOENT') {
      handle = await open(filePath, 'w+');
    } else {
      throw err;
    }
  }

  try {
    await writeExactAt(handle, data, offset);
  } finally {
    await handle.close();
  }
}

export async function verifyFileIntegrity(
  filePath: string,
  manifest: FileManifest,
  onProgress?: (bytesVerified: number, totalBytes: number) => void
): Promise<IntegrityResult> {
  const handle = await open(filePath, 'r');
  try {
    const stat = await handle.stat();
    if (stat.size !== manifest.fileSize) {
      return {
        ok: false,
        expectedFileHash: manifest.fileHash,
        actualFileHash: `size-mismatch:${stat.size}!=${manifest.fileSize}`,
      };
    }

    const fileHasher = createHash('sha256');
    const readSize = Math.min(manifest.chunkSize, Math.max(manifest.fileSize, 1));
    const buffer = Buffer.allocUnsafe(readSize);

    let offset = 0;
    while (offset < manifest.fileSize) {
      const targetLen = Math.min(readSize, manifest.fileSize - offset);
      const bytesRead = await readExactAt(handle, buffer, targetLen, offset);
      if (bytesRead !== targetLen) {
        throw new Error(`Unexpected EOF verifying ${filePath} at offset ${offset}`);
      }
      fileHasher.update(buffer.subarray(0, bytesRead));
      offset += bytesRead;
      onProgress?.(offset, manifest.fileSize);
    }

    const actualFileHash = fileHasher.digest('hex');
    return {
      ok: actualFileHash === manifest.fileHash.toLowerCase(),
      expectedFileHash: manifest.fileHash,
      actualFileHash,
    };
  } finally {
    await handle.close();
  }
}
