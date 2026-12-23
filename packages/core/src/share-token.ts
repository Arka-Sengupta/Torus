import { randomBytes } from 'node:crypto';
import type { ShareTokenParts } from '@torus/protocol';

// Unambiguous Crockford-style base32 alphabet (excludes 0, 1, I, O)
const ROOM_ALPHABET = '23456789ABCDEFGHJKLMNPQRSTUVWXYZ';
const ROOM_ID_LENGTH = 8;
export const KEY_BYTES = 32; // AES-256

export interface ParsedShareToken extends ShareTokenParts {
  key: Uint8Array;
}

function generateRoomId(): string {
  const bytes = randomBytes(ROOM_ID_LENGTH);
  let raw = '';
  for (let i = 0; i < ROOM_ID_LENGTH; i++) {
    raw += ROOM_ALPHABET[bytes[i] % ROOM_ALPHABET.length];
  }
  return `${raw.slice(0, 4)}-${raw.slice(4)}`;
}

export function normalizeRoomId(input: string): string {
  const cleaned = input.trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
  if (cleaned.length !== ROOM_ID_LENGTH) {
    throw new Error(`Invalid room code length: expected ${ROOM_ID_LENGTH} characters`);
  }
  for (const ch of cleaned) {
    if (!ROOM_ALPHABET.includes(ch)) {
      throw new Error(`Invalid character '${ch}' in room code`);
    }
  }
  return `${cleaned.slice(0, 4)}-${cleaned.slice(4)}`;
}

export function generateShareToken(): ParsedShareToken {
  const roomId = generateRoomId();
  const key = new Uint8Array(randomBytes(KEY_BYTES));
  const keyBase64Url = Buffer.from(key).toString('base64url');
  return {
    roomId,
    key,
    keyBase64Url,
    shareLink: `torus://${roomId}#${keyBase64Url}`,
    shareCode: `${roomId}.${keyBase64Url}`,
  };
}

/**
 * Parses either `torus://<roomId>#<key>` or `<roomId>.<key>`.
 * The key stays client-side and is never sent to signaling.
 */
export function parseShareToken(input: string): ParsedShareToken {
  const trimmed = input.trim();
  let rawRoom: string;
  let rawKey: string;

  if (trimmed.toLowerCase().startsWith('torus://')) {
    const withoutScheme = trimmed.slice('torus://'.length);
    const hashIdx = withoutScheme.indexOf('#');
    if (hashIdx === -1) {
      throw new Error('Invalid share link: missing #key fragment');
    }
    rawRoom = withoutScheme.slice(0, hashIdx).replace(/\/+$/, '');
    rawKey = withoutScheme.slice(hashIdx + 1);
  } else {
    const dotIdx = trimmed.indexOf('.');
    if (dotIdx === -1) {
      throw new Error('Invalid share code: expected format ROOM-CODE.KEY');
    }
    rawRoom = trimmed.slice(0, dotIdx);
    rawKey = trimmed.slice(dotIdx + 1);
  }

  const roomId = normalizeRoomId(rawRoom);
  const keyBuf = Buffer.from(rawKey.trim(), 'base64url');
  if (keyBuf.byteLength !== KEY_BYTES) {
    throw new Error(`Invalid encryption key length: expected ${KEY_BYTES} bytes`);
  }
  const key = new Uint8Array(keyBuf);
  const keyBase64Url = keyBuf.toString('base64url');

  return {
    roomId,
    key,
    keyBase64Url,
    shareLink: `torus://${roomId}#${keyBase64Url}`,
    shareCode: `${roomId}.${keyBase64Url}`,
  };
}
