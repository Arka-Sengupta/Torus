import { describe, expect, it } from 'vitest';
import { generateShareToken, KEY_BYTES, parseShareToken } from '../src/share-token.js';

describe('share-token', () => {
  it('generates and parses both link and code formats', () => {
    const generated = generateShareToken();
    expect(generated.key.byteLength).toBe(KEY_BYTES);
    expect(generated.roomId).toMatch(/^[23456789A-HJ-NP-Z]{4}-[23456789A-HJ-NP-Z]{4}$/);

    const fromLink = parseShareToken(generated.shareLink);
    expect(fromLink.roomId).toBe(generated.roomId);
    expect(Buffer.from(fromLink.key).equals(Buffer.from(generated.key))).toBe(true);

    const fromCode = parseShareToken(generated.shareCode);
    expect(fromCode.roomId).toBe(generated.roomId);
    expect(Buffer.from(fromCode.key).equals(Buffer.from(generated.key))).toBe(true);
  });

  it('normalizes lowercase and hyphenless room codes', () => {
    const generated = generateShareToken();
    const compact = `${generated.roomId.replace('-', '').toLowerCase()}.${generated.keyBase64Url}`;
    const parsed = parseShareToken(`  ${compact}  `);
    expect(parsed.roomId).toBe(generated.roomId);
  });

  it('rejects invalid tokens and wrong key lengths', () => {
    expect(() => parseShareToken('not-a-valid-token')).toThrow();
    expect(() => parseShareToken('torus://ABCD-EFGH')).toThrow();
    expect(() => parseShareToken('ABCD-EFGH.c2hvcnQ')).toThrow();
    expect(() => parseShareToken('0000-1111.AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA')).toThrow();
  });
});
