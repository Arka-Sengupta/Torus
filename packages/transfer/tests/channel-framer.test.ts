import { describe, expect, it } from 'vitest';
import { FrameReassembler, frameWithLengthPrefix } from '../src/channel-framer.js';

describe('FrameReassembler', () => {
  it('reassembles frames split across arbitrary slice boundaries', () => {
    const received: Uint8Array[] = [];
    const reassembler = new FrameReassembler((frame) => received.push(frame));

    const f1 = new Uint8Array([1, 2, 3, 4, 5, 6]);
    const f2 = new Uint8Array([10, 20, 30]);
    const combined = Buffer.concat([frameWithLengthPrefix(f1), frameWithLengthPrefix(f2)]);

    // Feed in uneven chunks: 2 bytes, 5 bytes, then the rest
    reassembler.push(combined.subarray(0, 2));
    reassembler.push(combined.subarray(2, 7));
    reassembler.push(combined.subarray(7));

    expect(received).toHaveLength(2);
    expect(Array.from(received[0])).toEqual([1, 2, 3, 4, 5, 6]);
    expect(Array.from(received[1])).toEqual([10, 20, 30]);
  });

  it('rejects zero-length or oversized frames', () => {
    const reassembler = new FrameReassembler(() => undefined, 1024);
    const badZero = new Uint8Array([0, 0, 0, 0]);
    expect(() => reassembler.push(badZero)).toThrow();

    const tooBig = new Uint8Array([0, 0, 10, 0]); // 2560 > 1024
    expect(() => reassembler.push(tooBig)).toThrow();
  });
});
