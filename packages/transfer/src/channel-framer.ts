import type { DataChannel } from 'node-datachannel';

const DEFAULT_MAX_SLICE_BYTES = 48 * 1024; // 48 KiB (safely below 64 KiB SCTP floor)
const DEFAULT_HIGH_WATER_MARK = 2 * 1024 * 1024; // 2 MiB
const DEFAULT_LOW_WATER_MARK = 512 * 1024; // 512 KiB
const DEFAULT_MAX_FRAME_BYTES = 32 * 1024 * 1024; // 32 MiB sanity cap

export interface BackpressureOptions {
  sliceBytes?: number;
  highWaterMark?: number;
  lowWaterMark?: number;
  isAborted?: () => boolean;
}

/**
 * Reassembles 4-byte length-prefixed frames delivered over an ordered reliable DataChannel.
 */
export class FrameReassembler {
  private readonly maxFrameBytes: number;
  private readonly onFrame: (frame: Uint8Array) => void;

  private headerBuf = new Uint8Array(4);
  private headerOffset = 0;
  private expectedLength = -1;
  private bodyBuf: Uint8Array | null = null;
  private bodyOffset = 0;

  constructor(onFrame: (frame: Uint8Array) => void, maxFrameBytes = DEFAULT_MAX_FRAME_BYTES) {
    this.onFrame = onFrame;
    this.maxFrameBytes = maxFrameBytes;
  }

  public push(chunk: Uint8Array): void {
    let pos = 0;
    while (pos < chunk.byteLength) {
      if (this.expectedLength === -1) {
        const needed = 4 - this.headerOffset;
        const take = Math.min(needed, chunk.byteLength - pos);
        this.headerBuf.set(chunk.subarray(pos, pos + take), this.headerOffset);
        this.headerOffset += take;
        pos += take;

        if (this.headerOffset === 4) {
          const view = new DataView(this.headerBuf.buffer, this.headerBuf.byteOffset, 4);
          const length = view.getUint32(0, false);
          if (length === 0 || length > this.maxFrameBytes) {
            this.reset();
            throw new RangeError(`Invalid frame length: ${length}`);
          }
          this.expectedLength = length;
          this.bodyBuf = new Uint8Array(length);
          this.bodyOffset = 0;
        }
      } else if (this.bodyBuf) {
        const needed = this.expectedLength - this.bodyOffset;
        const take = Math.min(needed, chunk.byteLength - pos);
        this.bodyBuf.set(chunk.subarray(pos, pos + take), this.bodyOffset);
        this.bodyOffset += take;
        pos += take;

        if (this.bodyOffset === this.expectedLength) {
          const completed = this.bodyBuf;
          this.reset();
          this.onFrame(completed);
        }
      }
    }
  }

  public reset(): void {
    this.headerOffset = 0;
    this.expectedLength = -1;
    this.bodyBuf = null;
    this.bodyOffset = 0;
  }
}

export function frameWithLengthPrefix(frame: Uint8Array): Uint8Array {
  const out = new Uint8Array(4 + frame.byteLength);
  const view = new DataView(out.buffer, out.byteOffset, 4);
  view.setUint32(0, frame.byteLength, false);
  out.set(frame, 4);
  return out;
}

export class BackpressureController {
  private readonly dc: DataChannel;
  private readonly highWaterMark: number;
  private readonly lowWaterMark: number;
  private readonly sliceBytes: number;
  private readonly isAborted?: () => boolean;
  private drainWaiters: Array<() => void> = [];
  private closed = false;

  constructor(dc: DataChannel, options: BackpressureOptions = {}) {
    this.dc = dc;
    this.highWaterMark = options.highWaterMark ?? DEFAULT_HIGH_WATER_MARK;
    this.lowWaterMark = options.lowWaterMark ?? DEFAULT_LOW_WATER_MARK;
    this.isAborted = options.isAborted;

    const dcMax = dc.maxMessageSize();
    const safeCap = dcMax > 1024 ? Math.min(DEFAULT_MAX_SLICE_BYTES, dcMax - 256) : DEFAULT_MAX_SLICE_BYTES;
    this.sliceBytes = options.sliceBytes ?? safeCap;

    dc.setBufferedAmountLowThreshold(this.lowWaterMark);
    dc.onBufferedAmountLow(() => {
      this.flushWaiters();
    });
    dc.onClosed(() => {
      this.closed = true;
      this.flushWaiters();
    });
    dc.onError(() => {
      this.closed = true;
      this.flushWaiters();
    });
  }

  private flushWaiters(): void {
    const waiters = this.drainWaiters;
    this.drainWaiters = [];
    for (const resolve of waiters) {
      resolve();
    }
  }

  private async waitForDrain(): Promise<void> {
    if (this.closed || !this.dc.isOpen()) {
      throw new Error('DataChannel closed while waiting for buffer drain');
    }
    if (this.isAborted?.()) {
      throw new Error('Transfer aborted while waiting for buffer drain');
    }
    if (this.dc.bufferedAmount() <= this.lowWaterMark) {
      return;
    }

    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        resolve();
      }, 50);
      this.drainWaiters.push(() => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  public async sendFrame(frame: Uint8Array): Promise<void> {
    const packet = frameWithLengthPrefix(frame);
    let offset = 0;

    while (offset < packet.byteLength) {
      if (this.closed || !this.dc.isOpen()) {
        throw new Error('DataChannel is not open');
      }
      if (this.isAborted?.()) {
        throw new Error('Transfer aborted');
      }

      if (this.dc.bufferedAmount() >= this.highWaterMark) {
        await this.waitForDrain();
        continue;
      }

      const end = Math.min(offset + this.sliceBytes, packet.byteLength);
      const slice = packet.subarray(offset, end);
      const ok = this.dc.sendMessageBinary(slice);
      if (!ok) {
        throw new Error('DataChannel sendMessageBinary failed');
      }
      offset = end;
    }
  }
}
