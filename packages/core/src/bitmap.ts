/**
 * Compact bitset tracking which fixed-size chunks have been confirmed/received.
 */
export class ChunkBitmap {
  public readonly chunkCount: number;
  private readonly bytes: Uint8Array;
  private count: number;

  constructor(chunkCount: number, initialBytes?: Uint8Array) {
    if (!Number.isInteger(chunkCount) || chunkCount < 0) {
      throw new RangeError(`Invalid chunkCount: ${chunkCount}`);
    }
    this.chunkCount = chunkCount;
    const requiredBytes = Math.ceil(chunkCount / 8);

    if (initialBytes) {
      if (initialBytes.byteLength !== requiredBytes) {
        throw new RangeError(
          `Expected ${requiredBytes} bitmap bytes for ${chunkCount} chunks, got ${initialBytes.byteLength}`
        );
      }
      this.bytes = new Uint8Array(initialBytes);
      // Clear any padding bits beyond chunkCount so count stays accurate
      this.maskTrailingBits();
      this.count = this.recount();
    } else {
      this.bytes = new Uint8Array(requiredBytes);
      this.count = 0;
    }
  }

  private maskTrailingBits(): void {
    const remainder = this.chunkCount % 8;
    if (remainder !== 0 && this.bytes.length > 0) {
      const mask = (1 << remainder) - 1;
      this.bytes[this.bytes.length - 1] &= mask;
    }
  }

  private assertIndex(index: number): void {
    if (!Number.isInteger(index) || index < 0 || index >= this.chunkCount) {
      throw new RangeError(`Chunk index ${index} out of bounds [0, ${this.chunkCount})`);
    }
  }

  private recount(): number {
    let total = 0;
    for (let i = 0; i < this.chunkCount; i++) {
      if (this.has(i)) total++;
    }
    return total;
  }

  public has(index: number): boolean {
    this.assertIndex(index);
    const byteIdx = index >>> 3;
    const bitIdx = index & 7;
    return (this.bytes[byteIdx] & (1 << bitIdx)) !== 0;
  }

  public markReceived(index: number): boolean {
    this.assertIndex(index);
    const byteIdx = index >>> 3;
    const bitIdx = index & 7;
    const mask = 1 << bitIdx;
    if ((this.bytes[byteIdx] & mask) !== 0) {
      return false;
    }
    this.bytes[byteIdx] |= mask;
    this.count++;
    return true;
  }

  public clear(index: number): boolean {
    this.assertIndex(index);
    const byteIdx = index >>> 3;
    const bitIdx = index & 7;
    const mask = 1 << bitIdx;
    if ((this.bytes[byteIdx] & mask) === 0) {
      return false;
    }
    this.bytes[byteIdx] &= ~mask;
    this.count--;
    return true;
  }

  public get receivedCount(): number {
    return this.count;
  }

  public isComplete(): boolean {
    return this.count === this.chunkCount;
  }

  public getMissingIndices(limit?: number): number[] {
    const missing: number[] = [];
    for (let i = 0; i < this.chunkCount; i++) {
      if (!this.has(i)) {
        missing.push(i);
        if (limit !== undefined && missing.length >= limit) {
          break;
        }
      }
    }
    return missing;
  }

  public toBase64(): string {
    return Buffer.from(this.bytes).toString('base64');
  }

  public static fromBase64(chunkCount: number, base64: string): ChunkBitmap {
    const buf = Buffer.from(base64, 'base64');
    return new ChunkBitmap(chunkCount, new Uint8Array(buf));
  }
}
