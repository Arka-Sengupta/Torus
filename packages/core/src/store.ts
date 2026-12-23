import { mkdir, open, readdir, readFile, rename, rm } from 'node:fs/promises';
import { join } from 'node:path';
import type { PersistedTransferState } from '@torus/protocol';

export interface TransferStore {
  save(state: PersistedTransferState): Promise<void>;
  load(transferId: string): Promise<PersistedTransferState | null>;
  list(): Promise<PersistedTransferState[]>;
  delete(transferId: string): Promise<void>;
}

function assertSafeId(transferId: string): string {
  if (!/^[a-zA-Z0-9_-]{1,128}$/.test(transferId)) {
    throw new Error(`Unsafe transferId: ${transferId}`);
  }
  return transferId;
}

export class JsonTransferStore implements TransferStore {
  private readonly dirPath: string;

  constructor(dirPath: string) {
    this.dirPath = dirPath;
  }

  private statePath(transferId: string): string {
    return join(this.dirPath, `${assertSafeId(transferId)}.state.json`);
  }

  public async save(state: PersistedTransferState): Promise<void> {
    await mkdir(this.dirPath, { recursive: true });
    const target = this.statePath(state.transferId);
    const temp = `${target}.${process.pid}.${Date.now()}.tmp`;

    const payload = JSON.stringify(state, null, 2);
    const handle = await open(temp, 'w');
    try {
      await handle.writeFile(payload, 'utf8');
      await handle.sync();
    } finally {
      await handle.close();
    }

    await rename(temp, target);
  }

  public async load(transferId: string): Promise<PersistedTransferState | null> {
    const target = this.statePath(transferId);
    try {
      const raw = await readFile(target, 'utf8');
      return JSON.parse(raw) as PersistedTransferState;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
        return null;
      }
      throw err;
    }
  }

  public async list(): Promise<PersistedTransferState[]> {
    let entries: string[];
    try {
      entries = await readdir(this.dirPath);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
        return [];
      }
      throw err;
    }

    const states: PersistedTransferState[] = [];
    for (const entry of entries) {
      if (!entry.endsWith('.state.json')) continue;
      try {
        const raw = await readFile(join(this.dirPath, entry), 'utf8');
        states.push(JSON.parse(raw) as PersistedTransferState);
      } catch {
        // Ignore corrupted or mid-flight state files so listing remains resilient
      }
    }
    return states;
  }

  public async delete(transferId: string): Promise<void> {
    await rm(this.statePath(transferId), { force: true });
  }
}
