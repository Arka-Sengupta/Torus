import type { ConnectionType, IceCandidatePayload, PeerRole, SdpPayload } from '@torus/protocol';
import {
  PeerConnection,
  cleanup as ndcCleanup,
  type DataChannel,
  type IceServer,
  type TransportPolicy,
} from 'node-datachannel';
import { BackpressureController, FrameReassembler } from './channel-framer.js';
import { SignalingClient } from './signaling-client.js';

export const DEFAULT_ICE_SERVERS: Array<string | IceServer> = ['stun:stun.l.google.com:19302'];

export interface PeerTransportOptions {
  role: PeerRole;
  roomId: string;
  signaling: SignalingClient;
  iceServers?: Array<string | IceServer>;
  iceTransportPolicy?: TransportPolicy;
  onFrame: (frame: Uint8Array) => void;
  onConnectionTypeChange?: (connectionType: ConnectionType) => void;
  onPeerDisconnected?: () => void;
  onError?: (err: Error) => void;
}

export function cleanupWebRtcRuntime(): void {
  ndcCleanup();
}

export class PeerTransport {
  private readonly role: PeerRole;
  private readonly roomId: string;
  private readonly signaling: SignalingClient;
  private readonly pc: PeerConnection;
  private readonly reassembler: FrameReassembler;
  private readonly options: PeerTransportOptions;

  private dc: DataChannel | null = null;
  private backpressure: BackpressureController | null = null;
  private remoteDescSet = false;
  private pendingRemoteCandidates: IceCandidatePayload[] = [];
  private connectionType: ConnectionType = 'connecting';
  private closed = false;

  private openPromise: Promise<void>;
  private resolveOpen!: () => void;
  private rejectOpen!: (err: Error) => void;
  private openSettled = false;

  constructor(options: PeerTransportOptions) {
    this.options = options;
    this.role = options.role;
    this.roomId = options.roomId;
    this.signaling = options.signaling;

    this.openPromise = new Promise<void>((resolve, reject) => {
      this.resolveOpen = resolve;
      this.rejectOpen = reject;
    });

    this.reassembler = new FrameReassembler((frame) => {
      options.onFrame(frame);
    });

    this.pc = new PeerConnection(`torus-${options.role}-${options.roomId}`, {
      iceServers: options.iceServers ?? DEFAULT_ICE_SERVERS,
      iceTransportPolicy: options.iceTransportPolicy ?? 'all',
      maxMessageSize: 256 * 1024,
    });

    this.wirePeerConnection();
    this.wireSignaling();
  }

  private wirePeerConnection(): void {
    this.pc.onLocalDescription((sdp, type) => {
      if (this.closed) return;
      if (type === 'offer') {
        this.signaling.sendOffer(this.roomId, { type: 'offer', sdp });
      } else if (type === 'answer') {
        this.signaling.sendAnswer(this.roomId, { type: 'answer', sdp });
      }
    });

    this.pc.onLocalCandidate((candidate, sdpMid) => {
      if (this.closed) return;
      this.signaling.sendIceCandidate(this.roomId, {
        candidate,
        sdpMid,
      });
    });

    this.pc.onStateChange((state) => {
      if (this.closed) return;
      if (state === 'connected') {
        this.refreshConnectionType();
      } else if (state === 'disconnected' || state === 'failed' || state === 'closed') {
        const err = new Error(`Peer connection ${state}`);
        if (!this.openSettled) {
          this.openSettled = true;
          this.rejectOpen(err);
        }
        this.options.onPeerDisconnected?.();
      }
    });

    this.pc.onDataChannel((dc) => {
      if (this.role === 'receiver') {
        this.attachDataChannel(dc);
      }
    });
  }

  private wireSignaling(): void {
    this.signaling.setEvents({
      onPeerJoined: () => {
        if (this.role === 'sender' && !this.closed) {
          this.startOffer();
        }
      },
      onOffer: (_roomId, sdp) => {
        if (this.role === 'receiver' && !this.closed) {
          this.handleRemoteDescription(sdp);
        }
      },
      onAnswer: (_roomId, sdp) => {
        if (this.role === 'sender' && !this.closed) {
          this.handleRemoteDescription(sdp);
        }
      },
      onIceCandidate: (_roomId, candidate) => {
        if (this.closed) return;
        if (!this.remoteDescSet) {
          this.pendingRemoteCandidates.push(candidate);
          return;
        }
        this.addRemoteCandidateSafe(candidate);
      },
      onPeerLeft: () => {
        if (!this.closed) {
          this.options.onPeerDisconnected?.();
        }
      },
    });
  }

  private attachDataChannel(dc: DataChannel): void {
    this.dc = dc;
    this.backpressure = new BackpressureController(dc, {
      isAborted: () => this.closed,
    });

    const markOpen = (): void => {
      this.refreshConnectionType();
      if (!this.openSettled) {
        this.openSettled = true;
        this.resolveOpen();
      }
    };

    if (dc.isOpen()) {
      markOpen();
    }

    dc.onOpen(() => {
      markOpen();
    });

    dc.onMessage((msg) => {
      if (this.closed) return;
      try {
        if (typeof msg === 'string') {
          return;
        }
        const bytes = msg instanceof ArrayBuffer ? new Uint8Array(msg) : new Uint8Array(msg);
        this.reassembler.push(bytes);
      } catch (err) {
        this.options.onError?.(err instanceof Error ? err : new Error(String(err)));
      }
    });

    dc.onClosed(() => {
      if (!this.closed) {
        this.options.onPeerDisconnected?.();
      }
    });

    dc.onError((errMsg) => {
      const err = new Error(`DataChannel error: ${errMsg}`);
      if (!this.openSettled) {
        this.openSettled = true;
        this.rejectOpen(err);
      }
      this.options.onError?.(err);
    });
  }

  public startOffer(): void {
    if (this.dc) return;
    // libdatachannel auto-negotiates and emits local offer via onLocalDescription
    const dc = this.pc.createDataChannel('torus-data');
    this.attachDataChannel(dc);
  }

  private handleRemoteDescription(sdp: SdpPayload): void {
    // libdatachannel auto-generates the answer when receiving an offer
    this.pc.setRemoteDescription(sdp.sdp, sdp.type);
    this.remoteDescSet = true;

    while (this.pendingRemoteCandidates.length > 0) {
      const cand = this.pendingRemoteCandidates.shift()!;
      this.addRemoteCandidateSafe(cand);
    }
  }

  private addRemoteCandidateSafe(candidate: IceCandidatePayload): void {
    try {
      this.pc.addRemoteCandidate(candidate.candidate, candidate.sdpMid ?? '0');
    } catch {
      // Ignore stale/unsupported candidate types while ICE continues
    }
  }

  private refreshConnectionType(): void {
    const pair = this.pc.getSelectedCandidatePair();
    if (!pair) return;

    const nextType: ConnectionType =
      pair.local.type === 'relay' || pair.remote.type === 'relay' ? 'relay' : 'direct';

    if (nextType !== this.connectionType) {
      this.connectionType = nextType;
      this.options.onConnectionTypeChange?.(nextType);
    }
  }

  public getConnectionType(): ConnectionType {
    this.refreshConnectionType();
    return this.connectionType;
  }

  public async waitForOpen(timeoutMs = 30_000): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        this.openPromise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(new Error(`Timed out after ${timeoutMs}ms waiting for peer connection`));
          }, timeoutMs);
        }),
      ]);
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  public async sendFrame(frame: Uint8Array): Promise<void> {
    if (!this.backpressure) {
      throw new Error('DataChannel is not attached yet');
    }
    await this.backpressure.sendFrame(frame);
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    if (!this.openSettled) {
      this.openSettled = true;
      this.rejectOpen(new Error('Transport closed'));
    }
    try {
      this.dc?.close();
    } catch {
      // ignore
    }
    try {
      this.pc.close();
    } catch {
      // ignore
    }
    this.reassembler.reset();
  }
}
