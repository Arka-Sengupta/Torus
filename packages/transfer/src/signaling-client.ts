import type {
  ClientToServerMessage,
  IceCandidatePayload,
  PeerRole,
  SdpPayload,
  ServerToClientMessage,
  SignalingErrorCode,
} from '@torus/protocol';
import { WebSocket } from 'ws';

export interface SignalingEvents {
  onRoomCreated?: (roomId: string) => void;
  onRoomJoined?: (roomId: string, role: PeerRole) => void;
  onPeerJoined?: (roomId: string) => void;
  onPeerLeft?: (roomId: string) => void;
  onOffer?: (roomId: string, sdp: SdpPayload) => void;
  onAnswer?: (roomId: string, sdp: SdpPayload) => void;
  onIceCandidate?: (roomId: string, candidate: IceCandidatePayload) => void;
  onServerError?: (code: SignalingErrorCode, message: string) => void;
  onClose?: (code: number, reason: string) => void;
  onError?: (err: Error) => void;
}

export class SignalingClient {
  private readonly url: string;
  private ws: WebSocket | null = null;
  private events: SignalingEvents = {};

  constructor(url: string, events: SignalingEvents = {}) {
    this.url = url;
    this.events = events;
  }

  public setEvents(events: SignalingEvents): void {
    this.events = { ...this.events, ...events };
  }

  public async connect(): Promise<void> {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      return;
    }

    await new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(this.url);
      this.ws = ws;

      const onInitialError = (err: Error): void => {
        reject(err);
      };

      ws.once('error', onInitialError);
      ws.once('open', () => {
        ws.off('error', onInitialError);
        this.attachHandlers(ws);
        resolve();
      });
    });
  }

  private attachHandlers(ws: WebSocket): void {
    ws.on('message', (data) => {
      let msg: ServerToClientMessage;
      try {
        msg = JSON.parse(data.toString('utf8')) as ServerToClientMessage;
      } catch {
        return;
      }

      switch (msg.type) {
        case 'room-created':
          this.events.onRoomCreated?.(msg.roomId);
          break;
        case 'room-joined':
          this.events.onRoomJoined?.(msg.roomId, msg.role);
          break;
        case 'peer-joined':
          this.events.onPeerJoined?.(msg.roomId);
          break;
        case 'peer-left':
          this.events.onPeerLeft?.(msg.roomId);
          break;
        case 'offer':
          this.events.onOffer?.(msg.roomId, msg.sdp);
          break;
        case 'answer':
          this.events.onAnswer?.(msg.roomId, msg.sdp);
          break;
        case 'ice-candidate':
          this.events.onIceCandidate?.(msg.roomId, msg.candidate);
          break;
        case 'error':
          this.events.onServerError?.(msg.code, msg.message);
          break;
      }
    });

    ws.on('close', (code, reason) => {
      this.events.onClose?.(code, reason.toString('utf8'));
    });

    ws.on('error', (err) => {
      this.events.onError?.(err);
    });
  }

  public send(msg: ClientToServerMessage): void {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
      throw new Error('Signaling WebSocket is not open');
    }
    this.ws.send(JSON.stringify(msg));
  }

  public createRoom(roomId: string): void {
    this.send({ type: 'create-room', roomId });
  }

  public joinRoom(roomId: string): void {
    this.send({ type: 'join-room', roomId });
  }

  public sendOffer(roomId: string, sdp: SdpPayload): void {
    this.send({ type: 'offer', roomId, sdp });
  }

  public sendAnswer(roomId: string, sdp: SdpPayload): void {
    this.send({ type: 'answer', roomId, sdp });
  }

  public sendIceCandidate(roomId: string, candidate: IceCandidatePayload): void {
    this.send({ type: 'ice-candidate', roomId, candidate });
  }

  public leaveRoom(roomId: string): void {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.send({ type: 'leave-room', roomId });
    }
  }

  public close(): void {
    if (this.ws) {
      this.ws.removeAllListeners();
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
        this.ws.close();
      }
      this.ws = null;
    }
  }
}
