export type PeerRole = 'sender' | 'receiver';

export interface SdpPayload {
  type: 'offer' | 'answer';
  sdp: string;
}

export interface IceCandidatePayload {
  candidate: string;
  sdpMid?: string | null;
  sdpMLineIndex?: number | null;
}

/**
 * Messages sent by peers to the signaling server.
 * Security invariant: NEVER include file content, manifest, or encryption keys.
 */
export type ClientToServerMessage =
  | { type: 'create-room'; roomId: string }
  | { type: 'join-room'; roomId: string }
  | { type: 'offer'; roomId: string; sdp: SdpPayload }
  | { type: 'answer'; roomId: string; sdp: SdpPayload }
  | { type: 'ice-candidate'; roomId: string; candidate: IceCandidatePayload }
  | { type: 'leave-room'; roomId: string };

export type SignalingErrorCode =
  | 'ROOM_NOT_FOUND'
  | 'ROOM_FULL'
  | 'ROOM_ALREADY_EXISTS'
  | 'INVALID_MESSAGE'
  | 'NOT_IN_ROOM';

/**
 * Messages sent by the signaling server to peers.
 */
export type ServerToClientMessage =
  | { type: 'room-created'; roomId: string }
  | { type: 'room-joined'; roomId: string; role: PeerRole }
  | { type: 'peer-joined'; roomId: string }
  | { type: 'peer-left'; roomId: string }
  | { type: 'offer'; roomId: string; sdp: SdpPayload }
  | { type: 'answer'; roomId: string; sdp: SdpPayload }
  | { type: 'ice-candidate'; roomId: string; candidate: IceCandidatePayload }
  | { type: 'error'; code: SignalingErrorCode; message: string };
