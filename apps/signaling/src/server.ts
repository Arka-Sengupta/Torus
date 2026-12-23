import type {
  ClientToServerMessage,
  ServerToClientMessage,
  SignalingErrorCode,
} from '@torus/protocol';
import { WebSocket, WebSocketServer } from 'ws';

interface Room {
  roomId: string;
  sender: WebSocket | null;
  receiver: WebSocket | null;
}

interface ClientMeta {
  roomId: string | null;
  role: 'sender' | 'receiver' | null;
  isAlive: boolean;
}

export interface SignalingServerOptions {
  port?: number;
  host?: string;
  heartbeatIntervalMs?: number;
}

export interface SignalingServerInstance {
  wss: WebSocketServer;
  port: number;
  host: string;
  getRoomCount: () => number;
  close: () => Promise<void>;
}

function sendJson(ws: WebSocket | null, msg: ServerToClientMessage): void {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(msg));
  }
}

function sendError(ws: WebSocket, code: SignalingErrorCode, message: string): void {
  sendJson(ws, { type: 'error', code, message });
}

export async function createSignalingServer(
  options: SignalingServerOptions = {}
): Promise<SignalingServerInstance> {
  const host = options.host ?? '127.0.0.1';
  const port = options.port ?? 0;
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 30_000;

  const rooms = new Map<string, Room>();
  const clients = new Map<WebSocket, ClientMeta>();

  const wss = new WebSocketServer({ host, port });

  await new Promise<void>((resolve, reject) => {
    wss.once('listening', () => resolve());
    wss.once('error', (err) => reject(err));
  });

  const addr = wss.address();
  const boundPort = typeof addr === 'object' && addr !== null ? addr.port : port;

  function detachClient(ws: WebSocket): void {
    const meta = clients.get(ws);
    if (!meta || !meta.roomId || !meta.role) return;

    const room = rooms.get(meta.roomId);
    if (room) {
      if (meta.role === 'sender' && room.sender === ws) {
        room.sender = null;
        sendJson(room.receiver, { type: 'peer-left', roomId: room.roomId });
      } else if (meta.role === 'receiver' && room.receiver === ws) {
        room.receiver = null;
        sendJson(room.sender, { type: 'peer-left', roomId: room.roomId });
      }

      if (room.sender === null && room.receiver === null) {
        rooms.delete(room.roomId);
      }
    }

    meta.roomId = null;
    meta.role = null;
  }

  function handleMessage(ws: WebSocket, raw: string): void {
    let msg: ClientToServerMessage;
    try {
      msg = JSON.parse(raw) as ClientToServerMessage;
    } catch {
      sendError(ws, 'INVALID_MESSAGE', 'Malformed JSON payload');
      return;
    }

    if (!msg || typeof msg.type !== 'string' || typeof msg.roomId !== 'string') {
      sendError(ws, 'INVALID_MESSAGE', 'Missing message type or roomId');
      return;
    }

    const meta = clients.get(ws);
    if (!meta) return;

    switch (msg.type) {
      case 'create-room': {
        const existing = rooms.get(msg.roomId);
        if (existing && existing.sender !== null) {
          sendError(ws, 'ROOM_ALREADY_EXISTS', `Room ${msg.roomId} already has an active sender`);
          return;
        }
        detachClient(ws);

        const room: Room = existing ?? { roomId: msg.roomId, sender: null, receiver: null };
        room.sender = ws;
        rooms.set(msg.roomId, room);
        meta.roomId = msg.roomId;
        meta.role = 'sender';

        sendJson(ws, { type: 'room-created', roomId: msg.roomId });
        if (room.receiver) {
          sendJson(ws, { type: 'peer-joined', roomId: msg.roomId });
          sendJson(room.receiver, { type: 'peer-joined', roomId: msg.roomId });
        }
        break;
      }

      case 'join-room': {
        const room = rooms.get(msg.roomId);
        if (!room) {
          sendError(ws, 'ROOM_NOT_FOUND', `Room ${msg.roomId} was not found`);
          return;
        }
        if (room.receiver !== null) {
          sendError(ws, 'ROOM_FULL', `Room ${msg.roomId} already has a receiver`);
          return;
        }
        detachClient(ws);

        room.receiver = ws;
        meta.roomId = msg.roomId;
        meta.role = 'receiver';

        sendJson(ws, { type: 'room-joined', roomId: msg.roomId, role: 'receiver' });
        if (room.sender) {
          sendJson(room.sender, { type: 'peer-joined', roomId: msg.roomId });
        }
        break;
      }

      case 'offer':
      case 'answer':
      case 'ice-candidate': {
        if (meta.roomId !== msg.roomId || !meta.role) {
          sendError(ws, 'NOT_IN_ROOM', 'Peer is not a member of the specified room');
          return;
        }
        const room = rooms.get(msg.roomId);
        if (!room) {
          sendError(ws, 'ROOM_NOT_FOUND', `Room ${msg.roomId} was not found`);
          return;
        }
        const peer = meta.role === 'sender' ? room.receiver : room.sender;
        sendJson(peer, msg);
        break;
      }

      case 'leave-room': {
        if (meta.roomId === msg.roomId) {
          detachClient(ws);
        }
        break;
      }

      default: {
        sendError(ws, 'INVALID_MESSAGE', 'Unsupported message type');
      }
    }
  }

  wss.on('connection', (ws) => {
    clients.set(ws, { roomId: null, role: null, isAlive: true });

    ws.on('pong', () => {
      const meta = clients.get(ws);
      if (meta) meta.isAlive = true;
    });

    ws.on('message', (data, isBinary) => {
      if (isBinary) {
        sendError(ws, 'INVALID_MESSAGE', 'Binary frames are not accepted by signaling');
        return;
      }
      handleMessage(ws, data.toString('utf8'));
    });

    ws.on('close', () => {
      detachClient(ws);
      clients.delete(ws);
    });
  });

  const heartbeat = setInterval(() => {
    for (const [ws, meta] of clients.entries()) {
      if (!meta.isAlive) {
        ws.terminate();
        continue;
      }
      meta.isAlive = false;
      ws.ping();
    }
  }, heartbeatIntervalMs);
  heartbeat.unref();

  return {
    wss,
    port: boundPort,
    host,
    getRoomCount: () => rooms.size,
    close: async () => {
      clearInterval(heartbeat);
      for (const ws of clients.keys()) {
        ws.terminate();
      }
      await new Promise<void>((resolve, reject) => {
        wss.close((err) => (err ? reject(err) : resolve()));
      });
    },
  };
}
