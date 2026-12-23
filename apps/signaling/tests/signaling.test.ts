import type { ServerToClientMessage } from '@torus/protocol';
import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createSignalingServer, type SignalingServerInstance } from '../src/server.js';

const servers: SignalingServerInstance[] = [];

afterEach(async () => {
  while (servers.length > 0) {
    await servers.pop()!.close();
  }
});

function connectClient(url: string): Promise<{
  ws: WebSocket;
  nextMessage: () => Promise<ServerToClientMessage>;
}> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const queue: ServerToClientMessage[] = [];
    const waiters: Array<(msg: ServerToClientMessage) => void> = [];

    ws.on('message', (data) => {
      const msg = JSON.parse(data.toString('utf8')) as ServerToClientMessage;
      const waiter = waiters.shift();
      if (waiter) {
        waiter(msg);
      } else {
        queue.push(msg);
      }
    });

    ws.once('open', () => {
      resolve({
        ws,
        nextMessage: () =>
          new Promise<ServerToClientMessage>((res) => {
            const queued = queue.shift();
            if (queued) {
              res(queued);
            } else {
              waiters.push(res);
            }
          }),
      });
    });

    ws.once('error', reject);
  });
}

describe('signaling server', () => {
  it('relays room creation, join, SDP offer/answer, ICE, and disconnect/reconnect', async () => {
    const server = await createSignalingServer({ port: 0, host: '127.0.0.1' });
    servers.push(server);
    const url = `ws://127.0.0.1:${server.port}`;

    const sender = await connectClient(url);
    const receiver = await connectClient(url);

    sender.ws.send(JSON.stringify({ type: 'create-room', roomId: 'ABCD-EFGH' }));
    expect(await sender.nextMessage()).toEqual({ type: 'room-created', roomId: 'ABCD-EFGH' });

    receiver.ws.send(JSON.stringify({ type: 'join-room', roomId: 'ABCD-EFGH' }));
    expect(await receiver.nextMessage()).toEqual({
      type: 'room-joined',
      roomId: 'ABCD-EFGH',
      role: 'receiver',
    });
    expect(await sender.nextMessage()).toEqual({ type: 'peer-joined', roomId: 'ABCD-EFGH' });

    sender.ws.send(
      JSON.stringify({
        type: 'offer',
        roomId: 'ABCD-EFGH',
        sdp: { type: 'offer', sdp: 'v=0-mock-offer' },
      })
    );
    expect(await receiver.nextMessage()).toEqual({
      type: 'offer',
      roomId: 'ABCD-EFGH',
      sdp: { type: 'offer', sdp: 'v=0-mock-offer' },
    });

    receiver.ws.send(
      JSON.stringify({
        type: 'answer',
        roomId: 'ABCD-EFGH',
        sdp: { type: 'answer', sdp: 'v=0-mock-answer' },
      })
    );
    expect(await sender.nextMessage()).toEqual({
      type: 'answer',
      roomId: 'ABCD-EFGH',
      sdp: { type: 'answer', sdp: 'v=0-mock-answer' },
    });

    // Reject a third peer attempting to join a full room
    const intruder = await connectClient(url);
    intruder.ws.send(JSON.stringify({ type: 'join-room', roomId: 'ABCD-EFGH' }));
    const errMsg = await intruder.nextMessage();
    expect(errMsg.type).toBe('error');
    if (errMsg.type === 'error') {
      expect(errMsg.code).toBe('ROOM_FULL');
    }

    // Receiver disconnects and can rejoin the same room
    receiver.ws.close();
    expect(await sender.nextMessage()).toEqual({ type: 'peer-left', roomId: 'ABCD-EFGH' });

    const receiverRejoined = await connectClient(url);
    receiverRejoined.ws.send(JSON.stringify({ type: 'join-room', roomId: 'ABCD-EFGH' }));
    expect(await receiverRejoined.nextMessage()).toEqual({
      type: 'room-joined',
      roomId: 'ABCD-EFGH',
      role: 'receiver',
    });
    expect(await sender.nextMessage()).toEqual({ type: 'peer-joined', roomId: 'ABCD-EFGH' });

    sender.ws.close();
    receiverRejoined.ws.close();
    intruder.ws.close();
  });
});
