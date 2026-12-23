import { randomBytes } from 'node:crypto';
import { createServer } from 'node:http';
import { isIP } from 'node:net';
import { WebSocket, WebSocketServer } from 'ws';

const port = Number(process.env.PORT ?? 3000);
if (!Number.isInteger(port) || port < 0 || port > 65535) {
  throw new Error('PORT must be an integer from 0 to 65535.');
}

const alphabet = '23456789ABCDEFGHJKLMNPQRSTUVWXYZ';
const joinPath = /^\/rooms\/([2-9A-HJ-NP-Z]{8})\/join$/i;
const idleRoomLifetime = 10 * 60_000;
const heartbeatInterval = 15_000;
const rateWindow = 60_000;
const maxRooms = 1000;
const maxRequestClients = 4096;
const maxRoomRequestsPerWindow = 30;
const maxMessagesPerWindow = 240;
const maxMessageBytes = 64 * 1024;
const maxPendingBytes = 256 * 1024;

const rooms = new Map();
const membersByToken = new Map();
const requestRates = new Map();
const sockets = new WebSocketServer({ noServer: true, maxPayload: maxMessageBytes, perMessageDeflate: false });

function addMember(room, role) {
  const token = randomBytes(32).toString('base64url');
  const member = { room, role, token, socket: null };
  room[role] = member;
  membersByToken.set(token, member);
  return member;
}

function findRoom(code, now) {
  const room = rooms.get(code);
  if (!room || room.host.socket || room.guest?.socket || room.expiresAt > now) return room;

  rooms.delete(code);
  membersByToken.delete(room.host.token);
  if (room.guest) membersByToken.delete(room.guest.token);
  return undefined;
}

function createRoom(now) {
  let code;
  do {
    code = Array.from(randomBytes(8), (byte) => alphabet[byte & 31]).join('');
  } while (rooms.has(code));

  const room = { code, host: null, guest: null, expiresAt: now + idleRoomLifetime };
  rooms.set(code, room);
  return addMember(room, 'host');
}

function urlFor(request) {
  try {
    return new URL(request.url, 'http://localhost');
  } catch {
    return null;
  }
}

function reply(response, status, data) {
  response.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  response.end(JSON.stringify(data));
}

function allowRoomRequest(request, now) {
  const edgeIp = request.headers['x-real-ip'];
  const clientIp = process.env.RAILWAY_PUBLIC_DOMAIN && typeof edgeIp === 'string' && isIP(edgeIp)
    ? edgeIp
    : request.socket.remoteAddress;
  let rate = requestRates.get(clientIp);
  if (!rate || rate.expiresAt <= now) {
    if (!rate && requestRates.size >= maxRequestClients) return false;
    rate = { count: 0, expiresAt: now + rateWindow };
    requestRates.set(clientIp, rate);
  }
  if (rate.count >= maxRoomRequestsPerWindow) return false;
  rate.count += 1;
  return true;
}

const httpServer = createServer({ headersTimeout: 10_000, requestTimeout: 10_000 }, (request, response) => {
  const path = urlFor(request)?.pathname;
  if (request.method === 'GET' && path === '/healthz') {
    return reply(response, 200, { status: 'ok' });
  }
  if (request.method === 'GET' && path === '/rooms') {
    const now = Date.now();
    const availableRooms = [];
    for (const code of rooms.keys()) {
      const room = findRoom(code, now);
      if (!room || room.guest) continue;
      const hostConnected = room.host.socket?.readyState === WebSocket.OPEN;
      availableRooms.push({ code, hostConnected });
    }
    return reply(response, 200, { rooms: availableRooms });
  }

  const join = joinPath.exec(path ?? '');
  if (request.method !== 'POST' || (path !== '/rooms' && !join)) {
    return reply(response, 404, { error: 'not-found' });
  }

  // The room endpoints take no request body. End the connection after responding.
  response.shouldKeepAlive = false;
  const now = Date.now();
  if (!allowRoomRequest(request, now)) return reply(response, 429, { error: 'rate-limited' });

  if (!join) {
    if (rooms.size >= maxRooms) return reply(response, 503, { error: 'capacity-reached' });
    const host = createRoom(now);
    return reply(response, 201, { code: host.room.code, role: host.role, token: host.token });
  }

  const room = findRoom(join[1].toUpperCase(), now);
  if (!room) return reply(response, 404, { error: 'room-not-found' });
  if (room.guest) return reply(response, 409, { error: 'room-full' });

  room.expiresAt = now + idleRoomLifetime;
  const guest = addMember(room, 'guest');
  return reply(response, 200, { code: room.code, role: guest.role, token: guest.token });
});

function rejectUpgrade(socket, status) {
  socket.once('error', () => socket.destroy());
  socket.once('finish', () => socket.destroy());
  socket.end(`HTTP/1.1 ${status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
}

function opposite(member) {
  return member.role === 'host' ? member.room.guest : member.room.host;
}

function send(socket, message) {
  return sendJson(socket, JSON.stringify(message));
}

function sendJson(socket, json) {
  if (socket?.readyState !== WebSocket.OPEN) return false;
  if (socket.bufferedAmount + Buffer.byteLength(json) > maxPendingBytes) {
    socket.terminate();
    return false;
  }
  socket.send(json);
  return true;
}

function signalError(socket, code, message) {
  send(socket, { type: 'error', code, message });
}

function forwardSignal(member, socket, data, isBinary) {
  if (isBinary) return signalError(socket, 'invalid-message', 'Send the signal as JSON text.');

  let message;
  try {
    message = JSON.parse(data.toString('utf8'));
  } catch {
    return signalError(socket, 'invalid-message', 'Send the signal as JSON text.');
  }

  const { type, payload } = message ?? {};
  if (!['offer', 'answer', 'ice-candidate'].includes(type) || !payload ||
      typeof payload !== 'object' || Array.isArray(payload)) {
    return signalError(socket, 'invalid-message', 'Send offer, answer, or ice-candidate with an object payload.');
  }
  if ((type === 'offer' && member.role !== 'host') || (type === 'answer' && member.role !== 'guest')) {
    return signalError(socket, 'forbidden-type', 'The host sends offers and the guest sends answers.');
  }

  let json;
  try {
    json = JSON.stringify({ type, payload });
  } catch {
    return signalError(socket, 'invalid-message', 'The signal payload is nested too deeply.');
  }
  if (!sendJson(opposite(member)?.socket, json)) {
    signalError(socket, 'peer-unavailable', 'Wait for the other player to connect.');
  }
}

function connectMember(member, socket) {
  member.socket = socket;
  socket.alive = true;
  let messageCount = 0;
  let rateResetAt = Date.now() + rateWindow;

  socket.on('error', () => socket.terminate());
  socket.on('pong', () => { socket.alive = true; });
  socket.on('message', (data, isBinary) => {
    if (socket.readyState !== WebSocket.OPEN) return;
    const now = Date.now();
    if (now >= rateResetAt) {
      messageCount = 0;
      rateResetAt = now + rateWindow;
    }
    messageCount += 1;
    if (messageCount > maxMessagesPerWindow) {
      socket.close(1008, 'Message rate exceeded');
      return;
    }
    forwardSignal(member, socket, data, isBinary);
  });
  socket.on('close', () => {
    member.socket = null;
    const peer = opposite(member)?.socket;
    if (!peer) member.room.expiresAt = Date.now() + idleRoomLifetime;
    send(peer, { type: 'peer-disconnected' });
  });

  const peer = opposite(member)?.socket;
  send(socket, { type: 'ready', role: member.role, peerConnected: peer?.readyState === WebSocket.OPEN });
  send(peer, { type: 'peer-connected' });
}

httpServer.on('upgrade', (request, socket, head) => {
  const url = urlFor(request);
  if (url?.pathname !== '/signal') return rejectUpgrade(socket, '404 Not Found');

  const bearer = /^Bearer ([A-Za-z0-9_-]+)$/i.exec(request.headers.authorization ?? '')?.[1];
  const member = membersByToken.get(bearer ?? url.searchParams.get('token'));
  if (!member || !findRoom(member.room.code, Date.now())) return rejectUpgrade(socket, '401 Unauthorized');
  if (member.socket) return rejectUpgrade(socket, '409 Conflict');

  sockets.handleUpgrade(request, socket, head, (connection) => connectMember(member, connection));
});

const maintenance = setInterval(() => {
  const now = Date.now();
  for (const code of rooms.keys()) findRoom(code, now);
  for (const [client, rate] of requestRates) {
    if (rate.expiresAt <= now) requestRates.delete(client);
  }
  for (const socket of sockets.clients) {
    if (!socket.alive) {
      socket.terminate();
      continue;
    }
    socket.alive = false;
    if (socket.readyState === WebSocket.OPEN) socket.ping();
  }
}, heartbeatInterval).unref();

function shutdown() {
  clearInterval(maintenance);
  for (const socket of sockets.clients) socket.terminate();
  sockets.close();
  httpServer.close();
}

process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);
httpServer.listen(port, '0.0.0.0', () => {
  console.log(`Game signaling server listening on 0.0.0.0:${httpServer.address().port}`);
});
