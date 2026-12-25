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
const pendingGuestLifetime = 30_000;
const heartbeatInterval = 15_000;
const rateWindow = 60_000;
const maxRooms = 1000;
const maxRequestClients = 4096;
const maxRoomRequestsPerWindow = 30;
const maxMessagesPerWindow = 240;
const maxMessageBytes = 64 * 1024;
const maxPendingBytes = 256 * 1024;
const maxLobbyPlayers = 10_000;
const maxRoomNameLength = 48;

const rooms = new Map();
const membersByToken = new Map();
const requestRates = new Map();
const sockets = new WebSocketServer({ noServer: true, maxPayload: maxMessageBytes, perMessageDeflate: false });

function addMember(room, role, now) {
  const token = randomBytes(32).toString('base64url');
  if (role === 'host') {
    room.host = { room, role, token, socket: null };
    membersByToken.set(token, room.host);
    return room.host;
  }

  let peerId;
  do {
    peerId = randomBytes(12).toString('base64url');
  } while (room.guests.has(peerId));
  const member = {
    room, role, token, peerId, socket: null, detached: false,
    pendingUntil: room.routed ? now + pendingGuestLifetime : 0,
  };
  room.guests.set(peerId, member);
  if (room.routed) room.pendingGuests.add(member);
  membersByToken.set(token, member);
  return member;
}

function releaseGuest(guest) {
  guest.room.pendingGuests.delete(guest);
  guest.room.guests.delete(guest.peerId);
  membersByToken.delete(guest.token);
}

function isFull(room) {
  return room.maxGuests !== 0 && room.guests.size >= room.maxGuests;
}

function capacityFields(room, role) {
  if (room.maxGuests === 0) return { maxGuests: 0, unlimited: true };
  // Keep the original and fixed-capacity join responses unchanged.
  if (!room.routed || role === 'guest') return {};
  return { maxGuests: room.maxGuests };
}

function validLobbySettings(settings) {
  return Number.isSafeInteger(settings?.maxPlayers) &&
    settings.maxPlayers >= 1 && settings.maxPlayers <= maxLobbyPlayers &&
    typeof settings.requiresPassword === 'boolean' &&
    (settings.roomName === undefined || validRoomName(settings.roomName));
}

function validRoomName(name) {
  return typeof name === 'string' && name.length >= 1 && name.length <= maxRoomNameLength &&
    name.isWellFormed() && !/[\p{Cc}\u2028\u2029\uFEFF]/u.test(name) && name === name.trim();
}

function hasRoomSocket(room) {
  if (room.host.socket) return true;
  for (const guest of room.guests.values()) {
    if (guest.socket) return true;
  }
  return false;
}

function findRoom(code, now) {
  const room = rooms.get(code);
  if (!room) return undefined;
  // Only the oldest pending reservations can expire on this pass.
  for (const guest of room.pendingGuests) {
    if (guest.pendingUntil > now) break;
    releaseGuest(guest);
  }
  if (room.expiresAt > now || hasRoomSocket(room)) return room;

  rooms.delete(code);
  membersByToken.delete(room.host.token);
  for (const guest of room.guests.values()) membersByToken.delete(guest.token);
  return undefined;
}

function createRoom(now, maxGuests, routed, lobbySettings) {
  let code;
  do {
    code = Array.from(randomBytes(8), (byte) => alphabet[byte & 31]).join('');
  } while (rooms.has(code));

  const room = {
    code, host: null, guests: new Map(), pendingGuests: new Set(), maxGuests, routed, lobbySettings,
    expiresAt: now + idleRoomLifetime,
  };
  rooms.set(code, room);
  return addMember(room, 'host', now);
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
  const url = urlFor(request);
  const path = url?.pathname;
  if (request.method === 'GET' && path === '/healthz') {
    return reply(response, 200, { status: 'ok' });
  }
  if (request.method === 'GET' && path === '/rooms') {
    const now = Date.now();
    const availableRooms = [];
    for (const code of rooms.keys()) {
      const room = findRoom(code, now);
      if (!room || isFull(room)) continue;
      const hostConnected = room.host.socket?.readyState === WebSocket.OPEN;
      if (room.routed) {
        if (hostConnected) availableRooms.push({
          code, hostConnected, ...capacityFields(room), guestCount: room.guests.size, ...room.lobbySettings,
        });
      } else {
        availableRooms.push({ code, hostConnected });
      }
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
    const capacities = url.searchParams.getAll('maxGuests');
    const routed = capacities.length !== 0;
    const maxGuests = routed ? Number(capacities[0]) : 1;
    if (routed && (capacities.length !== 1 || !/^(?:0|[1-9]\d*)$/.test(capacities[0]) || !Number.isSafeInteger(maxGuests))) {
      return reply(response, 400, { error: 'invalid-max-guests' });
    }
    const playerLimits = url.searchParams.getAll('maxPlayers');
    const passwordFlags = url.searchParams.getAll('requiresPassword');
    const roomNames = url.searchParams.getAll('roomName');
    let lobbySettings;
    if (playerLimits.length !== 0 || passwordFlags.length !== 0 || roomNames.length !== 0) {
      lobbySettings = {
        maxPlayers: Number(playerLimits[0]), requiresPassword: passwordFlags[0] === 'true', roomName: roomNames[0],
      };
      if (maxGuests !== 0 || playerLimits.length !== 1 || !/^[1-9]\d*$/.test(playerLimits[0]) ||
          passwordFlags.length !== 1 || !['true', 'false'].includes(passwordFlags[0]) ||
          roomNames.length > 1 || !validLobbySettings(lobbySettings)) {
        return reply(response, 400, { error: 'invalid-lobby-settings' });
      }
    }
    if (rooms.size >= maxRooms) return reply(response, 503, { error: 'capacity-reached' });
    const host = createRoom(now, maxGuests, routed, lobbySettings);
    const identity = { code: host.room.code, role: host.role, token: host.token, ...capacityFields(host.room, host.role) };
    if (lobbySettings) identity.lobbySettings = true;
    return reply(response, 201, identity);
  }

  const room = findRoom(join[1].toUpperCase(), now);
  if (!room) return reply(response, 404, { error: 'room-not-found' });
  if (isFull(room)) return reply(response, 409, { error: 'room-full' });
  if (room.routed && room.host.socket?.readyState !== WebSocket.OPEN) {
    return reply(response, 409, { error: 'host-offline' });
  }

  room.expiresAt = now + idleRoomLifetime;
  const guest = addMember(room, 'guest', now);
  const identity = { code: room.code, role: guest.role, token: guest.token, ...capacityFields(room, guest.role) };
  if (room.routed) identity.peerId = guest.peerId;
  return reply(response, 200, identity);
});

function rejectUpgrade(socket, status) {
  socket.once('error', () => socket.destroy());
  socket.once('finish', () => socket.destroy());
  socket.end(`HTTP/1.1 ${status}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
}

function firstGuest(room) {
  return room.guests.values().next().value;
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

function signalError(socket, code, message, peerId) {
  send(socket, { type: 'error', code, message, peerId });
}

function isPeerId(peerId) {
  return typeof peerId === 'string' && /^[A-Za-z0-9_-]{16}$/.test(peerId);
}

function handleRoomControl(member, socket, type, peerId) {
  if (type === 'detach-signaling') {
    if (member.role !== 'guest') return signalError(socket, 'forbidden-type', 'Only guests can detach signaling.');
    member.detached = true;
    send(socket, { type: 'signaling-detached', peerId: member.peerId });
    socket.close(1000, 'Signaling detached');
    return;
  }

  if (member.role !== 'host') return signalError(socket, 'forbidden-type', 'Only the host can release a guest.');
  if (!isPeerId(peerId)) return signalError(socket, 'invalid-peer-id', 'Specify a valid peerId.');
  const guest = member.room.guests.get(peerId);
  if (guest) {
    releaseGuest(guest);
    send(guest.socket, { type: 'peer-disconnected', peerId });
    guest.socket?.close(1000, 'Guest slot released');
  }
  send(socket, { type: 'peer-released', peerId });
}

function updateLobbySettings(member, socket, settings) {
  if (member.role !== 'host') return signalError(socket, 'forbidden-type', 'Only the host can publish lobby settings.');
  const previous = member.room.lobbySettings;
  if (!previous || !validLobbySettings(settings)) {
    return signalError(socket, 'invalid-lobby-settings', 'Provide a valid player limit, password flag, and optional room name.');
  }
  const { maxPlayers, requiresPassword, roomName = previous.roomName } = settings;
  member.room.lobbySettings = { maxPlayers, requiresPassword, roomName };
  send(socket, { type: 'room-settings-updated' });
}

function allowSignal(bucket) {
  const now = Date.now();
  if (!bucket.signalRate || now >= bucket.signalRate.expiresAt) {
    bucket.signalRate = { count: 0, expiresAt: now + rateWindow };
  }
  return ++bucket.signalRate.count <= maxMessagesPerWindow;
}

function forwardSignal(member, socket, data, isBinary) {
  let message;
  if (!isBinary) {
    try {
      message = JSON.parse(data.toString('utf8'));
    } catch {
      // Malformed messages also count toward the socket's limit.
    }
  }

  const { type, payload, peerId: targetId } = message ?? {};
  const { room, role } = member;
  const target = role === 'guest' ? room.host : room.routed ? room.guests.get(targetId) : firstGuest(room);
  // Give the shared host socket a separate budget per real guest. Unknown IDs share the socket budget.
  const bucket = room.routed && role === 'host' && target ? target : socket;
  if (!allowSignal(bucket)) return socket.close(1008, 'Message rate exceeded');
  if (!message) return signalError(socket, 'invalid-message', 'Send the signal as JSON text.');
  if (room.routed && (type === 'detach-signaling' || type === 'release-peer')) {
    return handleRoomControl(member, socket, type, targetId);
  }
  if (type === 'set-room-settings') return updateLobbySettings(member, socket, payload);
  if (!['offer', 'answer', 'ice-candidate'].includes(type) || !payload ||
      typeof payload !== 'object' || Array.isArray(payload)) {
    return signalError(socket, 'invalid-message', 'Send offer, answer, or ice-candidate with an object payload.');
  }
  if ((type === 'offer' && role !== 'host') || (type === 'answer' && role !== 'guest')) {
    return signalError(socket, 'forbidden-type', 'The host sends offers and the guest sends answers.');
  }
  if (room.routed && role === 'host' && !isPeerId(targetId)) {
    return signalError(socket, 'invalid-peer-id', 'Specify a valid peerId.');
  }

  const peerId = room.routed ? (role === 'guest' ? member.peerId : targetId) : undefined;

  let json;
  try {
    json = JSON.stringify({ type, payload, peerId });
  } catch {
    return signalError(socket, 'invalid-message', 'The signal payload is nested too deeply.');
  }
  if (!sendJson(target?.socket, json)) {
    signalError(socket, 'peer-unavailable', 'Wait for the other player to connect.', peerId);
  }
}

function notifyConnection(member, socket) {
  const { room, role, peerId } = member;
  if (!room.routed) {
    const peer = role === 'host' ? firstGuest(room) : room.host;
    send(socket, { type: 'ready', role, peerConnected: peer?.socket?.readyState === WebSocket.OPEN });
    send(peer?.socket, { type: 'peer-connected' });
    return;
  }

  if (role === 'guest') {
    send(socket, { type: 'ready', role, peerConnected: room.host.socket?.readyState === WebSocket.OPEN, peerId });
    send(room.host.socket, { type: 'peer-connected', peerId });
    return;
  }

  const attached = Array.from(room.guests.values()).filter((guest) => guest.socket?.readyState === WebSocket.OPEN);
  send(socket, { type: 'ready', role, peerConnected: attached.length !== 0 });
  for (const guest of attached) {
    const connected = { type: 'peer-connected', peerId: guest.peerId };
    send(socket, connected);
    send(guest.socket, connected);
  }
}

function notifyDisconnection(member, socket) {
  if (member.socket !== socket) return;
  member.socket = null;
  const { room, role, peerId } = member;
  if (!hasRoomSocket(room)) room.expiresAt = Date.now() + idleRoomLifetime;

  if (!room.routed) {
    const peer = role === 'host' ? firstGuest(room) : room.host;
    send(peer?.socket, { type: 'peer-disconnected' });
  } else if (role === 'host') {
    for (const guest of room.guests.values()) {
      send(guest.socket, { type: 'peer-disconnected', peerId: guest.peerId });
    }
  } else if (room.guests.get(peerId) === member) {
    send(room.host.socket, { type: member.detached ? 'peer-signaling-detached' : 'peer-disconnected', peerId });
  }
}

function connectMember(member, socket) {
  if (membersByToken.get(member.token) !== member || member.socket) {
    socket.close(1008, 'Room slot unavailable');
    return;
  }
  member.socket = socket;
  if (member.role === 'guest') {
    member.room.pendingGuests.delete(member);
    member.detached = false;
  }
  socket.alive = true;

  socket.on('error', () => socket.terminate());
  socket.on('pong', () => { socket.alive = true; });
  socket.on('message', (data, isBinary) => {
    if (socket.readyState !== WebSocket.OPEN) return;
    forwardSignal(member, socket, data, isBinary);
  });
  socket.on('close', () => notifyDisconnection(member, socket));
  notifyConnection(member, socket);
}

httpServer.on('upgrade', (request, socket, head) => {
  const url = urlFor(request);
  if (url?.pathname !== '/signal') return rejectUpgrade(socket, '404 Not Found');

  const bearer = /^Bearer ([A-Za-z0-9_-]+)$/i.exec(request.headers.authorization ?? '')?.[1];
  const member = membersByToken.get(bearer ?? url.searchParams.get('token'));
  if (!member || !findRoom(member.room.code, Date.now()) || membersByToken.get(member.token) !== member) {
    return rejectUpgrade(socket, '401 Unauthorized');
  }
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
