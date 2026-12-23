import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { on, once } from 'node:events';
import { createInterface } from 'node:readline';
import { after, before, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { WebSocket } from 'ws';

const timeout = 8_000;
const repository = fileURLToPath(new URL('../', import.meta.url));
let server;
let serverExit;
let baseUrl;

before(async () => {
  server = spawn(process.execPath, ['src/server.js'], {
    cwd: repository,
    env: { ...process.env, PORT: '0' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  let stderr = '';
  server.stderr.setEncoding('utf8');
  server.stderr.on('data', (chunk) => { stderr += chunk; });
  serverExit = new Promise((resolve) => {
    server.once('exit', resolve);
    server.once('error', resolve);
  });

  const stdout = createInterface({ input: server.stdout });
  try {
    const port = await Promise.race([
      once(stdout, 'line', { signal: AbortSignal.timeout(timeout) }).then(([line]) => {
        const address = /^Game signaling server listening on .+:(\d+)$/.exec(line);
        assert.ok(address, `Unexpected server startup line: ${line}`);
        return Number(address[1]);
      }),
      serverExit.then((exit) => assert.fail(`Server exited before listening (${exit}): ${stderr}`)),
    ]);
    assert.ok(port > 0);
    baseUrl = new URL(`http://127.0.0.1:${port}`);
  } finally {
    stdout.close();
  }
}, { timeout: timeout + 1_000 });

after(async () => {
  if (server) {
    server.kill();
    await serverExit;
  }
}, { timeout });

function request(path, method = 'GET') {
  return fetch(new URL(path, baseUrl), { method, signal: AbortSignal.timeout(timeout) });
}

async function listRooms() {
  const response = await request('/rooms');
  assert.equal(response.status, 200);
  const listing = await response.json();
  assert.deepEqual(Object.keys(listing), ['rooms']);
  assert.ok(Array.isArray(listing.rooms));
  return listing.rooms;
}

async function createRoom() {
  const response = await request('/rooms', 'POST');
  assert.equal(response.status, 201);
  const room = await response.json();
  assert.equal(room.role, 'host');
  assert.match(room.code, /^[A-Z0-9]+$/);
  assert.ok(room.token);
  return room;
}

async function joinRoom(host) {
  const response = await request(`/rooms/${host.code}/join`, 'POST');
  assert.equal(response.status, 200);
  const guest = await response.json();
  assert.equal(guest.role, 'guest');
  assert.equal(guest.code, host.code);
  assert.ok(guest.token);
  assert.notEqual(guest.token, host.token);
  return guest;
}

function openSocket(t, token) {
  const url = new URL('/signal', baseUrl);
  url.protocol = 'ws:';
  url.searchParams.set('token', token);
  const socket = new WebSocket(url, { handshakeTimeout: timeout });
  t.after(() => socket.terminate());
  return socket;
}

async function nextMessage(connection) {
  const { value, done } = await connection.messages.next();
  assert.equal(done, false, 'The signaling socket closed before the expected message');
  const [data] = value;
  return JSON.parse(data.toString());
}

async function connect(t, identity, peerConnected) {
  const socket = openSocket(t, identity.token);
  const connection = { socket, messages: on(socket, 'message', { close: ['close'], signal: t.signal }) };
  await once(socket, 'open');
  assert.deepEqual(await nextMessage(connection), { type: 'ready', role: identity.role, peerConnected });
  return connection;
}

function send(connection, message) {
  connection.socket.send(JSON.stringify(message));
}

async function expectError(connection, code) {
  const result = await nextMessage(connection);
  assert.equal(result.type, 'error');
  assert.equal(result.code, code);
}

async function connectRoom(t) {
  const hostIdentity = await createRoom();
  const host = await connect(t, hostIdentity, false);
  const guestIdentity = await joinRoom(hostIdentity);
  const guest = await connect(t, guestIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected' });
  return { host, guest, guestIdentity };
}

test('health check and room reservations enforce the two player slots', { timeout }, async (t) => {
  const health = await request('/healthz');
  assert.equal(health.status, 200);
  assert.deepEqual(await health.json(), { status: 'ok' });

  const host = await createRoom();
  await joinRoom(host);

  const extraGuest = await request(`/rooms/${host.code}/join`, 'POST');
  assert.equal(extraGuest.status, 409);
  assert.deepEqual(await extraGuest.json(), { error: 'room-full' });

  const invalidSocket = openSocket(t, 'invalid-token');
  await assert.rejects(once(invalidSocket, 'open'), /Unexpected server response: 401/);

  await connect(t, host, false);
  const duplicateSocket = openSocket(t, host.token);
  await assert.rejects(once(duplicateSocket, 'open'), /Unexpected server response: 409/);
});

test('the room list reflects host connection and guest reservation without exposing tokens', { timeout }, async (t) => {
  const host = await createRoom();
  const otherHost = await createRoom();
  const waitingHost = { code: host.code, hostConnected: false };
  const otherRoom = { code: otherHost.code, hostConnected: false };

  let rooms = await listRooms();
  assert.deepEqual(rooms.find((room) => room.code === host.code), waitingHost);
  assert.deepEqual(rooms.find((room) => room.code === otherHost.code), otherRoom);

  await connect(t, host, false);
  rooms = await listRooms();
  assert.deepEqual(rooms.find((room) => room.code === host.code), { code: host.code, hostConnected: true });
  assert.deepEqual(rooms.find((room) => room.code === otherHost.code), otherRoom);

  await joinRoom(host);
  rooms = await listRooms();
  assert.equal(rooms.find((room) => room.code === host.code), undefined);
  assert.deepEqual(rooms.find((room) => room.code === otherHost.code), otherRoom);
});

test('offer, answer, and ICE reach only the intended room partner', { timeout }, async (t) => {
  const first = await connectRoom(t);
  const second = await connectRoom(t);
  const offer = { type: 'offer', payload: { type: 'offer', sdp: 'v=0\r\ns=first room\r\n' } };
  const answer = { type: 'answer', payload: { type: 'answer', sdp: 'v=0\r\ns=answer\r\n' } };
  const hostIce = { type: 'ice-candidate', payload: { candidate: 'host-candidate', sdpMid: '0' } };
  const guestIce = { type: 'ice-candidate', payload: { candidate: 'guest-candidate', sdpMid: '0' } };

  send(first.host, offer);
  assert.deepEqual(await nextMessage(first.guest), offer);
  send(first.guest, answer);
  assert.deepEqual(await nextMessage(first.host), answer);
  send(first.host, hostIce);
  assert.deepEqual(await nextMessage(first.guest), hostIce);
  send(first.guest, guestIce);
  assert.deepEqual(await nextMessage(first.host), guestIce);

  // Each room has an independent stream. Its first signal must come from its own partner.
  const secondOffer = { type: 'offer', payload: { type: 'offer', sdp: 'v=0\r\ns=second room\r\n' } };
  const secondAnswer = { type: 'answer', payload: { type: 'answer', sdp: 'v=0\r\ns=second answer\r\n' } };
  send(second.host, secondOffer);
  assert.deepEqual(await nextMessage(second.guest), secondOffer);
  send(second.guest, secondAnswer);
  assert.deepEqual(await nextMessage(second.host), secondAnswer);
});

test('the server rejects incompatible roles and unavailable peers', { timeout }, async (t) => {
  const hostIdentity = await createRoom();
  const host = await connect(t, hostIdentity, false);
  const offer = { type: 'offer', payload: { sdp: 'v=0\r\n' } };
  const answer = { type: 'answer', payload: { sdp: 'v=0\r\n' } };

  send(host, offer);
  await expectError(host, 'peer-unavailable');

  const guest = await connect(t, await joinRoom(hostIdentity), true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected' });
  send(host, answer);
  await expectError(host, 'forbidden-type');
  send(guest, offer);
  await expectError(guest, 'forbidden-type');
  send(guest, { type: 'unexpected', payload: {} });
  await expectError(guest, 'invalid-message');
});

test('the guest token can reconnect after disconnection and resume signaling', { timeout }, async (t) => {
  const { host, guest, guestIdentity } = await connectRoom(t);
  const guestClosed = once(guest.socket, 'close');
  guest.socket.close();
  await guestClosed;
  assert.deepEqual(await nextMessage(host), { type: 'peer-disconnected' });

  const offer = { type: 'offer', payload: { sdp: 'v=0\r\n' } };
  send(host, offer);
  await expectError(host, 'peer-unavailable');

  const reconnected = await connect(t, guestIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected' });
  const updatedOffer = { type: 'offer', payload: { sdp: 'v=0\r\ns=reconnected\r\n' } };
  send(host, updatedOffer);
  assert.deepEqual(await nextMessage(reconnected), updatedOffer);
});
