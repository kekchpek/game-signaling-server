import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { on, once } from 'node:events';
import { createInterface } from 'node:readline';
import { afterEach, beforeEach, test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { WebSocket } from 'ws';

const timeout = 8_000;
const repository = fileURLToPath(new URL('../', import.meta.url));
let server;
let serverExit;
let baseUrl;

// Each test has its own server, including its own per-IP request budget.
beforeEach(async () => {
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

afterEach(async () => {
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

async function createRoom(maxGuests) {
  const path = maxGuests === undefined ? '/rooms' : `/rooms?maxGuests=${maxGuests}`;
  const response = await request(path, 'POST');
  assert.equal(response.status, 201);
  const room = await response.json();
  assert.equal(room.role, 'host');
  assert.match(room.code, /^[A-Z0-9]+$/);
  assert.ok(room.token);
  assert.equal(room.maxGuests, maxGuests);
  assert.equal(room.unlimited, maxGuests === 0 ? true : undefined);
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
  assert.equal(guest.maxGuests, host.maxGuests === 0 ? 0 : undefined);
  assert.equal(guest.unlimited, host.unlimited);
  if (host.maxGuests !== undefined) assert.match(guest.peerId, /^[A-Za-z0-9_-]{16}$/);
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
  const ready = { type: 'ready', role: identity.role, peerConnected };
  if (identity.peerId) ready.peerId = identity.peerId;
  assert.deepEqual(await nextMessage(connection), ready);
  return connection;
}

function send(connection, message) {
  connection.socket.send(JSON.stringify(message));
}

async function expectError(connection, code, peerId) {
  const result = await nextMessage(connection);
  assert.equal(result.type, 'error');
  assert.equal(result.code, code);
  if (peerId) assert.equal(result.peerId, peerId);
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

test('routed rooms isolate signals between guests and use the authenticated guest ID', { timeout }, async (t) => {
  const hostIdentity = await createRoom(2);
  const host = await connect(t, hostIdentity, false);
  const firstIdentity = await joinRoom(hostIdentity);
  const first = await connect(t, firstIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: firstIdentity.peerId });
  const secondIdentity = await joinRoom(hostIdentity);
  const second = await connect(t, secondIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: secondIdentity.peerId });
  assert.notEqual(firstIdentity.peerId, secondIdentity.peerId);

  const otherHostIdentity = await createRoom(2);
  const otherHost = await connect(t, otherHostIdentity, false);
  const otherGuestIdentity = await joinRoom(otherHostIdentity);
  const other = await connect(t, otherGuestIdentity, true);
  assert.deepEqual(await nextMessage(otherHost), { type: 'peer-connected', peerId: otherGuestIdentity.peerId });

  const firstOffer = { type: 'offer', peerId: firstIdentity.peerId, payload: { sdp: 'first guest' } };
  const secondOffer = { type: 'offer', peerId: secondIdentity.peerId, payload: { sdp: 'second guest' } };
  const otherOffer = { type: 'offer', peerId: otherGuestIdentity.peerId, payload: { sdp: 'other room' } };
  send(host, otherOffer);
  await expectError(host, 'peer-unavailable', otherGuestIdentity.peerId);
  send(host, { type: 'offer', payload: { sdp: 'no destination' } });
  await expectError(host, 'invalid-peer-id');
  send(host, secondOffer);
  send(host, firstOffer);
  send(otherHost, otherOffer);
  assert.deepEqual(await nextMessage(first), firstOffer);
  assert.deepEqual(await nextMessage(second), secondOffer);
  assert.deepEqual(await nextMessage(other), otherOffer);

  const firstAnswer = { type: 'answer', peerId: firstIdentity.peerId, payload: { sdp: 'first answer' } };
  send(first, { ...firstAnswer, peerId: secondIdentity.peerId });
  assert.deepEqual(await nextMessage(host), firstAnswer);
  const secondIce = { type: 'ice-candidate', peerId: secondIdentity.peerId, payload: { candidate: 'second ICE' } };
  send(second, { type: secondIce.type, payload: secondIce.payload });
  assert.deepEqual(await nextMessage(host), secondIce);
  send(second, { type: 'release-peer', peerId: firstIdentity.peerId });
  await expectError(second, 'forbidden-type');

  host.socket.close();
  assert.deepEqual(await nextMessage(first), { type: 'peer-disconnected', peerId: firstIdentity.peerId });
  assert.deepEqual(await nextMessage(second), { type: 'peer-disconnected', peerId: secondIdentity.peerId });
  const reconnectedHost = await connect(t, hostIdentity, true);
  assert.deepEqual(await nextMessage(reconnectedHost), { type: 'peer-connected', peerId: firstIdentity.peerId });
  assert.deepEqual(await nextMessage(reconnectedHost), { type: 'peer-connected', peerId: secondIdentity.peerId });
  assert.deepEqual(await nextMessage(first), { type: 'peer-connected', peerId: firstIdentity.peerId });
  assert.deepEqual(await nextMessage(second), { type: 'peer-connected', peerId: secondIdentity.peerId });
});

test('detaching keeps the guest slot but permits additional guests up to capacity', { timeout }, async (t) => {
  const identity = await createRoom(2);
  const lookup = async () => (await listRooms()).find((room) => room.code === identity.code);
  assert.equal(await lookup(), undefined);
  const joinPath = `/rooms/${identity.code}/join`;
  const offline = await request(joinPath, 'POST');
  assert.equal(offline.status, 409);
  assert.deepEqual(await offline.json(), { error: 'host-offline' });

  let host = await connect(t, identity, false);
  const listed = { code: identity.code, hostConnected: true, maxGuests: 2, guestCount: 0 };
  assert.deepEqual(await lookup(), listed);
  const firstIdentity = await joinRoom(identity);
  const first = await connect(t, firstIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: firstIdentity.peerId });
  const firstClosed = once(first.socket, 'close');
  send(first, { type: 'detach-signaling' });
  assert.deepEqual(await nextMessage(first), { type: 'signaling-detached', peerId: firstIdentity.peerId });
  assert.equal((await firstClosed)[0], 1000);
  assert.deepEqual(await nextMessage(host), { type: 'peer-signaling-detached', peerId: firstIdentity.peerId });
  assert.deepEqual(await lookup(), { ...listed, guestCount: 1 });

  const hostClosed = once(host.socket, 'close');
  host.socket.close();
  await hostClosed;
  assert.equal(await lookup(), undefined);
  host = await connect(t, identity, false);
  const restarted = await connect(t, firstIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: firstIdentity.peerId });
  const duplicate = openSocket(t, firstIdentity.token);
  await assert.rejects(once(duplicate, 'open'), /Unexpected server response: 409/);
  const restartOffer = { type: 'offer', peerId: firstIdentity.peerId, payload: { sdp: 'ICE restart', generation: 1 } };
  send(host, restartOffer);
  assert.deepEqual(await nextMessage(restarted), restartOffer);
  const restartAnswer = { type: 'answer', payload: { sdp: 'restart answer', generation: 1 } };
  send(restarted, restartAnswer);
  assert.deepEqual(await nextMessage(host), { ...restartAnswer, peerId: firstIdentity.peerId });
  const restartedClosed = once(restarted.socket, 'close');
  send(restarted, { type: 'detach-signaling' });
  assert.deepEqual(await nextMessage(restarted), { type: 'signaling-detached', peerId: firstIdentity.peerId });
  assert.equal((await restartedClosed)[0], 1000);
  assert.deepEqual(await nextMessage(host), { type: 'peer-signaling-detached', peerId: firstIdentity.peerId });
  assert.deepEqual(await lookup(), { ...listed, guestCount: 1 });

  const secondIdentity = await joinRoom(identity);
  assert.equal(await lookup(), undefined, 'an HTTP reservation counts against capacity before its socket opens');
  const second = await connect(t, secondIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: secondIdentity.peerId });
  const full = await request(joinPath, 'POST');
  assert.equal(full.status, 409);
  assert.deepEqual(await full.json(), { error: 'room-full' });
  second.socket.close();
  assert.deepEqual(await nextMessage(host), { type: 'peer-disconnected', peerId: secondIdentity.peerId });
  assert.equal(await lookup(), undefined, 'an ordinary close leaves the reservation intact');

  send(host, { type: 'release-peer', peerId: firstIdentity.peerId });
  assert.deepEqual(await nextMessage(host), { type: 'peer-released', peerId: firstIdentity.peerId });
  assert.deepEqual(await lookup(), { ...listed, guestCount: 1 });
  const revoked = openSocket(t, firstIdentity.token);
  await assert.rejects(once(revoked, 'open'), /Unexpected server response: 401/);
  const replacementIdentity = await joinRoom(identity);
  const replacement = await connect(t, replacementIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: replacementIdentity.peerId });

  const reconnected = await connect(t, secondIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: secondIdentity.peerId });
  send(host, { type: 'release-peer', peerId: secondIdentity.peerId });
  assert.deepEqual(await nextMessage(host), { type: 'peer-released', peerId: secondIdentity.peerId });
  assert.deepEqual(await nextMessage(reconnected), { type: 'peer-disconnected', peerId: secondIdentity.peerId });
  assert.deepEqual(await lookup(), { ...listed, guestCount: 1 });

  const offer = { type: 'offer', peerId: replacementIdentity.peerId, payload: { sdp: 'replacement guest' } };
  send(host, offer);
  assert.deepEqual(await nextMessage(replacement), offer);
});

test('a routed room with maxGuests=0 stays listed and routes to more than eight guests', { timeout }, async (t) => {
  const identity = await createRoom(0);
  const host = await connect(t, identity, false);
  const lookup = async () => (await listRooms()).find((room) => room.code === identity.code);
  const listed = { code: identity.code, hostConnected: true, maxGuests: 0, unlimited: true, guestCount: 0 };
  assert.deepEqual(await lookup(), listed);

  const peers = new Map();
  for (let i = 0; i < 12; i++) {
    const guest = await joinRoom(identity);
    peers.set(guest.peerId, await connect(t, guest, true));
    assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: guest.peerId });
  }
  assert.equal(peers.size, 12);
  assert.deepEqual(await lookup(), { ...listed, guestCount: peers.size });

  // Together these offers and candidates exceed a single socket's 240-message budget.
  for (const [peerId, guest] of peers) {
    const offer = { type: 'offer', peerId, payload: { sdp: peerId } };
    send(host, offer);
    assert.deepEqual(await nextMessage(guest), offer);
    send(guest, { type: 'answer', payload: { sdp: 'answer' } });
    assert.deepEqual(await nextMessage(host), { type: 'answer', peerId, payload: { sdp: 'answer' } });
    for (let i = 0; i < 20; i++) {
      const ice = { type: 'ice-candidate', peerId, payload: { candidate: String(i) } };
      send(host, ice);
      assert.deepEqual(await nextMessage(guest), ice);
    }
  }

  const [peerId, guest] = peers.entries().next().value;
  send(host, { type: 'release-peer', peerId });
  assert.deepEqual(await nextMessage(host), { type: 'peer-released', peerId });
  assert.deepEqual(await nextMessage(guest), { type: 'peer-disconnected', peerId });
  assert.deepEqual(await lookup(), { ...listed, guestCount: peers.size - 1 });
});

test('positive routed capacity above eight is honored and does not inflate signal budgets', { timeout }, async (t) => {
  const identity = await createRoom(10);
  const host = await connect(t, identity, false);
  const guest = await joinRoom(identity);
  await connect(t, guest, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: guest.peerId });
  for (let i = 1; i < identity.maxGuests; i++) await joinRoom(identity);
  assert.equal((await listRooms()).find((room) => room.code === identity.code), undefined);
  const full = await request(`/rooms/${identity.code}/join`, 'POST');
  assert.equal(full.status, 409);
  assert.deepEqual(await full.json(), { error: 'room-full' });

  const closed = once(host.socket, 'close');
  for (let i = 0; i < 241; i++) {
    send(host, { type: 'ice-candidate', peerId: guest.peerId, payload: { candidate: String(i) } });
  }
  assert.equal((await closed)[0], 1008);
});

test('invalid routed room capacities are rejected', { timeout }, async () => {
  for (const query of ['', '-1', '00', '09', '2.5', '1e3', '9007199254740992', '2&maxGuests=3']) {
    const response = await request(`/rooms?maxGuests=${query}`, 'POST');
    assert.equal(response.status, 400);
    assert.deepEqual(await response.json(), { error: 'invalid-max-guests' });
  }
});

test('only the host can publish lobby settings and they survive signaling reconnect', { timeout }, async (t) => {
  const created = await request('/rooms?maxGuests=0&maxPlayers=10000&requiresPassword=false', 'POST');
  assert.equal(created.status, 201);
  const identity = await created.json();
  assert.equal(identity.lobbySettings, true);
  let host = await connect(t, identity, false);
  const lookup = async () => (await listRooms()).find((room) => room.code === identity.code);
  const listed = {
    code: identity.code, hostConnected: true, maxGuests: 0, unlimited: true,
    guestCount: 0, maxPlayers: 10_000, requiresPassword: false,
  };
  assert.deepEqual(await lookup(), listed);

  const guestIdentity = await joinRoom(identity);
  const guest = await connect(t, guestIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: guestIdentity.peerId });
  const update = { type: 'set-room-settings', payload: { maxPlayers: 1, requiresPassword: true } };
  send(guest, update);
  await expectError(guest, 'forbidden-type');
  assert.deepEqual(await lookup(), { ...listed, guestCount: 1 });

  for (const maxPlayers of [0, 10_001]) {
    send(host, { ...update, payload: { ...update.payload, maxPlayers } });
    await expectError(host, 'invalid-lobby-settings');
  }
  assert.deepEqual(await lookup(), { ...listed, guestCount: 1 });
  send(host, { ...update, payload: { ...update.payload, password: 'private-test-value' } });
  assert.deepEqual(await nextMessage(host), { type: 'room-settings-updated' });
  const updated = { ...listed, ...update.payload, guestCount: 1 };
  assert.deepEqual(await lookup(), updated);

  // The host checks admission when each reserved guest establishes a game channel.
  await joinRoom(identity);
  assert.deepEqual(await lookup(), { ...updated, guestCount: 2 });
  const closed = once(host.socket, 'close');
  host.socket.close();
  await closed;
  assert.equal(await lookup(), undefined);
  assert.deepEqual(await nextMessage(guest), { type: 'peer-disconnected', peerId: guestIdentity.peerId });
  host = await connect(t, identity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: guestIdentity.peerId });
  assert.deepEqual(await lookup(), { ...updated, guestCount: 2 });
});

test('optional lobby settings are validated during creation', { timeout }, async () => {
  const hostOnly = await request('/rooms?maxGuests=0&maxPlayers=1&requiresPassword=true', 'POST');
  assert.equal(hostOnly.status, 201);
  assert.equal((await hostOnly.json()).lobbySettings, true);

  for (const query of [
    'maxGuests=0&maxPlayers=2',
    'maxGuests=0&maxPlayers=0&requiresPassword=true',
    'maxGuests=0&maxPlayers=10001&requiresPassword=true',
    'maxGuests=0&maxPlayers=00&requiresPassword=false',
    'maxGuests=3&maxPlayers=4&requiresPassword=false',
    'maxGuests=0&maxPlayers=2&requiresPassword=0',
    'maxGuests=0&maxPlayers=3&requiresPassword=false&requiresPassword=true',
  ]) {
    const response = await request(`/rooms?${query}`, 'POST');
    assert.equal(response.status, 400);
    assert.deepEqual(await response.json(), { error: 'invalid-lobby-settings' });
  }
});

test('a host can publish and rename a room without changing its join code', { timeout }, async (t) => {
  const roomName = 'Мастерская & #7 + 🔑';
  const query = new URLSearchParams({ maxGuests: '0', maxPlayers: '8', requiresPassword: 'false', roomName });
  const created = await request(`/rooms?${query}`, 'POST');
  assert.equal(created.status, 201);
  const identity = await created.json();
  const host = await connect(t, identity, false);
  const lookup = async () => (await listRooms()).find((room) => room.code === identity.code);
  assert.equal((await lookup()).roomName, roomName);

  const guestIdentity = await joinRoom(identity);
  const guest = await connect(t, guestIdentity, true);
  assert.deepEqual(await nextMessage(host), { type: 'peer-connected', peerId: guestIdentity.peerId });
  const settings = { maxPlayers: 8, requiresPassword: false };
  const update = (connection, name) => send(connection, { type: 'set-room-settings', payload: { ...settings, roomName: name } });
  update(guest, 'Guest title');
  await expectError(guest, 'forbidden-type');

  for (const invalid of ['', ' leading space', 'trailing space ', 'line\nfeed', 'line\u2028separator', 'a'.repeat(49), '\uD800', null]) {
    update(host, invalid);
    await expectError(host, 'invalid-lobby-settings');
  }
  assert.equal((await lookup()).roomName, roomName);

  const renamed = 'Renamed lobby';
  update(host, renamed);
  assert.deepEqual(await nextMessage(host), { type: 'room-settings-updated' });
  assert.equal((await lookup()).roomName, renamed);
  assert.equal((await joinRoom(identity)).code, identity.code);

  send(host, { type: 'set-room-settings', payload: { ...settings, maxPlayers: 5 } });
  assert.deepEqual(await nextMessage(host), { type: 'room-settings-updated' });
  const listed = await lookup();
  assert.equal(listed.roomName, renamed);
  assert.equal(listed.maxPlayers, 5);

  const closed = once(host.socket, 'close');
  host.socket.close();
  await closed;
  assert.deepEqual(await nextMessage(guest), { type: 'peer-disconnected', peerId: guestIdentity.peerId });
  await connect(t, identity, true);
  assert.deepEqual(await lookup(), listed);
});

test('optional room names are validated during creation', { timeout }, async () => {
  const settings = 'maxGuests=0&maxPlayers=8&requiresPassword=false';
  for (const query of ['maxGuests=0&roomName=Test', `${settings}&roomName=`,
    `${settings}&roomName=Test%0A`, `${settings}&roomName=One&roomName=Two`]) {
    const response = await request(`/rooms?${query}`, 'POST');
    assert.equal(response.status, 400);
    assert.deepEqual(await response.json(), { error: 'invalid-lobby-settings' });
  }
});
