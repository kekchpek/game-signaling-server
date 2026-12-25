# Game Signaling Server

HTTPS and WebSocket signaling for games with one host and any number of guests. The service reserves room slots and forwards WebRTC offers, answers, and ICE candidates. The game clients establish their data channels and configure STUN and TURN.

## Run locally

Requires Node.js 22 or later.

```sh
npm ci
npm test
npm start
```

The server listens on `0.0.0.0` and uses `PORT` (default `3000`).

## HTTP API

| Method and path | Success | Response |
| --- | --- | --- |
| `GET /healthz` | `200` | `{ "status": "ok" }` |
| `GET /rooms` | `200` | `{ "rooms": [{ "code": "<room code>", "hostConnected": true }] }` |
| `POST /rooms` | `201` | `{ "code": "<room code>", "role": "host", "token": "<host token>" }` |
| `POST /rooms/{code}/join` | `200` | `{ "code": "<room code>", "role": "guest", "token": "<guest token>" }` |

The room list includes unexpired rooms with an unreserved guest slot. `hostConnected` tells the client whether the host WebSocket is open. Each participant receives a separate token only when creating or joining a room.

The POST requests have empty bodies. Room codes are eight characters and case-insensitive. Guests can choose a code from the list or enter a code shared by the host. Keep each role token in the client that received it. A room with all sockets closed expires after ten minutes. A join request for a full room returns `409`.

| Room creation request | Guest capacity | Signaling |
| --- | --- | --- |
| `POST /rooms` | One guest | Original protocol |
| `POST /rooms?maxGuests=0` | Unlimited | Routed |
| `POST /rooms?maxGuests=N` | Exactly `N` slots for guests | Routed |

Use a single decimal integer for `maxGuests` with no leading zeroes. Positive values through JavaScript's largest safe integer are accepted. The host occupies a separate slot.

Routed rooms report `maxGuests` in the create and list responses. Each routed guest join response includes an opaque `peerId`. Unlimited rooms include both `"maxGuests": 0` and `"unlimited": true` in create, join and list responses. Check the explicit `unlimited` flag to distinguish these rooms from older responses with a missing `maxGuests` field.

Routed rooms appear in the list while the host WebSocket is open and capacity remains. Their `guestCount` includes HTTP reservations and detached guests. An HTTP reservation expires after 30 seconds if its WebSocket never opens. After it opens, the slot stays reserved until the host releases it or the room expires.

Room creation and join requests share a limit of 30 per IP address per minute. This limits how quickly guests behind one address can join. Unlimited rooms still depend on the host's network capacity and the resources available on the server.

### Lobby settings in the room list

Create an unlimited routed room with `POST /rooms?maxGuests=0&maxPlayers=8&requiresPassword=true` to publish a total player limit and a password requirement. Choose a whole-number `maxPlayers` from 1 through 10,000, including the host. The host response includes `"lobbySettings": true` when the service supports this option. The room list includes `maxPlayers` and `requiresPassword` for these rooms. The game host validates its limit and password on the game connection. The signaling service reserves transport slots used during that check and receives only the public password flag.

Add an optional URL-encoded `roomName` to show a title in the room list. Use a trimmed, single-line name of 1–48 UTF-16 code units. Guests still join using the room's eight-character code.

## WebSocket protocol

Connect to `wss://<domain>/signal` with `Authorization: Bearer <token>` if your WebSocket client supports custom headers. Browser clients can use `/signal?token=<token>`. Duplicate active connections for the same token are rejected with HTTP `409`.

In the original protocol, the service sends `{"type":"ready","role":"host","peerConnected":false}` on successful connection. The `role` and `peerConnected` fields describe the caller and the other slot. The service sends `{"type":"peer-connected"}` and `{"type":"peer-disconnected"}` when the other slot connects or disconnects.

| Message type | Sender | `payload` example |
| --- | --- | --- |
| `offer` | Host | `{ "type": "offer", "sdp": "…" }` |
| `answer` | Guest | `{ "type": "answer", "sdp": "…" }` |
| `ice-candidate` | Either | `{ "candidate": "…", "sdpMid": "0", "sdpMLineIndex": 0 }` |

Send a text frame with a JSON object containing `type` and `payload`. The server validates the message type and sender role, then forwards the payload to the other slot. A protocol error has `type: "error"`, `code`, and `message`. The error code `peer-unavailable` means the other socket is absent. The service holds no queued signals for disconnected peers.

The host sends an offer once both sockets are ready. The guest applies the offer and returns an answer. On each side, apply remote ICE candidates after setting the remote description. If signaling reconnects and the game channel needs to be re-established, negotiate again with a fresh offer.

### Routed rooms

- The guest receives its `peerId` and host socket status in `ready`. The host receives one `peer-connected` event with a `peerId` per guest, including guests whose sockets are already open when the host connects.
- The host supplies `peerId` alongside `type` and `payload` when sending an offer or ICE candidate. The server routes guest messages to the host and sets the forwarded `peerId` from the authenticated guest token. Each signal forwarded to the guest also includes that guest's `peerId`.
- After the data channel is ready, a guest can send `{"type":"detach-signaling"}`. The server sends the guest `signaling-detached`, closes only that guest's WebSocket, and sends the host `peer-signaling-detached` with its `peerId`. An ordinary guest WebSocket close sends the host `peer-disconnected` with the same ID. Both leave the guest slot reserved.
- When the host ends a guest's game session, it sends `{"type":"release-peer","peerId":"<guest ID>"}`. The server revokes that guest's token, frees capacity, and replies `peer-released` with the ID. A still-open guest socket receives `peer-disconnected` before it closes.
- After opting in to lobby settings, the host can update them with `{"type":"set-room-settings","payload":{"maxPlayers":8,"requiresPassword":false,"roomName":"Cell Block 12"}}`. The server validates the host role and fields, updates the room list and replies `room-settings-updated`. Updates that omit `roomName` keep its current value. The room keeps its published settings during signaling reconnects.
- Each guest socket can send 240 signaling messages per minute. The host shares one socket across guests and gets a separate allowance of 240 messages per minute for each reserved guest. Messages with missing or unknown guest IDs share a single allowance. Exceeding an allowance closes the sender's socket with code `1008`.

## Railway

Deploy the GitHub repository as a Node.js service. Railway uses `npm start` and injects `PORT`. Set the healthcheck to `/healthz` and generate a public domain for HTTPS and WSS. Use one replica because rooms and tokens live in memory. Restarting or replacing the process clears existing rooms. Set up a new room if a later reconnection receives HTTP `401`.
