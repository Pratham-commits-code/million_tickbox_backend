# Million Tickbox server

This branch keeps the WebSocket endpoint from the original project and replaces periodic full-board broadcasts with ordered edit batches. Use the [Flutter client on the matching branch](https://github.com/Pratham-commits-code/million_tickbox/tree/feature/realtime-board). The original boolean-only client uses a different wire format.

## Local NestJS server

Use Node 24 or newer. Run npm ci, npm test and npm start. Open a second terminal for Flutter. To serve its built web app on the same port, run:

```sh
WEB_ROOT=../million_tickbox/build/web npm start
```

The default address is http://127.0.0.1:3001. HOST and PORT override the listener. BOARD_DB defaults to board.sqlite in the working directory. Use a persistent disk and exactly one process for that file. A SQLite exclusive lock guards against accidental independent writers. No Redis, Firebase credentials or scheduled board reads are required. WebSocket-level ping frames detect disconnected clients.

## Cloudflare Workers Free adapter

The Worker is an alternative deployment target. It uses the same wire protocol and validation as NestJS. One named Durable Object per room serializes edits, stores 1,024-cell pages and receipts in SQLite, and broadcasts directly to hibernatable sockets. The deployment does not run a separate Node process. The two targets have independent databases. Clients that need to share a board must use the same target.

With the Flutter repository alongside this checkout, build the release as described in its README. Then run:

```sh
npm ci
npm test
npm run edge:check
npm run edge:assets
npm run edge:dev
```

The local Worker listens on http://127.0.0.1:8793. To exercise the same WebSocket test against a disposable local Worker, run:

```sh
TEST_LOCAL_WS=ws://127.0.0.1:8793/ws node --test test/board.test.cjs
npx wrangler deploy --dry-run
```

Use npm run edge:deploy with an authenticated personal Workers Free account when ready to publish. No paid plan, external database or billing configuration is needed. Daily free limits apply. A newly deployed room starts empty. During migration, freeze writes on the previous host, copy and verify its snapshot before switching links, and retain the old database for rollback. The receipts table grows by one record per committed batch so retries stay idempotent across restarts.

## Protocol

Connect to /ws for the game or /ws?room=backdrop for independent portfolio overrides. The public endpoint is anonymous. Every connection begins with a snapshot. The server accepts up to 128 unique, zero-based IDs in a batch, from 0 through 999999. Ink 0 clears a cell and 1–5 select colors. In the backdrop, explicit clears override decorative checks.

```json
{"type":"snapshot","seq":0,"edits":[]}
{"token":"unique-request-id-0001","edits":[[0,1],[999999,4]]}
{"type":"delta","seq":1,"token":"unique-request-id-0001","edits":[[0,1],[999999,4]]}
{"type":"ack","seq":1,"token":"unique-request-id-0001"}
```

The third line is sent to all peers after commit. Only a duplicate request gets the fourth line, to its sender. Reconnect after any sequence gap and resend unconfirmed tokens. Dense board snapshots use an eight-byte big-endian Float64 sequence and 500,000 bytes holding two inks each, even ID in the high nibble. Backdrop snapshots always use JSON. GET /v1/health is a health check.
