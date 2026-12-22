# Million Tickbox server

Both servers support the full-board WebSocket protocol and version 2 viewport subscriptions. The game and portfolio backdrop are independent rooms. Nest and the Worker use separate databases, so clients sharing a board must connect to the same server.

## Local development and tests

Use Node 24 or later. The tests use disposable SQLite databases and loopback sockets. They include a workerd migration and restart test with a deliberately delayed RPC reply. No account or Flutter build is required.

```sh
npm ci
npm run edge:check
npm test
```

Run Nest locally with an isolated database. The default host is 127.0.0.1 and the default port is 3001. Set WEB_ROOT to serve a built web app alongside the socket endpoint.

```sh
BOARD_DB="$(mktemp -d)/board.sqlite" npm start
```

For a persistent Nest board, set BOARD_DB to a file on persistent storage. The default is board.sqlite in the current directory. Run one process per file. SQLite uses an exclusive lock, WAL and synchronous FULL. The only keepalive is a WebSocket ping.

### Local Worker

After the build above, run Wrangler in local mode with fresh storage. The empty public directory satisfies the static asset binding when testing sockets alone.

```sh
mkdir -p public
state="$(mktemp -d)"
npm run edge:dev -- --persist-to "$state"
```

From another terminal run the protocol suite against that disposable instance. This **writes test edits**. Use an empty, dedicated loopback server only. To check recovery manually, restart Wrangler with the same state directory.

```sh
TEST_LOCAL_WS=ws://127.0.0.1:8793/ws node --test test/board.test.cjs
```

## Protocol

Use `/ws?v=2&start=0&end=1024` for the game. Add `&room=backdrop` for portfolio overrides. Bounds are zero-based, start inclusive and end exclusive. They clamp to 0–1,000,000 with at most 8,192 cells. Reversed ranges are empty. A connection starts with a snapshot. Send a subscribe frame to replace the viewport and receive a new snapshot at the current revision.

```json
{"type":"snapshot","seq":0,"count":0,"start":0,"end":1024,"edits":[]}
{"token":"unique-request-id-0001","edits":[[0,1],[999999,4]]}
{"type":"batch","from":0,"seq":1,"count":2,"edits":[[0,1]],"acks":["unique-request-id-0001"]}
{"type":"subscribe","start":999000,"end":1000000}
{"type":"snapshot","seq":1,"count":2,"start":999000,"end":1000000,"edits":[[999999,4]]}
```

Clients can pipeline requests. Tokens use 16–80 ASCII letters, digits, underscores or hyphens and must be unique within a room. A request contains 1–128 distinct cell IDs from 0 through 999999. Ink 1–5 sets a color and 0 clears. Game snapshots omit unset cells. Backdrop snapshots retain explicit zeros that override seeded marks. Count is the room-wide number of nonzero cells.

Each batch covers revisions after `from` through `seq`. It contains the final value of each changed visible cell, including zero, and can have no visible edits. Only the submitting socket gets its committed tokens, including offscreen edits and retries. A duplicate-only ACK can have `from === seq`. Apply a batch only when `from` equals the last sequence. Replace the viewport and cursor on every snapshot. On a gap request another snapshot. On disconnect reconnect and retry unacknowledged tokens unchanged.

### Legacy clients

Use `/ws` or `/ws?room=backdrop` for v1. Each accepted request still produces one ordered delta for every v1 peer. Only the submitting peer gets a duplicate ACK at the original revision.

```json
{"type":"snapshot","seq":0,"edits":[]}
{"token":"unique-request-id-0001","edits":[[0,1],[999999,4]]}
{"type":"delta","seq":1,"token":"unique-request-id-0001","edits":[[0,1],[999999,4]]}
{"type":"ack","seq":1,"token":"unique-request-id-0001"}
```

Above 16,384 set game cells, a v1 snapshot uses an eight-byte big-endian Float64 sequence followed by 500,000 bytes of packed inks, even index first in the high nibble. Backdrop snapshots always use JSON. GET /v1/health checks the HTTP listener.

## Ordering, durability and migration

The Worker routes each upgrade to one of 16 ConnectionShard objects per room and protocol. Each shard uses hibernatable sockets and retains viewports and a shared sequence cursor in attachments. It groups submissions for 10 ms. The original BoardRoom object orders all submissions for its room on a 70 ms flush timer. A writing shard gets its ordered update and private receipts in the RPC response. Other registered shards receive an RPC push. A sequence gap forces a fresh coordinator snapshot. Empty registrations are pruned on the next write. No upstream socket, alarm or polling runs while idle. Nest uses the same journal, ordering and viewport logic in one process.

Each nonempty commit writes one SQLite journal row containing ordered tokens and final edits. A flush accepts at most 8,192 requests and 65,536 edits. The maximum JSON payload is 1,400,834 bytes. The Worker awaits storage sync before publishing. At the next flush after 128 rows, 8,192 tokens or 32,768 dirty cells, one transaction checkpoints dirty pages (Nest cells), archives receipts and removes the journal tail. Startup replays any remaining tail after loading the checkpoint. Receipt retention preserves deduplication and grows with successful requests. Check storage, write, request and duration quotas before sustained traffic. A loopback test cannot establish production capacity or plan cost.

Keep the original Worker name, ROOMS binding, BoardRoom class and room names. The v2 Wrangler migration adds only ConnectionShard. Existing 1,024-byte pages, backdrop sentinel 6, cells and receipts are reused in place. The new tables are created on first access. Pre-migration sockets reconnect through the new router. Before any upgrade, stop writes and retain a consistent database backup. Verify both rooms, counts and duplicate tokens on an isolated copy. An older binary cannot replay a journal tail. Before rolling back, freeze writes and checkpoint the tail with the new code or restore the pre-upgrade backup, accounting for edits since backup.

## Load testing

[Reproduce the 5,000-socket tests and inspect the measurements](benchmarks/5000/README.md). The load tools are restricted to loopback. They must be run against a disposable board.
