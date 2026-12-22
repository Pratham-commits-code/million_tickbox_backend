# 5,000 simultaneous WebSockets

On 22 December 2026, the Worker at revision `b1e60f6` held all 5,000 connections in each test. It acknowledged all 34,000 writes across three runs with zero unexpected disconnects, sequence gaps or observed state mismatches. Each row links to the output. Timings are in milliseconds.

| Workload | Confirmed writes | Median | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| [Same 64 cells, one burst](burst.json) | 5,000 | 590 | 649 | 662 |
| [Distributed, 30 seconds](distributed.json) | 5,000 | 440 | 1,030 | 1,400 |
| [Shared window, 60 seconds](sustained.json) | 24,000 | 437 | 1,010 | 1,760 |

The burst took 58 ms to submit and 681 ms from the first send to the last converged client. During the sustained test, overlapping writes on 38 cells prevented the generator from independently predicting which edit should win. Those cells were still included in all comparisons of peers with fresh snapshots. The full-board scan counted 4,402 colored cells at revision 34,000.

A separate workerd process loaded a SQLite backup taken after these runs. It recovered 32,924 checkpointed receipts and 1,076 receipts across eight journal rows. The revision, count and all one million cells matched the original process. The automated migration and replay test runs as part of `npm test`.

These numbers come from one consecutive run per workload, with Node 26.4.0 and workerd 1.20261217.1. Preliminary runs varied, including an earlier shared-cell burst taking 1,404 ms to converge and a distributed p95 of 883 ms.

## Reproduce the workloads

Run the following against a disposable local Worker only. The runner uses the deployed entry point, real loopback WebSockets, SQLite, the production shard router and Durable Object classes. It does not use a Cloudflare account. The launcher removes its own temporary database on exit. Allow at least 10,000 open files per process and enough local ephemeral ports. Increase the shell limit in both terminals if needed.

From the repository root, with Node 24 or newer, start the isolated Worker.

```sh
npm ci
node scripts/local-edge.mjs 8799
```

In a second terminal, run these in order against the same Worker. The burst needs a fresh database. Keep other clients off the test port. Stop the Worker with Ctrl+C afterwards.

```sh
node scripts/hotspot.cjs 8799 5000
node scripts/load-5000.cjs --url ws://127.0.0.1:8799/ws --mode all-writers --windows distributed --duration-ms 30000 --json
node scripts/load-5000.cjs --url ws://127.0.0.1:8799/ws --mode standard --windows hot --writers 200 --interval-ms 500 --duration-ms 60000 --json
```

## How to interpret the checks

- **Burst.** After every socket receives a snapshot, every client sends one request in one event-loop turn. Requests share 64 cells with a consistent color per cell. Each peer must see the complete ordered stream, all 64 final values and exactly its own token. The convergence clock starts before the first send.
- **Distributed.** Every client writes once over 30 seconds. Subscriptions span 977 windows across the board, usually 1,024 cells each. Writes include both sets and clears.
- **Sustained.** All clients view the same 1,024 cells. Two hundred senders each issue two single-cell writes per second for one minute. The other 4,800 clients receive the same changes.
- The latter two tests keep all clients open until outstanding acknowledgements and updates settle. Fresh sockets then read the full million cells in 123 slices, checking global totals and comparing each client’s final view with the independent read. The deterministic workload also checks expected final values. The CLI exits nonzero on a failed check.

## Scope

The load generator and workerd share an eight-core, 16 GiB Mac. Measurements include client event-loop delays, batching, durable writes, shard delivery and receipt parsing. They exclude browser rendering, internet transit, cross-region RPC, and hosted CPU and daily limits. The client count is the number simultaneously connected during each workload. It does not establish maximum capacity or sustained writes from 5,000 clients per second.

Public deployments must account for WebSocket upgrades, Durable Object RPCs, incoming messages, storage operations and duration. Check [Cloudflare’s current allowances](https://developers.cloudflare.com/durable-objects/platform/pricing/) before planning an event.
