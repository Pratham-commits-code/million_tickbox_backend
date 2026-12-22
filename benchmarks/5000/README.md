# 5,000 simultaneous WebSockets

On 22 December 2026, the v2-only Worker at revision `8ca7c71` held all 5,000 connections throughout six local runs. All 82,259 submitted writes were acknowledged. No peer disconnected unexpectedly, missed a sequence or disagreed with a fresh snapshot. All three 400-write-per-second runs fell short of the scheduled rate.

| Workload | Confirmed / scheduled | Median | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| [64-cell burst](burst.json) | 5,000 / 5,000 | 954 ms | 1,087 ms | 1,104 ms |
| [Distributed, 30 seconds](distributed.json) | 5,000 / 5,000 | 346 ms | 610 ms | 942 ms |
| [Shared area, other tests running](contended.json) | 22,042 / 24,000 | 900 ms | 2,440 ms | 3,460 ms |
| [Shared area, isolated rerun](sustained.json) | 23,982 / 24,000 | 521 ms | 1,170 ms | 1,700 ms |
| [Shared area, decoded frame reuse](shared-decoding.json) | 23,235 / 24,000 | 729 ms | 1,770 ms | 3,370 ms |
| [Distributed, 100 writes/s for 30 seconds](steady.json) | 3,000 / 3,000 | 375 ms | 623 ms | 735 ms |

The burst took 85 ms to submit. All clients agreed on the same drawing 1,243 ms after the first send. The distributed run used 977 distinct windows.

During the first 60-second shared-area run, a Next.js build, browser checks and automated tests overlapped the benchmark on the same machine. The generator skipped 1,958 writes because their senders already had four unconfirmed writes. This run failed the offered-load check. All 22,042 submitted edits were acknowledged. The repeat used the same rate, database and in-flight limit after those jobs finished. It skipped 18 scheduled writes. In both cases, the skipped requests were never sent to the server. The latency figures only cover submitted requests.

The fifth run used the optional `--reuse-json` setting. One Node process still operated 5,000 sockets, validated each delivery and applied every edit to independent buffers. It reused parsed JSON only for identical public broadcasts with no receipts. It skipped 765 scheduled writes and did not meet the target either. This result does not identify JSON parsing as the bottleneck. Do not assume this setup can reliably sustain 400 writes per second.

Overlapping writes can make the final winning value impossible to predict independently. The generator excludes such cells from its predicted-state check. It still compares them across clients and against fresh authoritative reads. The raw reports list ambiguous cells for each run.

A separate workerd process loaded a SQLite backup after the fourth run. It recovered 49,842 checkpointed receipts and 6,182 receipts from 63 journal rows. All one million cells, the global count of 4,390 and revision 56,024 matched the original process. After the sixth run a second backup recovered 81,534 checkpointed receipts and 725 receipts from 29 rows. All cells matched again, with 6,486 colored cells at revision 82,259. The automated migration and replay test runs as part of `npm test`.

Recorded with Node 26.4.0 and workerd 1.20261217.1. Repeat the 200-writer command without `--reuse-json` once for the isolated run. Timing and the number of accepted writes can vary with machine load.

## Reproduce the workloads

Run the following against a disposable local Worker only. The runner uses the production entry point, real loopback WebSockets, SQLite, the production shard router and Durable Object classes. It does not use a Cloudflare account. The launcher removes its own temporary database on exit. Allow at least 10,000 open files per process and enough local ephemeral ports. Increase the shell limit in both terminals if needed.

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
node scripts/load-5000.cjs --url ws://127.0.0.1:8799/ws --mode standard --windows hot --writers 200 --interval-ms 500 --duration-ms 60000 --reuse-json --json
node scripts/load-5000.cjs --url ws://127.0.0.1:8799/ws --mode standard --windows distributed --writers 100 --interval-ms 1000 --duration-ms 30000 --json
```

## How to interpret the checks

- **Burst.** After every socket receives a snapshot, every client sends one request in one event-loop turn. Requests share 64 cells with a consistent color per cell. Each peer must see the complete ordered stream, all 64 final values and exactly its own token. The convergence clock starts before the first send.
- **Distributed.** Every client writes once over 30 seconds. Subscriptions span 977 windows across the board, usually 1,024 cells each. Writes include both sets and clears.
- **Steady distributed traffic.** One hundred writers send once per second for 30 seconds, with 4,900 other clients listening.
- **Sustained.** All clients view the same 1,024 cells. Two hundred senders each issue two single-cell writes per second for one minute. The other 4,800 clients receive the same changes.
- The distributed and sustained tests keep all clients open until outstanding acknowledgements and updates settle. Fresh sockets then read the full million cells in 123 slices, checking global totals and comparing each client’s final view with the independent read. The deterministic workload also checks expected final values. The CLI exits nonzero on a failed check.

## Scope

The load generator and workerd share an eight-core, 16 GiB Mac. Measurements include client event-loop delays, batching, durable writes, shard delivery and receipt parsing. They exclude browser rendering, internet transit, cross-region RPC, and hosted CPU and daily limits. The client count is the number simultaneously connected during each workload. It does not establish maximum capacity or sustained writes from 5,000 clients per second.

Public deployments must account for WebSocket upgrades, Durable Object RPCs, incoming messages, storage operations and duration. Check [Cloudflare’s current allowances](https://developers.cloudflare.com/durable-objects/platform/pricing/) before planning an event.
