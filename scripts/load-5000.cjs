#!/usr/bin/env node
'use strict';

const crypto = require('node:crypto');
const { performance } = require('node:perf_hooks');
const WebSocket = require('ws');

const BOARD_SIZE = 1_000_000;
const MAX_WINDOW_SPAN = 8192;
const MAX_EDITS_PER_WRITE = 128;
const MAX_ERROR_SAMPLES = 20;
const MAX_BUFFERED_BYTES = 2 * 1024 * 1024;

// Fixed-memory latency histogram (3,901 Uint32 buckets = ~15.6 KB):
//   [0, 100) ms      -> 0.1 ms buckets (1000)
//   [100, 1000) ms   -> 1 ms buckets   (900)
//   [1000, 10000) ms -> 10 ms buckets  (900)
//   [10000, 120000)  -> 100 ms buckets (1100)
//   >= 120000 ms     -> overflow       (1)
class LatencyHistogram {
  constructor() {
    this.buckets = new Uint32Array(3901);
    this.count = 0;
    this.sum = 0;
    this.min = Infinity;
    this.max = 0;
  }

  record(ms) {
    const v = ms < 0 ? 0 : ms;
    this.count++;
    this.sum += v;
    if (v < this.min) this.min = v;
    if (v > this.max) this.max = v;

    let idx;
    if (v < 100) {
      idx = Math.floor(v * 10);
    } else if (v < 1000) {
      idx = 1000 + Math.floor(v - 100);
    } else if (v < 10000) {
      idx = 1900 + Math.floor((v - 1000) / 10);
    } else if (v < 120000) {
      idx = 2800 + Math.floor((v - 10000) / 100);
    } else {
      idx = 3900;
    }
    this.buckets[idx]++;
  }

  bucketUpperBound(idx) {
    if (idx < 1000) return (idx + 1) / 10;
    if (idx < 1900) return 100 + (idx - 1000 + 1);
    if (idx < 2800) return 1000 + (idx - 1900 + 1) * 10;
    if (idx < 3900) return 10000 + (idx - 2800 + 1) * 100;
    return this.max;
  }

  percentile(p) {
    if (this.count === 0) return null;
    const target = Math.ceil((p / 100) * this.count);
    let seen = 0;
    for (let i = 0; i < this.buckets.length; i++) {
      seen += this.buckets[i];
      if (seen >= target) {
        return Math.min(this.max, this.bucketUpperBound(i));
      }
    }
    return this.max;
  }

  summary() {
    if (this.count === 0) {
      return { count: 0, minMs: null, avgMs: null, p50Ms: null, p95Ms: null, p99Ms: null, maxMs: null };
    }
    const round = (x) => Math.round(x * 100) / 100;
    return {
      count: this.count,
      minMs: round(this.min),
      avgMs: round(this.sum / this.count),
      p50Ms: round(this.percentile(50)),
      p95Ms: round(this.percentile(95)),
      p99Ms: round(this.percentile(99)),
      maxMs: round(this.max),
    };
  }
}

// Deterministic Mulberry32 PRNG for reproducible runs.
function createRng(seed) {
  let state = seed >>> 0;
  return function next() {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function printHelp() {
  console.log(`Million Tickbox v2 WebSocket Load Test (5000 simultaneous sockets)

Usage:
  node scripts/load-5000.cjs --url ws://127.0.0.1:3001/ws [options]

Required:
  --url <ws-url>             Explicit loopback WebSocket URL (strictly ws://127.0.0.1:<port>/ws)

Mode & Scale:
  --mode <mode>              'standard' (default) or 'all-writers' (all sockets write, staggered over duration)
  --clients <n>              Simultaneous WebSocket client count (default: 5000)
  --ramp-ms <ms>             Connection ramp duration in ms (default: 10000)
  --max-connecting <n>       Max concurrent in-flight handshakes during ramp (default: 128)
  --ready-timeout-ms <ms>    Max wait after ramp for all initial snapshots (default: 30000)

Writers & Workload:
  --writers <n>              Writer count in standard mode (default: 100; forced to --clients in all-writers)
  --interval-ms <ms>         Write interval per writer in standard mode (default: 1000)
  --duration-ms <ms>         Active write phase duration in ms (default: 30000)
  --writes-per-writer <n>    Writes per writer in all-writers mode (default: 1)
  --edits-per-write <n>      Edits per submitted batch, 1..128 (default: 1)
  --clear-ratio <0..1>       Fraction of writes targeting ink=0 clears (default: 0.25)
  --max-in-flight <n>        Max unacked writes per writer (default: 4)

Windows:
  --windows <layout>         'distributed' (default) or 'hot'
  --window-size <n>          Subscription span, 1..8192 (default: 1024)
  --hot-start <n>            Start cell for 'hot' window mode (default: 0)

Verification & Timeouts:
  --ack-timeout-ms <ms>      Max wait after write phase for remaining acks (default: 15000)
  --settle-ms <ms>           Quiet period after acks for peer convergence (default: 500)
  --settle-timeout-ms <ms>   Max wait for peer convergence after acks (default: 15000)
  --verify-scope <scope>     'full' (all 1M cells, default) or 'touched' (subscribed windows)
  --verify-concurrency <n>   Fresh verifier sockets used post-run (default: 8)
  --connect-timeout-ms <ms>  Per-socket handshake timeout in ms (default: 15000)

Reproducibility & Output:
  --seed <n>                 PRNG seed (default: 1337)
  --run-id <str>             Unique token prefix, 4..24 chars [A-Za-z0-9_-] (default: random 8-hex)
  --reuse-json               Reuse decoded identical public frames within this generator
  --json                     Print JSON summary only
  --help, -h                 Show this help message

Examples:
  # 5000 simultaneous sockets, all 5000 writing staggered over 30s, distributed windows
  node scripts/load-5000.cjs --url ws://127.0.0.1:3001/ws --mode all-writers --windows distributed --duration-ms 30000

  # 5000 simultaneous sockets on one hot 1024-cell window, 200 active writers every 500ms for 20s
  node scripts/load-5000.cjs --url ws://127.0.0.1:3001/ws --mode standard --windows hot --writers 200 --interval-ms 500 --duration-ms 20000
`);
}

function parseIntArg(name, raw, min, max) {
  if (!/^-?\d+$/.test(String(raw))) {
    throw new Error(`Invalid integer for ${name}: ${raw}`);
  }
  const n = Number.parseInt(raw, 10);
  if (!Number.isSafeInteger(n) || n < min || n > max) {
    throw new Error(`${name} must be an integer between ${min} and ${max} (got ${raw})`);
  }
  return n;
}

function parseFloatArg(name, raw, min, max) {
  const n = Number(raw);
  if (!Number.isFinite(n) || n < min || n > max) {
    throw new Error(`${name} must be a number between ${min} and ${max} (got ${raw})`);
  }
  return n;
}

function validateLoopbackUrl(rawUrl) {
  if (!rawUrl || typeof rawUrl !== 'string') {
    throw new Error('Missing required --url (must be an explicit ws://127.0.0.1:<port>/ws URL)');
  }
  let parsed;
  try {
    parsed = new URL(rawUrl);
  } catch {
    throw new Error(`Invalid URL for --url: ${rawUrl}`);
  }
  if (parsed.protocol !== 'ws:') {
    throw new Error(`Refusing non-ws protocol "${parsed.protocol}"; --url must use ws://127.0.0.1`);
  }
  if (parsed.hostname !== '127.0.0.1') {
    throw new Error(`Refusing non-loopback host "${parsed.hostname}"; --url must explicitly target 127.0.0.1`);
  }
  if (!parsed.port) {
    throw new Error(`Explicit port required in --url (got ${rawUrl})`);
  }
  if (parsed.pathname !== '/ws') {
    throw new Error(`Expected pathname "/ws" in --url (got "${parsed.pathname}")`);
  }
  return parsed;
}

function parseArgs(argv) {
  const cfg = {
    url: null,
    mode: 'standard',
    clients: 5000,
    rampMs: 10000,
    maxConnecting: 128,
    readyTimeoutMs: 30000,
    writers: null,
    intervalMs: 1000,
    durationMs: 30000,
    writesPerWriter: 1,
    editsPerWrite: 1,
    clearRatio: 0.25,
    maxInFlight: 4,
    windows: 'distributed',
    windowSize: 1024,
    hotStart: 0,
    ackTimeoutMs: 15000,
    settleMs: 500,
    settleTimeoutMs: 15000,
    verifyScope: 'full',
    verifyConcurrency: 8,
    connectTimeoutMs: 15000,
    seed: 1337,
    runId: crypto.randomBytes(4).toString('hex'),
    json: false,
    help: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--help' || arg === '-h') {
      cfg.help = true;
      return cfg;
    }
    if (arg === '--reuse-json') {
      cfg.reuseJson = true;
      continue;
    }
    if (arg === '--json') {
      cfg.json = true;
      continue;
    }
    let key = arg;
    let val;
    const eq = arg.indexOf('=');
    if (eq !== -1) {
      key = arg.slice(0, eq);
      val = arg.slice(eq + 1);
    } else {
      if (i + 1 >= argv.length) {
        throw new Error(`Missing value for option ${key}`);
      }
      val = argv[++i];
    }

    switch (key) {
      case '--url':
        cfg.url = val;
        break;
      case '--mode':
        if (val !== 'standard' && val !== 'all-writers') {
          throw new Error(`Invalid --mode "${val}"; expected 'standard' or 'all-writers'`);
        }
        cfg.mode = val;
        break;
      case '--clients':
        cfg.clients = parseIntArg('--clients', val, 1, 50000);
        break;
      case '--ramp-ms':
        cfg.rampMs = parseIntArg('--ramp-ms', val, 0, 600000);
        break;
      case '--max-connecting':
        cfg.maxConnecting = parseIntArg('--max-connecting', val, 1, 2048);
        break;
      case '--ready-timeout-ms':
        cfg.readyTimeoutMs = parseIntArg('--ready-timeout-ms', val, 500, 600000);
        break;
      case '--writers':
        cfg.writers = parseIntArg('--writers', val, 0, 50000);
        break;
      case '--interval-ms':
        cfg.intervalMs = parseIntArg('--interval-ms', val, 10, 600000);
        break;
      case '--duration-ms':
        cfg.durationMs = parseIntArg('--duration-ms', val, 100, 3600000);
        break;
      case '--writes-per-writer':
        cfg.writesPerWriter = parseIntArg('--writes-per-writer', val, 1, 1000);
        break;
      case '--edits-per-write':
        cfg.editsPerWrite = parseIntArg('--edits-per-write', val, 1, MAX_EDITS_PER_WRITE);
        break;
      case '--clear-ratio':
        cfg.clearRatio = parseFloatArg('--clear-ratio', val, 0, 1);
        break;
      case '--max-in-flight':
        cfg.maxInFlight = parseIntArg('--max-in-flight', val, 1, 1000);
        break;
      case '--windows':
        if (val !== 'hot' && val !== 'distributed') {
          throw new Error(`Invalid --windows "${val}"; expected 'hot' or 'distributed'`);
        }
        cfg.windows = val;
        break;
      case '--window-size':
        cfg.windowSize = parseIntArg('--window-size', val, 1, MAX_WINDOW_SPAN);
        break;
      case '--hot-start':
        cfg.hotStart = parseIntArg('--hot-start', val, 0, BOARD_SIZE - 1);
        break;
      case '--ack-timeout-ms':
        cfg.ackTimeoutMs = parseIntArg('--ack-timeout-ms', val, 500, 600000);
        break;
      case '--settle-ms':
        cfg.settleMs = parseIntArg('--settle-ms', val, 50, 60000);
        break;
      case '--settle-timeout-ms':
        cfg.settleTimeoutMs = parseIntArg('--settle-timeout-ms', val, 500, 600000);
        break;
      case '--verify-scope':
        if (val !== 'full' && val !== 'touched') {
          throw new Error(`Invalid --verify-scope "${val}"; expected 'full' or 'touched'`);
        }
        cfg.verifyScope = val;
        break;
      case '--verify-concurrency':
        cfg.verifyConcurrency = parseIntArg('--verify-concurrency', val, 1, 64);
        break;
      case '--connect-timeout-ms':
        cfg.connectTimeoutMs = parseIntArg('--connect-timeout-ms', val, 500, 120000);
        break;
      case '--seed':
        cfg.seed = parseIntArg('--seed', val, 0, 0xffffffff);
        break;
      case '--run-id':
        if (!/^[A-Za-z0-9_-]{4,24}$/.test(val)) {
          throw new Error('--run-id must be 4..24 chars matching [A-Za-z0-9_-]');
        }
        cfg.runId = val;
        break;
      default:
        throw new Error(`Unknown option: ${key}`);
    }
  }

  cfg.parsedUrl = validateLoopbackUrl(cfg.url);

  if (cfg.mode === 'all-writers') {
    cfg.writers = cfg.clients;
  } else if (cfg.writers === null) {
    cfg.writers = Math.min(100, cfg.clients);
  }
  if (cfg.writers > cfg.clients) {
    throw new Error(`--writers (${cfg.writers}) cannot exceed --clients (${cfg.clients})`);
  }
  if (cfg.windows === 'hot' && cfg.hotStart + cfg.windowSize > BOARD_SIZE) {
    throw new Error(`hot window [${cfg.hotStart}, ${cfg.hotStart + cfg.windowSize}) exceeds board size ${BOARD_SIZE}`);
  }
  if (cfg.editsPerWrite > cfg.windowSize) {
    throw new Error(`--edits-per-write (${cfg.editsPerWrite}) cannot exceed --window-size (${cfg.windowSize})`);
  }
  return cfg;
}

function buildWindowUrl(baseUrl, start, end) {
  const u = new URL(baseUrl.toString());
  u.searchParams.set('v', '2');
  u.searchParams.set('start', String(start));
  u.searchParams.set('end', String(end));
  return u.toString();
}

function buildWindowPlan(cfg) {
  const uniqueWindows = [];
  const clientWindowIdx = new Int32Array(cfg.clients);

  if (cfg.windows === 'hot') {
    uniqueWindows.push({ start: cfg.hotStart, end: cfg.hotStart + cfg.windowSize });
    clientWindowIdx.fill(0);
    return { uniqueWindows, clientWindowIdx };
  }

  const totalBoardWindows = Math.ceil(BOARD_SIZE / cfg.windowSize);
  if (cfg.clients >= totalBoardWindows) {
    for (let w = 0; w < totalBoardWindows; w++) {
      const start = w * cfg.windowSize;
      const end = Math.min(BOARD_SIZE, start + cfg.windowSize);
      uniqueWindows.push({ start, end });
    }
    for (let i = 0; i < cfg.clients; i++) {
      clientWindowIdx[i] = i % totalBoardWindows;
    }
  } else {
    // Pair clients onto evenly spaced windows across the 1M board so even small
    // validation runs exercise both in-window peer consistency and out-of-window filtering.
    const activeWindows = Math.max(1, Math.min(totalBoardWindows, Math.ceil(cfg.clients / 2)));
    for (let k = 0; k < activeWindows; k++) {
      const boardWinIdx = Math.floor((k * totalBoardWindows) / activeWindows);
      const start = boardWinIdx * cfg.windowSize;
      const end = Math.min(BOARD_SIZE, start + cfg.windowSize);
      uniqueWindows.push({ start, end });
    }
    for (let i = 0; i < cfg.clients; i++) {
      clientWindowIdx[i] = Math.floor(i / 2) % activeWindows;
    }
  }

  return { uniqueWindows, clientWindowIdx };
}

function buildVerifierSpans(cfg, uniqueWindows) {
  if (cfg.verifyScope === 'full') {
    const spans = [];
    for (let start = 0; start < BOARD_SIZE; start += MAX_WINDOW_SPAN) {
      spans.push({ start, end: Math.min(BOARD_SIZE, start + MAX_WINDOW_SPAN) });
    }
    return spans;
  }

  // Merge subscribed windows into contiguous spans of at most MAX_WINDOW_SPAN.
  const sorted = uniqueWindows
    .slice()
    .sort((a, b) => a.start - b.start || a.end - b.end);
  const spans = [];
  for (const w of sorted) {
    const prev = spans.length > 0 ? spans[spans.length - 1] : null;
    if (prev && w.start <= prev.end && Math.max(prev.end, w.end) - prev.start <= MAX_WINDOW_SPAN) {
      prev.end = Math.max(prev.end, w.end);
    } else {
      spans.push({ start: w.start, end: w.end });
    }
  }
  return spans;
}

function makeBoundedCollector() {
  const items = [];
  return {
    count: 0,
    samples: items,
    push(sample) {
      this.count++;
      if (items.length < MAX_ERROR_SAMPLES) {
        items.push(sample);
      }
    },
  };
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function raceWithTimeout(promises, timeoutMs, onTimeout) {
  let timer;
  try {
    return await Promise.race([
      ...promises,
      new Promise((resolve) => {
        timer = setTimeout(() => {
          resolve(typeof onTimeout === 'function' ? onTimeout() : onTimeout);
        }, timeoutMs);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function closeSocketsGracefully(sockets, timeoutMs = 5000) {
  const pending = [];
  for (let i = 0; i < sockets.length; i++) {
    const ws = sockets[i];
    if (!ws) continue;
    if (ws.readyState === WebSocket.CLOSED) continue;
    pending.push(
      new Promise((resolve) => {
        ws.once('close', resolve);
        try {
          if (ws.readyState === WebSocket.OPEN) {
            ws.close(1000, 'load-complete');
          } else {
            ws.terminate();
          }
        } catch {
          resolve();
        }
      })
    );
  }
  if (pending.length === 0) return;

  await raceWithTimeout([Promise.all(pending)], timeoutMs, () => {
    for (let i = 0; i < sockets.length; i++) {
      const ws = sockets[i];
      if (ws && ws.readyState !== WebSocket.CLOSED) {
        try {
          ws.terminate();
        } catch {
          // ignore
        }
      }
    }
  });
}

async function runFreshVerifier(cfg, spans) {
  const authoritativeBoard = new Uint8Array(BOARD_SIZE);
  const workerCount = Math.min(cfg.verifyConcurrency, spans.length);
  const verifierErrors = makeBoundedCollector();
  let nextSpanIdx = 0;
  let verifySeq = null;
  let verifyCount = null;
  let verifierSeqDrift = 0;
  let verifierNonZeroSum = 0;
  let snapshotsVerified = 0;

  async function runWorker(workerId) {
    let ws = null;
    let pendingResolver = null;
    let pendingSpan = null;
    let pendingTimer = null;

    const failPending = (err) => {
      if (pendingTimer) {
        clearTimeout(pendingTimer);
        pendingTimer = null;
      }
      if (pendingResolver) {
        const r = pendingResolver;
        pendingResolver = null;
        r.reject(err);
      }
    };

    const waitForSnapshot = (span) =>
      new Promise((resolve, reject) => {
        pendingSpan = span;
        pendingResolver = { resolve, reject };
        pendingTimer = setTimeout(() => {
          failPending(new Error(`Verifier worker ${workerId} timed out waiting for snapshot [${span.start}, ${span.end})`));
        }, cfg.connectTimeoutMs);
      });

    try {
      while (true) {
        const idx = nextSpanIdx++;
        if (idx >= spans.length) break;
        const span = spans[idx];

        let snapshot;
        if (!ws) {
          const url = buildWindowUrl(cfg.parsedUrl, span.start, span.end);
          ws = new WebSocket(url, {
            perMessageDeflate: false,
            handshakeTimeout: cfg.connectTimeoutMs,
          });
          const snapPromise = waitForSnapshot(span);
          ws.on('message', (data, isBinary) => {
            if (isBinary) {
              verifierErrors.push({ workerId, kind: 'binary_frame' });
              failPending(new Error('Verifier received binary frame'));
              return;
            }
            let msg;
            try {
              msg = JSON.parse(data.toString('utf8'));
            } catch {
              verifierErrors.push({ workerId, kind: 'invalid_json' });
              failPending(new Error('Verifier received invalid JSON'));
              return;
            }
            if (msg.type === 'snapshot') {
              if (pendingResolver && pendingSpan) {
                if (msg.start !== pendingSpan.start || msg.end !== pendingSpan.end) {
                  verifierErrors.push({
                    workerId,
                    kind: 'mismatched_snapshot_window',
                    expected: pendingSpan,
                    actual: { start: msg.start, end: msg.end },
                  });
                  failPending(
                    new Error(
                      `Verifier worker ${workerId} expected snapshot [${pendingSpan.start}, ${pendingSpan.end}) but got [${msg.start}, ${msg.end})`
                    )
                  );
                  return;
                }
                const r = pendingResolver;
                pendingResolver = null;
                pendingSpan = null;
                if (pendingTimer) {
                  clearTimeout(pendingTimer);
                  pendingTimer = null;
                }
                r.resolve(msg);
              }
            } else if (msg.type === 'batch') {
              // Ignore benign quiet batches unless seq advances unexpectedly during verification.
              if (verifySeq !== null && Number.isInteger(msg.seq) && msg.seq > verifySeq) {
                verifierSeqDrift++;
              }
            } else {
              verifierErrors.push({ workerId, kind: 'unknown_type', type: msg.type });
            }
          });
          ws.on('error', (err) => {
            verifierErrors.push({ workerId, kind: 'ws_error', message: err.message });
            failPending(err);
          });
          ws.on('close', (code, reason) => {
            if (pendingResolver) {
              const rText = reason ? reason.toString('utf8') : '';
              verifierErrors.push({ workerId, kind: 'unexpected_close', code, reason: rText });
              failPending(new Error(`Verifier socket closed (${code} ${rText})`));
            }
          });
          snapshot = await snapPromise;
        } else {
          const snapPromise = waitForSnapshot(span);
          ws.send(JSON.stringify({ type: 'subscribe', start: span.start, end: span.end }));
          snapshot = await snapPromise;
        }

        if (
          !Number.isInteger(snapshot.seq) ||
          snapshot.seq < 0 ||
          !Number.isInteger(snapshot.count) ||
          snapshot.count < 0 ||
          snapshot.count > BOARD_SIZE ||
          !Array.isArray(snapshot.edits)
        ) {
          verifierErrors.push({ workerId, kind: 'invalid_snapshot_shape', span });
          continue;
        }

        if (verifySeq === null) {
          verifySeq = snapshot.seq;
          verifyCount = snapshot.count;
        } else if (snapshot.seq !== verifySeq || snapshot.count !== verifyCount) {
          verifierSeqDrift++;
          verifierErrors.push({
            workerId,
            kind: 'snapshot_seq_or_count_drift',
            expectedSeq: verifySeq,
            actualSeq: snapshot.seq,
            expectedCount: verifyCount,
            actualCount: snapshot.count,
            span,
          });
        }

        // Populate authoritative board slice for this span.
        authoritativeBoard.fill(0, span.start, span.end);
        let spanNonZero = 0;
        for (let i = 0; i < snapshot.edits.length; i++) {
          const pair = snapshot.edits[i];
          if (!Array.isArray(pair) || pair.length !== 2) {
            verifierErrors.push({ workerId, kind: 'invalid_edit_tuple', span });
            continue;
          }
          const id = pair[0];
          const ink = pair[1];
          if (!Number.isInteger(id) || id < span.start || id >= span.end) {
            verifierErrors.push({ workerId, kind: 'out_of_window_snapshot_edit', span, id, ink });
            continue;
          }
          if (!Number.isInteger(ink) || ink < 0 || ink > 5) {
            verifierErrors.push({ workerId, kind: 'invalid_ink_snapshot_edit', span, id, ink });
            continue;
          }
          const prev = authoritativeBoard[id];
          if (prev === 0 && ink > 0) spanNonZero++;
          else if (prev > 0 && ink === 0) spanNonZero--;
          authoritativeBoard[id] = ink;
        }
        verifierNonZeroSum += spanNonZero;
        snapshotsVerified++;
      }
    } finally {
      if (pendingTimer) clearTimeout(pendingTimer);
      if (ws && ws.readyState !== WebSocket.CLOSED) {
        try {
          ws.close(1000, 'verify-done');
        } catch {
          try {
            ws.terminate();
          } catch {
            // ignore
          }
        }
      }
    }
  }

  const workers = [];
  for (let i = 0; i < workerCount; i++) {
    workers.push(runWorker(i));
  }
  const results = await Promise.allSettled(workers);
  for (const r of results) {
    if (r.status === 'rejected') {
      verifierErrors.push({ kind: 'worker_failed', message: r.reason && r.reason.message ? r.reason.message : String(r.reason) });
    }
  }

  return {
    authoritativeBoard,
    verifySeq,
    verifyCount,
    verifierSeqDrift,
    verifierNonZeroSum,
    snapshotsVerified,
    expectedSpans: spans.length,
    verifierErrors,
  };
}

async function runLoadTest(cfg) {
  const tStart = performance.now();
  const rng = createRng(cfg.seed);
  const { uniqueWindows, clientWindowIdx } = buildWindowPlan(cfg);

  const clients = new Array(cfg.clients);
  const sockets = new Array(cfg.clients);
  const windowMaxAckSeq = new Float64Array(uniqueWindows.length);
  windowMaxAckSeq.fill(-1);

  // Deterministic expected state tracking across the 1M board:
  //   -2 = unobserved (outside subscribed windows on a non-empty initial board)
  //   -1 = ambiguous (concurrent in-flight writes collided on same cell)
  // 0..5 = deterministic expected ink
  const expectedInk = new Int8Array(BOARD_SIZE);
  expectedInk.fill(-2);
  const inFlightCellCount = new Uint16Array(BOARD_SIZE);
  let ambiguousCellCount = 0;
  let expectedCount = 0;

  // Counters & bounded error collectors.
  let phase = 'ramp'; // ramp | load | ack-wait | settle | closing | verify | done
  let openCount = 0;
  let readyCount = 0;
  let openAtStart = 0;
  let minOpenDuringLoad = cfg.clients;
  let maxOpenDuringLoad = 0;
  let openAtEndOfLoad = 0;
  let openAtEndOfSettle = 0;

  let highestSeq = -1;
  let clientsAtHighestSeq = 0;
  let framesReceived = 0;
  let batchesReceived = 0;
  let editsApplied = 0;

  let writesSubmitted = 0;
  let totalEditsSubmitted = 0;
  let clearEditsSubmitted = 0;
  let acksDelivered = 0;
  let totalInFlight = 0;
  let uniqueWritersSubmitted = 0;
  let uniqueWritersAcked = 0;
  let backpressureDrops = 0;
  let sendErrors = 0;

  const latency = new LatencyHistogram();
  const connectErrors = makeBoundedCollector();
  const unexpectedDisconnects = makeBoundedCollector();
  const sequenceGaps = makeBoundedCollector();
  const outOfWindowEdits = makeBoundedCollector();
  const protocolErrors = makeBoundedCollector();
  const initialSnapshotDrifts = makeBoundedCollector();

  let rampAborted = false;
  let shuttingDown = false;

  // Event-driven waiters (no busy polling).
  let onAllReadyResolve = null;
  let onRampAbortResolve = null;
  let onAllAcksResolve = null;
  let onSettleActivity = null;

  const markReadyIfDone = () => {
    if (phase === 'ramp' && readyCount === cfg.clients && openCount === cfg.clients && onAllReadyResolve) {
      const r = onAllReadyResolve;
      onAllReadyResolve = null;
      r();
    }
  };

  const triggerRampAbort = () => {
    if (!rampAborted && phase === 'ramp') {
      rampAborted = true;
      if (onRampAbortResolve) {
        const r = onRampAbortResolve;
        onRampAbortResolve = null;
        r();
      }
    }
  };

  const updateSeqTracking = (client, oldSeq, newSeq) => {
    if (newSeq === oldSeq) return;
    if (newSeq > highestSeq) {
      highestSeq = newSeq;
      clientsAtHighestSeq = 1;
    } else if (newSeq === highestSeq && oldSeq < highestSeq) {
      clientsAtHighestSeq++;
    } else if (oldSeq === highestSeq && newSeq < highestSeq) {
      clientsAtHighestSeq = Math.max(0, clientsAtHighestSeq - 1);
    }
  };

  const handleAck = (client, token, entry, ackSeq) => {
    client.pending.delete(token);
    totalInFlight--;
    acksDelivered++;

    const latencyMs = Number(process.hrtime.bigint() - entry.sentAtNs) / 1e6;
    latency.record(latencyMs);

    if (client.ackedWrites === 0) {
      uniqueWritersAcked++;
    }
    client.ackedWrites++;

    if (ackSeq > windowMaxAckSeq[client.windowIdx]) {
      windowMaxAckSeq[client.windowIdx] = ackSeq;
    }

    const edits = entry.edits;
    for (let i = 0; i < edits.length; i++) {
      const id = edits[i][0];
      const ink = edits[i][1];
      inFlightCellCount[id]--;
      const prev = expectedInk[id];
      if (prev >= 0) {
        if (prev === 0 && ink > 0) expectedCount++;
        else if (prev > 0 && ink === 0) expectedCount--;
        expectedInk[id] = ink;
      }
    }

    if (phase === 'ack-wait' && totalInFlight === 0 && onAllAcksResolve) {
      const r = onAllAcksResolve;
      onAllAcksResolve = null;
      r();
    }
  };

  // Signal handler for clean termination.
  const onSignal = (sig) => {
    shuttingDown = true;
    phase = 'closing';
    for (let i = 0; i < sockets.length; i++) {
      const ws = sockets[i];
      if (ws && ws.readyState !== WebSocket.CLOSED) {
        try {
          ws.terminate();
        } catch {
          // ignore
        }
      }
    }
    process.stderr.write(`\nAborted by ${sig}; terminated sockets.\n`);
    process.exit(sig === 'SIGINT' ? 130 : 143);
  };
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);

  try {
    // 1. Initialize client state objects.
    for (let i = 0; i < cfg.clients; i++) {
      const wIdx = clientWindowIdx[i];
      const win = uniqueWindows[wIdx];
      const span = win.end - win.start;
      clients[i] = {
        id: i,
        windowIdx: wIdx,
        start: win.start,
        end: win.end,
        span,
        cells: new Uint8Array(span),
        ready: false,
        open: false,
        hadConnectError: false,
        lastSeq: -1,
        lastCount: -1,
        pending: null,
        submittedWrites: 0,
        ackedWrites: 0,
        nextTokenSeq: 0,
        // Small cursor for picking clear/set targets inside window without scanning whole window.
        cursor: Math.floor(rng() * span),
      };
    }

    // 2. Ramp up all sockets smoothly with bounded concurrent handshakes.
    const tRampStart = performance.now();
    let launched = 0;
    let inFlightHandshakes = 0;
    let rampTimer = null;

    // A single generator can spend most of its time decoding exactly the same
    // broadcast thousands of times. Keep the original path as the default.
    // Compare full strings, never share receipts, and still check each frame
    // against each independent socket's cursor, window and cell buffer.
    const decoded = new Map();
    const decode = data => {
      const text = data.toString('utf8');
      if (!cfg.reuseJson || text.length > 16384) return JSON.parse(text);
      const cached = decoded.get(text);
      if (cached) return cached;
      const msg = JSON.parse(text);
      if (msg.type === 'batch' && Array.isArray(msg.acks) && !msg.acks.length) {
        if (decoded.size >= 64) decoded.clear();
        decoded.set(text, msg);
      }
      return msg;
    };
    const launchClient = (idx) => {
      const client = clients[idx];
      const url = buildWindowUrl(cfg.parsedUrl, client.start, client.end);
      inFlightHandshakes++;
      let handshakeDone = false;
      const finishHandshake = () => {
        if (!handshakeDone) {
          handshakeDone = true;
          inFlightHandshakes--;
          pumpConnects();
        }
      };

      const ws = new WebSocket(url, {
        perMessageDeflate: false,
        handshakeTimeout: cfg.connectTimeoutMs,
      });
      sockets[idx] = ws;

      ws.on('open', () => {
        client.open = true;
        openCount++;
        if (openCount > maxOpenDuringLoad) maxOpenDuringLoad = openCount;
        finishHandshake();
      });

      ws.on('message', (data, isBinary) => {
        framesReceived++;
        if (isBinary) {
          protocolErrors.push({ clientId: client.id, kind: 'binary_frame', phase });
          return;
        }
        let msg;
        try {
          msg = decode(data);
        } catch {
          protocolErrors.push({ clientId: client.id, kind: 'invalid_json', phase });
          return;
        }

        if (msg.type === 'snapshot') {
          if (
            !Number.isInteger(msg.seq) ||
            msg.seq < 0 ||
            !Number.isInteger(msg.count) ||
            msg.count < 0 ||
            msg.count > BOARD_SIZE ||
            msg.start !== client.start ||
            msg.end !== client.end ||
            !Array.isArray(msg.edits)
          ) {
            protocolErrors.push({
              clientId: client.id,
              kind: 'invalid_snapshot',
              phase,
              seq: msg.seq,
              count: msg.count,
              start: msg.start,
              end: msg.end,
              expectedStart: client.start,
              expectedEnd: client.end,
            });
            return;
          }

          client.cells.fill(0);
          for (let i = 0; i < msg.edits.length; i++) {
            const pair = msg.edits[i];
            if (!Array.isArray(pair) || pair.length !== 2) {
              protocolErrors.push({ clientId: client.id, kind: 'invalid_snapshot_edit', phase });
              continue;
            }
            const id = pair[0];
            const ink = pair[1];
            if (!Number.isInteger(id) || id < client.start || id >= client.end) {
              outOfWindowEdits.push({
                clientId: client.id,
                frame: 'snapshot',
                id,
                ink,
                start: client.start,
                end: client.end,
              });
              continue;
            }
            if (!Number.isInteger(ink) || ink < 0 || ink > 5) {
              protocolErrors.push({ clientId: client.id, kind: 'invalid_snapshot_ink', id, ink });
              continue;
            }
            client.cells[id - client.start] = ink;
          }

          const oldSeq = client.lastSeq;
          client.lastSeq = msg.seq;
          client.lastCount = msg.count;
          updateSeqTracking(client, oldSeq, msg.seq);

          if (!client.ready) {
            client.ready = true;
            readyCount++;
            markReadyIfDone();
          }
        } else if (msg.type === 'batch') {
          batchesReceived++;
          if (!client.ready) {
            protocolErrors.push({ clientId: client.id, kind: 'batch_before_snapshot', phase });
            return;
          }
          if (
            !Number.isInteger(msg.from) ||
            !Number.isInteger(msg.seq) ||
            !Number.isInteger(msg.count) ||
            msg.count < 0 ||
            msg.count > BOARD_SIZE ||
            !Array.isArray(msg.edits)
          ) {
            protocolErrors.push({
              clientId: client.id,
              kind: 'invalid_batch',
              phase,
              from: msg.from,
              seq: msg.seq,
              count: msg.count,
            });
            return;
          }

          if (msg.from !== client.lastSeq || msg.seq < msg.from) {
            sequenceGaps.push({
              clientId: client.id,
              expectedFrom: client.lastSeq,
              actualFrom: msg.from,
              seq: msg.seq,
              phase,
            });
          }

          const oldSeq = client.lastSeq;
          client.lastSeq = msg.seq;
          client.lastCount = msg.count;
          updateSeqTracking(client, oldSeq, msg.seq);

          for (let i = 0; i < msg.edits.length; i++) {
            const pair = msg.edits[i];
            if (!Array.isArray(pair) || pair.length !== 2) {
              protocolErrors.push({ clientId: client.id, kind: 'invalid_batch_edit', phase });
              continue;
            }
            const id = pair[0];
            const ink = pair[1];
            if (!Number.isInteger(id) || id < client.start || id >= client.end) {
              outOfWindowEdits.push({
                clientId: client.id,
                frame: 'batch',
                seq: msg.seq,
                id,
                ink,
                start: client.start,
                end: client.end,
              });
              continue;
            }
            if (!Number.isInteger(ink) || ink < 0 || ink > 5) {
              protocolErrors.push({ clientId: client.id, kind: 'invalid_batch_ink', seq: msg.seq, id, ink });
              continue;
            }
            client.cells[id - client.start] = ink;
            editsApplied++;
          }

          if (msg.acks !== undefined) {
            if (!Array.isArray(msg.acks)) {
              protocolErrors.push({ clientId: client.id, kind: 'invalid_batch_acks', seq: msg.seq });
            } else if (msg.acks.length > 0) {
              for (let i = 0; i < msg.acks.length; i++) {
                const tok = msg.acks[i];
                const entry = client.pending?.get(tok);
                if (entry !== undefined) {
                  handleAck(client, tok, entry, msg.seq);
                } else {
                  protocolErrors.push({ clientId: client.id, kind: 'unexpected_ack', seq: msg.seq });
                }
              }
            }
          }

          if (phase === 'settle' && onSettleActivity) {
            onSettleActivity();
          }
        } else {
          protocolErrors.push({ clientId: client.id, kind: 'unknown_frame_type', type: msg.type, phase });
        }
      });

      ws.on('error', (err) => {
        if (!client.open) {
          client.hadConnectError = true;
          connectErrors.push({
            clientId: client.id,
            code: err.code || null,
            message: err.message,
          });
          finishHandshake();
          triggerRampAbort();
        } else if (!shuttingDown && phase !== 'closing' && phase !== 'verify' && phase !== 'done') {
          unexpectedDisconnects.push({
            clientId: client.id,
            event: 'error',
            phase,
            code: err.code || null,
            message: err.message,
          });
        }
      });

      ws.on('close', (code, reason) => {
        const wasOpen = client.open;
        if (client.open) {
          client.open = false;
          openCount--;
          if (phase === 'load' || phase === 'ack-wait' || phase === 'settle') {
            if (openCount < minOpenDuringLoad) minOpenDuringLoad = openCount;
          }
          if (client.lastSeq === highestSeq && highestSeq >= 0) {
            clientsAtHighestSeq = Math.max(0, clientsAtHighestSeq - 1);
          }
        } else {
          finishHandshake();
        }

        if (!shuttingDown && phase !== 'closing' && phase !== 'verify' && phase !== 'done') {
          const reasonText = reason ? reason.toString('utf8') : '';
          if (wasOpen) {
            unexpectedDisconnects.push({
              clientId: client.id,
              event: 'close',
              phase,
              wasReady: client.ready,
              code,
              reason: reasonText,
            });
          } else if (!client.hadConnectError) {
            connectErrors.push({
              clientId: client.id,
              code,
              message: `Closed before open: ${reasonText || 'no reason'}`,
            });
          }
          if (phase === 'ramp') {
            triggerRampAbort();
          }
        }
      });
    };

    function pumpConnects() {
      if (rampAborted || shuttingDown || phase !== 'ramp') return;
      const elapsed = performance.now() - tRampStart;
      const target =
        cfg.rampMs <= 0
          ? cfg.clients
          : Math.min(cfg.clients, Math.floor((elapsed / cfg.rampMs) * cfg.clients) + 1);
      while (launched < target && inFlightHandshakes < cfg.maxConnecting && !rampAborted) {
        launchClient(launched++);
      }
    }

    const allReadyPromise = new Promise((resolve) => {
      onAllReadyResolve = resolve;
    });
    const rampAbortPromise = new Promise((resolve) => {
      onRampAbortResolve = resolve;
    });

    pumpConnects();
    rampTimer = setInterval(pumpConnects, 10);

    const totalReadyBudgetMs = cfg.rampMs + cfg.readyTimeoutMs;
    const rampOutcome = await raceWithTimeout(
      [
        allReadyPromise.then(() => 'ready'),
        rampAbortPromise.then(async () => {
          await delay(200);
          return 'aborted';
        }),
      ],
      totalReadyBudgetMs,
      'timeout'
    );

    clearInterval(rampTimer);
    rampTimer = null;
    const rampDurationMs = performance.now() - tRampStart;

    const readyBeforeStart = readyCount;
    openAtStart = openCount;

    if (rampOutcome !== 'ready' || openCount !== cfg.clients || readyCount !== cfg.clients) {
      phase = 'closing';
      shuttingDown = true;
      await closeSocketsGracefully(sockets, 3000);
      const emfileHit = connectErrors.samples.some((e) => e.code === 'EMFILE' || e.code === 'ENFILE');
      return buildFinalReport({
        cfg,
        startedAtMs: tStart,
        rampDurationMs,
        loadDurationMs: 0,
        verifyDurationMs: 0,
        rampOutcome,
        emfileHint: emfileHit ? 'Hit file descriptor limit (EMFILE/ENFILE). Raise ulimit -n above 2x client count.' : null,
        openAtStart,
        minOpenDuringLoad: openAtStart,
        maxOpenDuringLoad,
        openAtEndOfLoad: openAtStart,
        openAtEndOfSettle: openAtStart,
        readyBeforeStart,
        uniqueWindowsCount: uniqueWindows.length,
        writesSubmitted,
        targetWrites: 0,
        totalEditsSubmitted,
        clearEditsSubmitted,
        acksDelivered,
        missingAcks: totalInFlight,
        missingAckSamples: [],
        uniqueWritersSubmitted,
        uniqueWritersAcked,
        backpressureDrops,
        sendErrors,
        framesReceived,
        batchesReceived,
        editsApplied,
        highestSeq,
        latency: latency.summary(),
        connectErrors,
        unexpectedDisconnects,
        sequenceGaps,
        outOfWindowEdits,
        protocolErrors,
        initialSnapshotDrifts,
        verification: null,
      });
    }

    // 3. Establish deterministic baseline from all clients' initial snapshots before starting writes.
    const initialSeq = clients[0].lastSeq;
    const initialCount = clients[0].lastCount;
    expectedCount = initialCount;
    if (initialCount === 0) {
      expectedInk.fill(0);
    }

    const windowSeen = new Uint8Array(uniqueWindows.length);
    for (let i = 0; i < cfg.clients; i++) {
      const c = clients[i];
      if (c.lastSeq !== initialSeq || c.lastCount !== initialCount) {
        initialSnapshotDrifts.push({
          clientId: c.id,
          expectedSeq: initialSeq,
          actualSeq: c.lastSeq,
          expectedCount: initialCount,
          actualCount: c.lastCount,
        });
      }
      if (windowSeen[c.windowIdx] === 0) {
        windowSeen[c.windowIdx] = 1;
        for (let off = 0; off < c.span; off++) {
          expectedInk[c.start + off] = c.cells[off];
        }
      }
    }

    // 4. Select writers & build O(1) single-timer write schedule.
    const writerIds = new Int32Array(cfg.writers);
    if (cfg.mode === 'all-writers') {
      for (let i = 0; i < cfg.clients; i++) writerIds[i] = i;
      // Deterministic Fisher-Yates shuffle so writers stagger uniformly across windows.
      for (let i = writerIds.length - 1; i > 0; i--) {
        const j = Math.floor(rng() * (i + 1));
        const tmp = writerIds[i];
        writerIds[i] = writerIds[j];
        writerIds[j] = tmp;
      }
    } else if (cfg.writers > 0) {
      // Spread writers evenly across client indices so distributed mode touches broad windows.
      for (let k = 0; k < cfg.writers; k++) {
        writerIds[k] = Math.floor((k * cfg.clients) / cfg.writers);
      }
    }

    for (let k = 0; k < writerIds.length; k++) {
      clients[writerIds[k]].pending = new Map();
    }

    const pickBatchForClient = (client) => {
      const edits = [];
      const used = cfg.editsPerWrite > 1 ? new Set() : null;
      for (let e = 0; e < cfg.editsPerWrite; e++) {
        const wantClear = rng() < cfg.clearRatio;
        let chosenId = -1;
        let chosenInk = 1;

        if (wantClear) {
          // Prefer a non-zero, non-in-flight cell in this client's window so clears test real count decrements.
          const probes = Math.min(client.span, 16);
          for (let p = 0; p < probes; p++) {
            const off = (client.cursor + p) % client.span;
            const cand = client.start + off;
            if (used && used.has(cand)) continue;
            if (inFlightCellCount[cand] === 0 && expectedInk[cand] > 0) {
              chosenId = cand;
              chosenInk = 0;
              client.cursor = (off + 1) % client.span;
              break;
            }
          }
        }

        if (chosenId === -1) {
          const probes = Math.min(client.span, 16);
          for (let p = 0; p < probes; p++) {
            const off = (client.cursor + p) % client.span;
            const cand = client.start + off;
            if (used && used.has(cand)) continue;
            if (inFlightCellCount[cand] === 0) {
              chosenId = cand;
              client.cursor = (off + 1) % client.span;
              break;
            }
          }
          if (chosenId === -1) {
            // Fallback when all probed cells are currently in-flight.
            for (let p = 0; p < client.span; p++) {
              const off = (client.cursor + p) % client.span;
              const cand = client.start + off;
              if (used && used.has(cand)) continue;
              chosenId = cand;
              client.cursor = (off + 1) % client.span;
              break;
            }
          }
          if (wantClear) {
            chosenInk = 0;
          } else {
            const cur = expectedInk[chosenId];
            let ink = 1 + Math.floor(rng() * 5);
            if (cur >= 1 && cur <= 5 && ink === cur) {
              ink = (ink % 5) + 1;
            }
            chosenInk = ink;
          }
        }

        if (used) used.add(chosenId);
        edits.push([chosenId, chosenInk]);
      }
      return edits;
    };

    const submitWrite = (client) => {
      const ws = sockets[client.id];
      if (!ws || ws.readyState !== WebSocket.OPEN) {
        sendErrors++;
        return;
      }
      if (client.pending.size >= cfg.maxInFlight || ws.bufferedAmount > MAX_BUFFERED_BYTES) {
        backpressureDrops++;
        return;
      }

      const edits = pickBatchForClient(client);
      const tokenSeq = ++client.nextTokenSeq;
      // 16..80 char alphanumeric/underscore/dash unique token.
      const token = `lt_${cfg.runId}_c${String(client.id).padStart(4, '0')}_n${String(tokenSeq).padStart(6, '0')}`;
      const payload = JSON.stringify({ token, edits });

      for (let i = 0; i < edits.length; i++) {
        const id = edits[i][0];
        if (edits[i][1] === 0) clearEditsSubmitted++;
        if (inFlightCellCount[id] > 0) {
          if (expectedInk[id] !== -1) {
            expectedInk[id] = -1;
            ambiguousCellCount++;
          }
        }
        inFlightCellCount[id]++;
      }

      const sentAtNs = process.hrtime.bigint();
      client.pending.set(token, { sentAtNs, edits });
      totalInFlight++;
      writesSubmitted++;
      totalEditsSubmitted += edits.length;
      if (client.submittedWrites === 0) {
        uniqueWritersSubmitted++;
      }
      client.submittedWrites++;

      try {
        ws.send(payload);
      } catch {
        // Roll back in-flight state if synchronous send fails.
        client.pending.delete(token);
        totalInFlight--;
        for (let i = 0; i < edits.length; i++) {
          inFlightCellCount[edits[i][0]]--;
        }
        sendErrors++;
      }
    };

    // 5. Execute active load phase (single timer, O(1) amortized scheduling).
    phase = 'load';
    minOpenDuringLoad = openCount;
    const tLoadStart = performance.now();
    let targetWrites = 0;

    if (cfg.writers > 0) {
      await new Promise((resolve) => {
        if (cfg.mode === 'all-writers') {
          const totalScheduled = writerIds.length * cfg.writesPerWriter;
          targetWrites = totalScheduled;
          let cursor = 0;
          const tick = () => {
            const elapsed = performance.now() - tLoadStart;
            while (cursor < totalScheduled) {
              const dueMs = totalScheduled === 1 ? 0 : (cursor * cfg.durationMs) / totalScheduled;
              if (dueMs > elapsed) break;
              const writerIdx = writerIds[cursor % writerIds.length];
              submitWrite(clients[writerIdx]);
              cursor++;
            }
            if (cursor >= totalScheduled || elapsed >= cfg.durationMs + 50) {
              // Flush any final scheduled item at duration boundary.
              while (cursor < totalScheduled) {
                const writerIdx = writerIds[cursor % writerIds.length];
                submitWrite(clients[writerIdx]);
                cursor++;
              }
              clearInterval(timer);
              resolve();
            }
          };
          const timer = setInterval(tick, 10);
          tick();
        } else {
          // Standard periodic mode: all writers share intervalMs, so next-due remains in circular FIFO order!
          const count = writerIds.length;
          const nextDue = new Float64Array(count);
          for (let k = 0; k < count; k++) {
            nextDue[k] = (k * cfg.intervalMs) / count;
          }
          let head = 0;
          const tick = () => {
            const elapsed = performance.now() - tLoadStart;
            const cutoff = Math.min(elapsed, cfg.durationMs);
            let safety = 0;
            while (nextDue[head] <= cutoff && nextDue[head] < cfg.durationMs && safety < count * 4) {
              submitWrite(clients[writerIds[head]]);
              targetWrites++;
              nextDue[head] += cfg.intervalMs;
              head = (head + 1) % count;
              safety++;
            }
            if (elapsed >= cfg.durationMs) {
              clearInterval(timer);
              resolve();
            }
          };
          const timer = setInterval(tick, 10);
          tick();
        }
      });
    } else {
      await delay(cfg.durationMs);
    }

    openAtEndOfLoad = openCount;
    const loadDurationMs = performance.now() - tLoadStart;

    // 6. Event-driven wait for all in-flight acks (no polling).
    phase = 'ack-wait';
    if (totalInFlight > 0) {
      await raceWithTimeout(
        [
          new Promise((resolve) => {
            onAllAcksResolve = resolve;
          }),
        ],
        cfg.ackTimeoutMs,
        'timeout'
      );
      onAllAcksResolve = null;
    }

    const missingAcks = totalInFlight;
    const missingAckSamples = [];
    if (missingAcks > 0) {
      const nowNs = process.hrtime.bigint();
      for (let k = 0; k < writerIds.length && missingAckSamples.length < MAX_ERROR_SAMPLES; k++) {
        const c = clients[writerIds[k]];
        if (!c.pending || c.pending.size === 0) continue;
        for (const [tok, entry] of c.pending) {
          if (missingAckSamples.length >= MAX_ERROR_SAMPLES) break;
          missingAckSamples.push({
            clientId: c.id,
            token: tok,
            ageMs: Math.round(Number(nowNs - entry.sentAtNs) / 1e6),
            edits: entry.edits,
          });
        }
      }
    }

    // 7. Event-driven settle / quiescence wait while all 5000 sockets remain simultaneously open.
    phase = 'settle';
    await new Promise((resolve) => {
      let quietTimer = null;
      let settled = false;
      const done = () => {
        if (settled) return;
        settled = true;
        onSettleActivity = null;
        if (quietTimer) clearTimeout(quietTimer);
        clearTimeout(hardTimer);
        resolve();
      };

      const checkAllWindowSynced = () => {
        for (let i = 0; i < cfg.clients; i++) {
          const c = clients[i];
          if (!c.open) continue;
          if (c.lastSeq < windowMaxAckSeq[c.windowIdx]) return false;
        }
        return true;
      };

      const scheduleQuiet = () => {
        if (quietTimer) clearTimeout(quietTimer);
        const allAtHighest = clientsAtHighestSeq === openCount;
        // Fast quiet window once all clients share highestSeq; slightly longer quiet check
        // if a server elides no-op batches for untouched windows.
        const waitMs = allAtHighest ? cfg.settleMs : Math.max(cfg.settleMs, 1000);
        quietTimer = setTimeout(() => {
          if (clientsAtHighestSeq === openCount || checkAllWindowSynced()) {
            done();
          }
        }, waitMs);
      };

      onSettleActivity = scheduleQuiet;
      const hardTimer = setTimeout(done, cfg.settleTimeoutMs);
      scheduleQuiet();
    });

    openAtEndOfSettle = openCount;

    // 8. Gracefully close live sockets before opening fresh verifier connections
    //    (keeps simultaneous server socket count strictly <= --clients).
    phase = 'closing';
    await closeSocketsGracefully(sockets, 5000);

    // 9. Fresh authoritative snapshot verification + deterministic expected state comparison.
    phase = 'verify';
    const tVerifyStart = performance.now();
    const verifierSpans = buildVerifierSpans(cfg, uniqueWindows);
    const verifyRes = await runFreshVerifier(cfg, verifierSpans);

    const liveCountMismatches = makeBoundedCollector();
    const laggingWindowClients = makeBoundedCollector();
    const liveVsSnapshotMismatches = makeBoundedCollector();
    const deterministicStateMismatches = makeBoundedCollector();

    for (let i = 0; i < cfg.clients; i++) {
      const c = clients[i];
      if (verifyRes.verifyCount !== null && c.lastCount !== verifyRes.verifyCount) {
        liveCountMismatches.push({
          clientId: c.id,
          lastSeq: c.lastSeq,
          clientCount: c.lastCount,
          verifyCount: verifyRes.verifyCount,
        });
      }
      const reqSeq = windowMaxAckSeq[c.windowIdx];
      if (reqSeq >= 0 && c.lastSeq < reqSeq) {
        laggingWindowClients.push({
          clientId: c.id,
          windowIdx: c.windowIdx,
          clientSeq: c.lastSeq,
          requiredSeq: reqSeq,
        });
      }
      for (let off = 0; off < c.span; off++) {
        const actual = c.cells[off];
        const auth = verifyRes.authoritativeBoard[c.start + off];
        if (actual !== auth) {
          liveVsSnapshotMismatches.push({
            clientId: c.id,
            cellId: c.start + off,
            clientInk: actual,
            snapshotInk: auth,
          });
        }
      }
    }

    for (let s = 0; s < verifierSpans.length; s++) {
      const span = verifierSpans[s];
      for (let id = span.start; id < span.end; id++) {
        const exp = expectedInk[id];
        if (exp >= 0 && verifyRes.authoritativeBoard[id] !== exp) {
          deterministicStateMismatches.push({
            cellId: id,
            expectedInk: exp,
            snapshotInk: verifyRes.authoritativeBoard[id],
          });
        }
      }
    }

    const verifyDurationMs = performance.now() - tVerifyStart;
    phase = 'done';

    return buildFinalReport({
      cfg,
      startedAtMs: tStart,
      rampDurationMs,
      loadDurationMs,
      verifyDurationMs,
      rampOutcome,
      emfileHint: null,
      openAtStart,
      minOpenDuringLoad,
      maxOpenDuringLoad,
      openAtEndOfLoad,
      openAtEndOfSettle,
      readyBeforeStart,
      uniqueWindowsCount: uniqueWindows.length,
      writesSubmitted,
      targetWrites,
      totalEditsSubmitted,
      clearEditsSubmitted,
      acksDelivered,
      missingAcks,
      missingAckSamples,
      uniqueWritersSubmitted,
      uniqueWritersAcked,
      backpressureDrops,
      sendErrors,
      framesReceived,
      batchesReceived,
      editsApplied,
      highestSeq,
      latency: latency.summary(),
      connectErrors,
      unexpectedDisconnects,
      sequenceGaps,
      outOfWindowEdits,
      protocolErrors,
      initialSnapshotDrifts,
      verification: {
        scope: cfg.verifyScope,
        spansChecked: verifyRes.snapshotsVerified,
        expectedSpans: verifyRes.expectedSpans,
        verifySeq: verifyRes.verifySeq,
        verifyCount: verifyRes.verifyCount,
        verifierSeqDrift: verifyRes.verifierSeqDrift,
        verifierNonZeroSum: verifyRes.verifierNonZeroSum,
        verifierErrors: verifyRes.verifierErrors,
        expectedCount: ambiguousCellCount === 0 ? expectedCount : null,
        ambiguousCellCount,
        liveCountMismatches,
        laggingWindowClients,
        liveVsSnapshotMismatches,
        deterministicStateMismatches,
      },
    });
  } finally {
    process.off('SIGINT', onSignal);
    process.off('SIGTERM', onSignal);
  }
}

function buildFinalReport(data) {
  const { cfg, verification } = data;
  const checks = [];
  const addCheck = (name, ok, detail) => checks.push({ name, ok: Boolean(ok), detail });

  addCheck(
    'all_ready_before_start',
    data.rampOutcome === 'ready' &&
      data.readyBeforeStart === cfg.clients &&
      data.connectErrors.count === 0,
    `ready=${data.readyBeforeStart}/${cfg.clients}, outcome=${data.rampOutcome}, connectErrors=${data.connectErrors.count}`
  );

  addCheck(
    'simultaneous_sockets',
    data.openAtStart === cfg.clients &&
      data.minOpenDuringLoad === cfg.clients &&
      data.openAtEndOfSettle === cfg.clients,
    `start=${data.openAtStart}, minDuringLoad=${data.minOpenDuringLoad}, endOfSettle=${data.openAtEndOfSettle}, target=${cfg.clients}`
  );

  addCheck(
    'zero_disconnects',
    data.unexpectedDisconnects.count === 0,
    `unexpectedDisconnects=${data.unexpectedDisconnects.count}`
  );

  const expectedUniqueWriters = cfg.mode === 'all-writers' ? cfg.clients : cfg.writers;
  addCheck(
    'all_writes_submitted',
    data.writesSubmitted === data.targetWrites &&
      data.backpressureDrops === 0 &&
      data.sendErrors === 0 &&
      (cfg.mode !== 'all-writers' || data.uniqueWritersSubmitted === expectedUniqueWriters),
    `submitted=${data.writesSubmitted}/${data.targetWrites}, uniqueWriters=${data.uniqueWritersSubmitted}/${expectedUniqueWriters}, backpressureDrops=${data.backpressureDrops}, sendErrors=${data.sendErrors}`
  );

  addCheck(
    'all_acks_delivered',
    data.acksDelivered === data.writesSubmitted &&
      data.missingAcks === 0 &&
      (cfg.mode !== 'all-writers' || data.uniqueWritersAcked === expectedUniqueWriters),
    `acked=${data.acksDelivered}/${data.writesSubmitted}, missing=${data.missingAcks}, uniqueWritersAcked=${data.uniqueWritersAcked}/${expectedUniqueWriters}`
  );

  addCheck(
    'zero_sequence_gaps',
    data.sequenceGaps.count === 0,
    `gaps=${data.sequenceGaps.count}`
  );

  addCheck(
    'zero_out_of_window_edits',
    data.outOfWindowEdits.count === 0,
    `outOfWindowEdits=${data.outOfWindowEdits.count}`
  );

  addCheck(
    'zero_protocol_errors',
    data.protocolErrors.count === 0,
    `protocolErrors=${data.protocolErrors.count}`
  );

  if (verification) {
    addCheck(
      'fresh_snapshot_fetch',
      verification.spansChecked === verification.expectedSpans &&
        verification.verifierErrors.count === 0 &&
        verification.verifierSeqDrift === 0 &&
        verification.verifySeq !== null,
      `spans=${verification.spansChecked}/${verification.expectedSpans}, verifySeq=${verification.verifySeq}, seqDrift=${verification.verifierSeqDrift}, errors=${verification.verifierErrors.count}`
    );

    addCheck(
      'seq_and_global_count_convergence',
      verification.verifySeq === data.highestSeq &&
        verification.liveCountMismatches.count === 0 &&
        (verification.scope !== 'full' || verification.verifierNonZeroSum === verification.verifyCount),
      `highestSeq=${data.highestSeq}, verifySeq=${verification.verifySeq}, verifyCount=${verification.verifyCount}, fullBoardNonZero=${verification.scope === 'full' ? verification.verifierNonZeroSum : 'n/a'}, liveCountMismatches=${verification.liveCountMismatches.count}`
    );

    addCheck(
      'live_vs_snapshot_consistency',
      verification.liveVsSnapshotMismatches.count === 0 &&
        verification.laggingWindowClients.count === 0,
      `cellMismatches=${verification.liveVsSnapshotMismatches.count}, laggingWindowClients=${verification.laggingWindowClients.count}`
    );

    const detCountOk =
      verification.ambiguousCellCount > 0 || verification.verifyCount === verification.expectedCount;
    addCheck(
      'deterministic_final_state',
      verification.deterministicStateMismatches.count === 0 && detCountOk,
      `cellMismatches=${verification.deterministicStateMismatches.count}, expectedCount=${verification.expectedCount}, verifyCount=${verification.verifyCount}, ambiguousCells=${verification.ambiguousCellCount}`
    );
  } else {
    addCheck('post_load_verification', false, 'Skipped because ramp did not complete cleanly');
  }

  const passed = checks.every((c) => c.ok);
  const totalDurationMs = Math.round(performance.now() - data.startedAtMs);

  return {
    passed,
    config: {
      url: cfg.url,
      mode: cfg.mode,
      clients: cfg.clients,
      writers: cfg.writers,
      windows: cfg.windows,
      windowSize: cfg.windowSize,
      hotStart: cfg.windows === 'hot' ? cfg.hotStart : null,
      uniqueWindows: data.uniqueWindowsCount,
      reuseJson: Boolean(cfg.reuseJson),
      maxInFlight: cfg.maxInFlight,
      rampMs: cfg.rampMs,
      maxConnecting: cfg.maxConnecting,
      durationMs: cfg.durationMs,
      intervalMs: cfg.mode === 'standard' ? cfg.intervalMs : null,
      writesPerWriter: cfg.mode === 'all-writers' ? cfg.writesPerWriter : null,
      editsPerWrite: cfg.editsPerWrite,
      clearRatio: cfg.clearRatio,
      verifyScope: cfg.verifyScope,
      seed: cfg.seed,
      runId: cfg.runId,
    },
    timingMs: {
      ramp: Math.round(data.rampDurationMs),
      load: Math.round(data.loadDurationMs),
      verify: Math.round(data.verifyDurationMs),
      total: totalDurationMs,
    },
    metrics: {
      openAtStart: data.openAtStart,
      minOpenDuringLoad: data.minOpenDuringLoad,
      maxOpenDuringLoad: data.maxOpenDuringLoad,
      openAtEndOfLoad: data.openAtEndOfLoad,
      openAtEndOfSettle: data.openAtEndOfSettle,
      readyBeforeStart: data.readyBeforeStart,
      writesSubmitted: data.writesSubmitted,
      targetWrites: data.targetWrites,
      totalEditsSubmitted: data.totalEditsSubmitted,
      clearEditsSubmitted: data.clearEditsSubmitted,
      acksDelivered: data.acksDelivered,
      missingAcks: data.missingAcks,
      uniqueWritersSubmitted: data.uniqueWritersSubmitted,
      uniqueWritersAcked: data.uniqueWritersAcked,
      backpressureDrops: data.backpressureDrops,
      sendErrors: data.sendErrors,
      framesReceived: data.framesReceived,
      batchesReceived: data.batchesReceived,
      editsApplied: data.editsApplied,
      highestSeq: data.highestSeq,
      ackLatency: data.latency,
    },
    checks,
    diagnostics: {
      emfileHint: data.emfileHint,
      connectErrors: data.connectErrors.samples,
      unexpectedDisconnects: data.unexpectedDisconnects.samples,
      sequenceGaps: data.sequenceGaps.samples,
      outOfWindowEdits: data.outOfWindowEdits.samples,
      protocolErrors: data.protocolErrors.samples,
      initialSnapshotDrifts: data.initialSnapshotDrifts.samples,
      missingAckSamples: data.missingAckSamples,
      verifierErrors: verification ? verification.verifierErrors.samples : [],
      liveCountMismatches: verification ? verification.liveCountMismatches.samples : [],
      laggingWindowClients: verification ? verification.laggingWindowClients.samples : [],
      liveVsSnapshotMismatches: verification ? verification.liveVsSnapshotMismatches.samples : [],
      deterministicStateMismatches: verification ? verification.deterministicStateMismatches.samples : [],
    },
  };
}

function printHumanReport(report) {
  const c = report.config;
  const m = report.metrics;
  const lat = m.ackLatency;

  console.log('');
  console.log(`=== Million Tickbox v2 Load Test: ${report.passed ? 'PASS' : 'FAIL'} ===`);
  console.log(
    `Config: url=${c.url} mode=${c.mode} clients=${c.clients} writers=${c.writers} windows=${c.windows}(size=${c.windowSize}, unique=${c.uniqueWindows}) duration=${c.durationMs}ms ramp=${c.rampMs}ms seed=${c.seed} runId=${c.runId}`
  );
  console.log(
    `Timing: ramp=${report.timingMs.ramp}ms load=${report.timingMs.load}ms verify=${report.timingMs.verify}ms total=${report.timingMs.total}ms`
  );
  console.log(
    `Traffic: writes=${m.writesSubmitted}/${m.targetWrites} acks=${m.acksDelivered} editsSent=${m.totalEditsSubmitted} (clears=${m.clearEditsSubmitted}) framesIn=${m.framesReceived} batchesIn=${m.batchesReceived} editsApplied=${m.editsApplied} finalSeq=${m.highestSeq}`
  );
  if (lat.count > 0) {
    console.log(
      `Ack Latency (n=${lat.count}): min=${lat.minMs}ms avg=${lat.avgMs}ms p50=${lat.p50Ms}ms p95=${lat.p95Ms}ms p99=${lat.p99Ms}ms max=${lat.maxMs}ms`
    );
  } else {
    console.log('Ack Latency: n=0');
  }
  console.log('');
  console.log('Checks:');
  for (const check of report.checks) {
    console.log(`  [${check.ok ? 'PASS' : 'FAIL'}] ${check.name}: ${check.detail}`);
  }

  if (!report.passed) {
    console.log('');
    console.log('Failure Diagnostics (bounded samples):');
    if (report.diagnostics.emfileHint) {
      console.log(`  hint: ${report.diagnostics.emfileHint}`);
    }
    for (const [k, v] of Object.entries(report.diagnostics)) {
      if (k === 'emfileHint') continue;
      if (Array.isArray(v) && v.length > 0) {
        console.log(`  ${k} (${v.length} sample${v.length === 1 ? '' : 's'}): ${JSON.stringify(v.slice(0, 5))}`);
      }
    }
  }
  console.log('');
}

async function main() {
  let cfg;
  try {
    cfg = parseArgs(process.argv.slice(2));
  } catch (err) {
    console.error(`Argument error: ${err.message}`);
    console.error('Run with --help for usage.');
    process.exitCode = 2;
    return;
  }

  if (cfg.help) {
    printHelp();
    return;
  }

  if (!cfg.json) {
    console.log(
      `Starting load test: url=${cfg.url} mode=${cfg.mode} clients=${cfg.clients} writers=${cfg.writers} windows=${cfg.windows}(size=${cfg.windowSize}) duration=${cfg.durationMs}ms ramp=${cfg.rampMs}ms seed=${cfg.seed} runId=${cfg.runId}`
    );
  }

  const report = await runLoadTest(cfg);
  if (cfg.json) {
    console.log(JSON.stringify(report, null, 2));
  } else {
    printHumanReport(report);
  }
  if (!report.passed) {
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error('Fatal error:', err);
  process.exitCode = 1;
});
