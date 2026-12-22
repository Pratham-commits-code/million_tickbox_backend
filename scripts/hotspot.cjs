// A burst on a shared 64-cell drawing. Unlike a traffic rate test, every
// client writes once in the same event-loop turn. Run only on fresh local data.
const assert = require('node:assert/strict');
const { setTimeout: sleep } = require('node:timers/promises');
const WebSocket = require('ws');
const port = Number(process.argv[2] || 8798);
const n = Number(process.argv[3] || 5000);
assert(Number.isInteger(port) && port >= 1024 && port <= 65535);
assert(Number.isInteger(n) && n >= 64 && n <= 5000);
const peers = [], delays = [], errors = [];
let last = 0, closed = 0, finished = false, delivered = 0;
const timeout = setTimeout(() => { console.error('Test timeout'); process.exit(1); }, 100000);

function join() {
    const ws = new WebSocket('ws://127.0.0.1:' + port + '/ws?v=2&start=0&end=64',
        { perMessageDeflate:false, handshakeTimeout:15000 });
    const peer = { ws, token:crypto.randomUUID(), seen:0n, seq:-1, count:0, ack:false };
    peers.push(peer);
    return new Promise((resolve,reject) => {
        ws.on('error', err => { errors.push(err.message); reject(err); });
        ws.on('close', () => {
            if (!finished) closed++;
            if (peer.seq < 0) reject(Error('Closed before snapshot'));
        });
        ws.on('message', data => {
            const msg = JSON.parse(data);
            if (msg.type === 'snapshot') {
                assert.equal(msg.seq,0,'Use a fresh disposable database');
                assert.equal(msg.count,0);
                assert.equal(msg.end,64);
                peer.seq = 0;
                resolve();
                return;
            }
            assert.equal(msg.type,'batch');
            assert.equal(msg.from,peer.seq);
            assert(msg.seq >= peer.seq);
            peer.seq = msg.seq;
            peer.count = msg.count;
            for (const [id,ink] of msg.edits) {
                assert(id >= 0 && id < 64);
                assert.equal(ink,1 + id%5);
                peer.seen |= 1n << BigInt(id);
            }
            for (const token of msg.acks) {
                assert.equal(token,peer.token);
                assert(!peer.ack);
                peer.ack = true;
                delays.push(performance.now()-peer.sent);
            }
            if (peer.seq === n) {
                assert.equal(peer.count,64);
                assert.equal(peer.seen,(1n << 64n)-1n);
                delivered++;
                last = performance.now();
            }
        });
    });
}

async function run() {
    for (let i=0;i<n;i+=50) {
        await Promise.all(Array.from({length:Math.min(n-i,50)},join));
        await sleep(40);
    }
    const ready = peers.filter(p=>p.ws.readyState===1).length;
    assert.equal(ready,n);
    const start = performance.now();
    for (let i=0;i<n;i++) {
        const id=i%64, p=peers[i];
        p.sent=performance.now();
        p.ws.send(JSON.stringify({token:p.token,edits:[[id,1+id%5]]}));
    }
    const sendMs = performance.now()-start;
    while ((delivered<n || delays.length<n) && performance.now()-start<15000 && !closed) await sleep(10);
    delays.sort((a,b)=>a-b);
    const percentile = q=>Math.round(delays[Math.ceil(q*delays.length)-1]);
    console.log(JSON.stringify({ready,sendMs:Math.round(sendMs),closed,errors:errors.length,
        acks:delays.length,delivered,p50:percentile(.5),p95:percentile(.95),p99:percentile(.99),
        allConvergedMs:delivered===n ? Math.round(last-start) : null}));
    assert.equal(closed,0);
    assert.equal(errors.length,0);
    assert.equal(delays.length,n);
    assert.equal(delivered,n);
}

run().catch(error=>{console.error(error);process.exitCode=1;}).finally(()=>{
    finished=true;
    clearTimeout(timeout);
    for (const p of peers) p.ws.terminate();
});
