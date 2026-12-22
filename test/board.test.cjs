const test = require('node:test');
const assert = require('node:assert/strict');
const { createServer } = require('node:http');
const { once, on } = require('node:events');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const WebSocket = require('ws');
const { setupWebSocketRoute } = require('../dist/websocket');
const { openStore, Board } = require('../dist/board');
const { parseBatch, snapshotFrame } = require('../dist/protocol');

const edit = (id,ink) => ({token:crypto.randomUUID(),edits:[[id,ink]]});

test('reject invalid and oversized edits', () => {
    for (const edits of [[],[[1,-1]],[[1,6]],[[1e6,1]],[[0.2,3]],[[0,1],[0,2]],Array.from({length:129},(_,i)=>[i,1])])
        assert.equal(parseBatch(JSON.stringify({...edit(0,1),edits})),null);
    assert.equal(parseBatch('bad'),null);
});

test('dense binary snapshot encodes both ends and sequence', () => {
    const cells = new Map(Array.from({length:17000},(_,i)=>[i,3]));
    cells.set(999999,5);
    const packed = snapshotFrame('board',78000,cells);
    assert.equal(packed.length,500008);
    assert.equal(new DataView(packed.buffer).getFloat64(0),78000);
    assert.equal(packed[8],0x33);
    assert.equal(packed.at(-1),5);
    const inks = new Uint8Array(1000000);
    for (const [id,ink] of cells) inks[id] = ink;
    assert.deepEqual(snapshotFrame('board',78000,inks),packed);
});

test('a restart preserves receipts and erases without letting retries overwrite newer edits', t => {
    const dir = mkdtempSync(join(tmpdir(),'tick-'));
    t.after(()=>rmSync(dir,{recursive:true}));
    const path = join(dir,'store.sqlite');
    let db = openStore(path);
    const a = new Board(db,'board'), first = edit(10,5);
    a.commit(first);
    a.commit(edit(10,0));
    a.commit(edit(999999,4));
    db.close();
    db = openStore(path);
    const b = new Board(db,'board');
    assert.equal(b.commit(first).type,'ack');
    assert.deepEqual(JSON.parse(b.snapshot()),{type:'snapshot',seq:3,edits:[[999999,4]]});
    db.close();
});

async function connectPeers(t) {
    let url = process.env.TEST_LOCAL_WS;
    if (!url) {
        const server = createServer();
        const stop = setupWebSocketRoute(server,':memory:');
        server.listen(0,'127.0.0.1');
        await once(server,'listening');
        t.after(()=>{stop();server.close()});
        url = 'ws://127.0.0.1:'+server.address().port+'/ws';
    }
    assert.equal(new URL(url).hostname,'127.0.0.1');
    async function peer(suffix='') {
        const ws = new WebSocket(url+suffix);
        t.after(()=>ws.terminate());
        const frames = on(ws,'message');
        const next = async()=>JSON.parse((await frames.next()).value[0]);
        const snapshot = await next();
        assert.equal(snapshot.type,'snapshot');
        return {snapshot,next,send:data=>ws.send(JSON.stringify(data)),ws};
    }
    return peer;
}

test('peers share one total order, retries, reconnects and independent background overrides', {timeout:12000}, async t => {
    const peer = await connectPeers(t);
    const [a,b,c] = await Promise.all([peer(),peer(),peer('?room=backdrop')]);
    const start = a.snapshot.seq;
    assert.deepEqual(a.snapshot,b.snapshot);
    const first = edit(0,1);
    a.send(first);
    for(let i=1;i<40;i++) (i%2?a:b).send(edit(0,i%5+1));
    let last;
    for(let i=1;i<=40;i++) {
        last = await a.next();
        assert.equal(last.seq,start+i);
        assert.deepEqual(last,await b.next());
    }
    a.send(first);
    assert.equal((await a.next()).type,'ack');
    const reconnected = await peer();
    assert.equal(reconnected.snapshot.seq,start+40);
    assert.equal(new Map(reconnected.snapshot.edits).get(0),last.edits[0][1]);
    c.send(edit(0,0));
    assert.equal((await c.next()).seq,c.snapshot.seq+1);
    const background = await peer('?room=backdrop');
    assert.equal(new Map(background.snapshot.edits).get(0),0);
    const graceful = once(c.ws,'close');
    c.ws.close(1000,'leaving');
    assert.equal((await graceful)[0],1000);
    const closed = once(b.ws,'close');
    b.send(edit(1000000,3));
    assert.equal((await closed)[0],1008);
});

test('v2 clamps slices, keeps private pipeline receipts and coexists with v1', {timeout:15000}, async t => {
    const peer = await connectPeers(t);
    const [a,b,c,legacy] = await Promise.all([
        peer('?v=2&start=-1&end=999999'),peer('?v=2&start=999999&end=1234567'),
        peer('?room=backdrop&v=2&start=500&end=501'),peer(''),
    ]);
    const {seq,count} = a.snapshot;
    assert.deepEqual([a.snapshot.start,a.snapshot.end],[0,8192]);
    assert.deepEqual([b.snapshot.start,b.snapshot.end],[999999,1000000]);
    const original = new Map(legacy.snapshot.edits);
    const base = count - Number(original.has(8191)) - Number(original.has(999999));
    const x = edit(8191,1), y = edit(8191,0), z = edit(999999,5);
    for (const batch of [x,y,z]) a.send(batch);
    const shared = {type:'batch',from:seq,seq:seq+3,count:base+1};
    assert.deepEqual(await a.next(),{...shared,edits:[[8191,0]],acks:[x.token,y.token,z.token]});
    assert.deepEqual(await b.next(),{...shared,edits:[[999999,5]],acks:[]});
    for (const [i,batch] of [x,y,z].entries())
        assert.deepEqual(await legacy.next(),{type:'delta',seq:seq+i+1,...batch});
    b.send(x);
    assert.deepEqual(await b.next(),{...shared,from:seq+3,edits:[],acks:[x.token]});
    a.send({type:'subscribe',start:999999,end:1000000});
    assert.deepEqual(await a.next(),{type:'snapshot',seq:seq+3,count:base+1,
        start:999999,end:1000000,edits:[[999999,5]]});
    const outside = edit(8191,2);
    legacy.send(outside);
    for (const p of [a,b]) assert.deepEqual(await p.next(),
        {type:'batch',from:seq+3,seq:seq+4,count:base+2,edits:[],acks:[]});
    const clear = edit(500,0);
    c.send(clear);
    assert.deepEqual((await c.next()).edits,[[500,0]]);
    c.send({type:'subscribe',start:500,end:501});
    assert.deepEqual((await c.next()).edits,[[500,0]]);
    const closed = once(c.ws,'close');
    c.send({type:'subscribe',start:0.5,end:2});
    assert.equal((await closed)[0],1008);
});

test('journal aggregates tokens, retains old receipts and replays checkpoint plus tail', t => {
    const dir = mkdtempSync(join(tmpdir(),'tick-'));
    t.after(()=>rmSync(dir,{recursive:true}));
    const path = join(dir,'recovery.sqlite');
    let db = openStore(path);
    const old = edit(1,1);
    db.prepare('INSERT INTO cells VALUES(?,?,?)').run('board',1,1);
    db.prepare('INSERT INTO receipts VALUES(?,?,?)').run('board',old.token,1);
    const board = new Board(db,'board');
    const first = edit(1,3), last = edit(1,0);
    const publish = board.prepare([old,first,last,first].map(batch=>({...batch,sender:1})));
    assert.equal(board.seq,1);
    assert.equal(db.prepare('SELECT count(*) n FROM journal').get().n,1);
    const {receipts,update} = publish();
    assert.deepEqual(receipts.get(1).map(r=>r.seq),[1,2,3,2]);
    assert.deepEqual(update.edits,[[1,0]]);
    assert.equal(update.count,0);
    board.checkpoint();
    assert.equal(db.prepare('SELECT count(*) n FROM journal').get().n,0);
    assert.equal(db.prepare('SELECT count(*) n FROM receipts').get().n,3);
    const tail = edit(999999,4);
    board.commit(tail);
    const bg = new Board(db,'backdrop');
    bg.commit(edit(2,0));
    bg.checkpoint();
    db.close();
    db = openStore(path);
    t.after(()=>db.close());
    const recovered = new Board(db,'board');
    for (const [i,r] of [old,first,last,tail].entries())
        assert.deepEqual(recovered.commit(r),{type:'ack',seq:i+1,token:r.token});
    assert.deepEqual(JSON.parse(recovered.snapshot()),{type:'snapshot',seq:4,edits:[[999999,4]]});
    assert.deepEqual(JSON.parse(new Board(db,'backdrop').snapshot()).edits,[[2,0]]);
    db.exec('DROP TABLE journal');
    assert.throws(()=>recovered.commit(edit(1,1)));
    assert.equal(recovered.seq,4);
    assert.equal(recovered.count,1);
});

test('worst-case journal row is bounded and auto-checkpoints on the next flush', t => {
    const { MAX_REQUESTS, MAX_EDITS } = require('../dist/realtime');
    const db = openStore(':memory:');
    t.after(()=>db.close());
    const board = new Board(db,'board');
    const perRequest = MAX_EDITS / MAX_REQUESTS;
    const requests = Array.from({length:MAX_REQUESTS},(_,i)=>({
        sender:0, token:String(i).padStart(80,'a'),
        edits:Array.from({length:perRequest},(_,j)=>[999999-i*perRequest-j,5]),
    }));
    board.prepare(requests)();
    const row = db.prepare('SELECT length(tokens)+length(edits) AS bytes FROM journal').get();
    assert.equal(row.bytes,1400834);
    assert.equal(board.count,MAX_EDITS);
    assert.equal(board.commit(requests.at(-1)).seq,MAX_REQUESTS);
    assert.equal(db.prepare('SELECT count(*) n FROM journal').get().n,0);
    assert.equal(db.prepare('SELECT count(*) n FROM receipts').get().n,MAX_REQUESTS);
});
