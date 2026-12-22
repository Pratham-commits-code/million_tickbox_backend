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

test('peers share one total order, retries, reconnects and independent background overrides', {timeout:12000}, async t => {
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
