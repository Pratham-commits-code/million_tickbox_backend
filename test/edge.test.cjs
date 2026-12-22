const test = require('node:test');
const assert = require('node:assert/strict');
const { on, once } = require('node:events');
const { mkdtempSync, rmSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { buildSync } = require('esbuild');
const { Miniflare, convertV4MiniflareOptions } = require('miniflare');
const WebSocket = require('ws');

// These test-only entry points are bundled in memory. The deployed router has
// no fixture, checkpoint, fault injection or shard selection endpoints.
const fixture = `
import { DurableObject } from 'cloudflare:workers';
export class BoardRoom extends DurableObject {
    seed() {
        const sql = this.ctx.storage.sql;
        sql.exec('CREATE TABLE receipts(seq INTEGER PRIMARY KEY, token TEXT UNIQUE NOT NULL)');
        sql.exec('CREATE TABLE pages(id INTEGER PRIMARY KEY, inks BLOB NOT NULL)');
        sql.exec('INSERT INTO receipts VALUES(1,?)','original-receipt-01');
        const page = new Uint8Array(1024);
        page[0] = 3;
        sql.exec('INSERT INTO pages VALUES(0,?)',page);
    }
}
export default {async fetch(req,env) {
    await env.ROOMS.getByName('board').seed();
    return new Response('seeded');
}};
`;

const router = `
import { BoardRoom as Writer, ConnectionShard } from './edge/worker';
export { ConnectionShard };
export class BoardRoom extends Writer {
    checkpoint() { this.board.checkpoint(); }
    async submit(name,batches) {
        const result = await super.submit(name,batches);
        if (batches[0].token === 'delayed-receipt-01')
            await new Promise(resolve => setTimeout(resolve,500));
        return result;
    }
}
export default {async fetch(req,env) {
    const url = new URL(req.url);
    if (url.pathname === '/checkpoint') {
        await env.ROOMS.getByName('board').checkpoint();
        return new Response('ok');
    }
    return env.SHARDS.getByName('board/v2/'+url.searchParams.get('shard')).fetch(req);
}};
`;

test('workerd loads stored pages, replays journal and resyncs before a late ACK', {timeout:30000}, async t => {
    const dir = mkdtempSync(join(tmpdir(),'tick-workerd-'));
    let mf;
    t.after(async () => {
        await mf?.dispose();
        rmSync(dir,{recursive:true,force:true});
    });
    async function boot(source) {
        await mf?.dispose();
        const script = buildSync({
            stdin:{contents:source,resolveDir:process.cwd()},external:['cloudflare:*'],
            format:'esm',bundle:true,write:false,
        }).outputFiles[0].text;
        const durableObjects = {ROOMS:{className:'BoardRoom',useSQLite:true}};
        if (source === router) durableObjects.SHARDS = {className:'ConnectionShard',useSQLite:true};
        mf = new Miniflare({...convertV4MiniflareOptions({modules:true,script,compatibilityDate:'2026-06-01',
            durableObjects}),resourcePersistencePath:dir,cf:false,enableDevRegistry:false,host:'127.0.0.1'});
        return mf.ready;
    }
    async function peer(id) {
        const url = new URL('/ws?v=2&start=0&end=3&shard='+id,await mf.ready);
        url.protocol='ws:';
        const ws = new WebSocket(url);
        const stream = on(ws,'message');
        const next = async()=>JSON.parse((await stream.next()).value[0]);
        const close = async()=>{const done=once(ws,'close');ws.close(1000);await done;};
        const send = (token,id,ink)=>ws.send(JSON.stringify({token,edits:[[id,ink]]}));
        return {snapshot:await next(),next,close,send};
    }
    await boot(fixture);
    assert.equal(await (await mf.dispatchFetch('http://localhost/seed')).text(),'seeded');
    await boot(router);
    const a = await peer(1), b = await peer(2);
    assert.deepEqual(a.snapshot,{type:'snapshot',seq:1,count:1,start:0,end:3,edits:[[0,3]]});
    assert.deepEqual(b.snapshot,a.snapshot);
    const delayed = 'delayed-receipt-01';
    a.send(delayed,0,0);
    assert.deepEqual(await b.next(),{type:'batch',from:1,seq:2,count:0,edits:[[0,0]],acks:[]});
    b.send('second-receipt-02',2,4);
    assert.equal((await b.next()).seq,3);
    assert.deepEqual(await a.next(),{...a.snapshot,seq:3,edits:[[2,4]]});
    assert.deepEqual(await a.next(),{type:'batch',from:3,seq:3,count:1,edits:[],acks:[delayed]});
    await Promise.all([a.close(),b.close()]);
    await boot(router);
    const c = await peer(3);
    assert.deepEqual(c.snapshot,{...a.snapshot,seq:3,edits:[[2,4]]});
    assert.equal(await (await mf.dispatchFetch('http://localhost/checkpoint')).text(),'ok');
    c.send('tail-after-checkpoint',1,5);
    assert.equal((await c.next()).seq,4);
    await c.close();
    await boot(router);
    const d = await peer(4);
    assert.deepEqual(d.snapshot,{...a.snapshot,seq:4,count:2,edits:[[1,5],[2,4]]});
    for (const token of ['original-receipt-01',delayed,'tail-after-checkpoint']) {
        d.send(token,1,0);
        assert.deepEqual(await d.next(),{type:'batch',from:4,seq:4,count:2,edits:[],acks:[token]});
    }
    await d.close();
});
