import { DurableObject } from 'cloudflare:workers';
import { Journal, type JournalRow } from '../src/journal';
import { type Batch, type Room } from '../src/protocol';
import {
    broadcast, FLUSH_MS, initialView, MAX_EDITS, MAX_REQUESTS, Peer, Replica,
    type Receipt, type Submission, type Update,
} from '../src/realtime';

interface Env {
    ROOMS: DurableObjectNamespace<BoardRoom>;
    SHARDS: DurableObjectNamespace<ConnectionShard>;
    ASSETS: Fetcher;
}

export default {
    async fetch(request: Request, env: Env): Promise<Response> {
        const url = new URL(request.url);
        if (url.pathname === '/v1/health') return Response.json({ok:true});
        if (url.pathname !== '/ws') return env.ASSETS.fetch(request);
        const room = url.searchParams.get('room') ?? 'board';
        if (room !== 'board' && room !== 'backdrop') return new Response(null,{status:404});
        if (request.headers.get('Upgrade')?.toLowerCase() !== 'websocket')
            return new Response('WebSocket required',{status:426});
        const version = initialView(url) ? 'v2' : 'v1';
        const shard = Math.floor(Math.random() * 16);
        return env.SHARDS.getByName(`${room}/${version}/${shard}`).fetch(request);
    },
};

function loadBoard(storage: DurableObjectStorage, room: Room) {
    const sql = storage.sql;
    sql.exec('CREATE TABLE IF NOT EXISTS receipts(seq INTEGER PRIMARY KEY, token TEXT UNIQUE NOT NULL)');
    sql.exec('CREATE TABLE IF NOT EXISTS pages(id INTEGER PRIMARY KEY, inks BLOB NOT NULL)');
    sql.exec('CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY, tokens TEXT NOT NULL, edits TEXT NOT NULL)');
    const board = new Journal(room,{
        lookup: tokens => sql.exec<{token:string;seq:number}>(
            'SELECT token,seq FROM receipts WHERE token IN (SELECT value FROM json_each(?))', JSON.stringify(tokens)),
        append: row => sql.exec('INSERT INTO journal VALUES(?,?,?)',row.seq,row.tokens,row.edits),
        checkpoint(state, dirty) {
            storage.transactionSync(() => {
                const pages = new Set<number>();
                for (const id of dirty) pages.add(id >> 10);
                for (const page of pages) {
                    const bytes = new Uint8Array(1024);
                    bytes.set(state.inks.subarray(page * 1024, (page + 1) * 1024));
                    sql.exec('INSERT OR REPLACE INTO pages VALUES(?,?)',page,bytes);
                }
                sql.exec(`INSERT INTO receipts(seq,token)
                    WITH batches AS MATERIALIZED (
                        SELECT seq - json_array_length(tokens) AS base, tokens FROM journal
                    )
                    SELECT b.base + t.key + 1, t.value FROM batches b, json_each(b.tokens) t`);
                sql.exec('DELETE FROM journal');
            });
        },
    });
    board.seq = sql.exec<{n:number}>('SELECT coalesce(max(seq),0) n FROM receipts').one().n;
    for (const row of sql.exec<{id:number;inks:ArrayBuffer}>('SELECT id,inks FROM pages')) {
        const offset = row.id * 1024;
        const bytes = new Uint8Array(row.inks).subarray(0,board.inks.length - offset);
        board.inks.set(bytes, offset);
        for (const ink of bytes) if (ink && ink !== 6) board.count++;
    }
    for (const row of sql.exec<JournalRow & Record<string,SqlStorageValue>>('SELECT * FROM journal ORDER BY seq'))
        board.recover(row);
    return board;
}

interface Packet extends Update { receipts: Receipt[] }
interface RequestGroup {
    shard: string;
    resolve(packet: Packet): void;
    reject(error: Error): void;
}

// The original named object remains the only writer for this room. Shards
// register once, then sleep without an outbound socket, heartbeat or idle timer.
export class BoardRoom extends DurableObject<Env> {
    private readonly board = loadBoard(this.ctx.storage, this.ctx.id.name as Room);
    private readonly listeners = new Map<string, number>();
    private queue: Submission<RequestGroup>[] = [];
    private editCount = 0;
    private flushing = false;

    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx,env);
        const sql = ctx.storage.sql;
        sql.exec('CREATE TABLE IF NOT EXISTS listeners(shard TEXT PRIMARY KEY)');
        for (const {shard} of sql.exec<{shard:string}>('SELECT shard FROM listeners'))
            this.listeners.set(shard,0);
        // Drain pre-migration v1 sockets so they rejoin through the shard router.
        for (const socket of ctx.getWebSockets()) socket.close(1012,'Reconnect for snapshot');
    }

    join(shard: string) {
        if (!this.listeners.has(shard))
            this.ctx.storage.sql.exec('INSERT INTO listeners VALUES(?)',shard);
        this.listeners.set(shard,(this.listeners.get(shard) ?? 0) + 1);
        return this.board.encode();
    }

    submit(shard: string, batches: Batch[]): Promise<Packet> {
        const count = batches.reduce((n,r) => n + r.edits.length,0);
        if (!batches.length || this.queue.length + batches.length > MAX_REQUESTS ||
            this.editCount + count > MAX_EDITS) throw new Error('Room busy, retry');
        return new Promise((resolve,reject) => {
            const sender = {shard,resolve,reject};
            for (const batch of batches) this.queue.push({...batch,sender});
            this.editCount += count;
            this.schedule();
        });
    }

    private schedule() {
        if (this.flushing || !this.queue.length) return;
        this.flushing = true;
        setTimeout(() => this.ctx.waitUntil(this.flush()), FLUSH_MS);
    }

    private async flush() {
        const requests = this.queue;
        this.queue = [];
        this.editCount = 0;
        try {
            const publish = this.board.prepare(requests);
            await this.ctx.storage.sync();
            const {update, receipts} = publish();
            const {deltas, ...compact} = update;
            const payload = (name: string) => name.includes('/v1/') ? update : compact;
            // The submit response doubles as the push to the writing shard.
            const sent = new Set<string>();
            for (const [group, own] of receipts) {
                group.resolve({...payload(group.shard),receipts:own});
                sent.add(group.shard);
            }
            if (update.seq !== update.from) {
                const pushes = [];
                for (const [name, generation] of this.listeners) {
                    if (!sent.has(name)) pushes.push(this.push(name,generation,payload(name)));
                }
                await Promise.all(pushes);
            }
        } catch (error) {
            for (const {sender} of requests) sender.reject(new Error('Room unavailable'));
            console.error('Room flush failed',error);
            this.ctx.abort('Storage failure');
        }
        this.flushing = false;
        this.schedule();
    }

    private async push(name: string, generation: number, update: Update) {
        for (let attempt = 0; attempt < 2; attempt++) {
            try {
                const active = await this.env.SHARDS.getByName(name).deliver(update);
                // No disconnect RPC. Prune empty shards lazily, unless a join
                // raced with this push. At most 32 names can exist per room.
                if (!active && this.listeners.get(name) === generation) {
                    this.listeners.delete(name);
                    this.ctx.storage.sql.exec('DELETE FROM listeners WHERE shard=?',name);
                }
                return;
            } catch (error) {
                if (attempt) console.error('Shard push failed',error);
            }
        }
    }
}

interface Attachment { name: string; range?: Peer['range']; seq: number }

export class ConnectionShard extends DurableObject<Env> {
    private readonly name: string;
    private readonly room: Room;
    private readonly peers = new Map<WebSocket,Peer>();
    private board?: Replica;
    private seq = 0;
    private queue: Submission<WebSocket>[] = [];
    private editCount = 0;
    private sending = false;

    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx, env);
        const sockets = ctx.getWebSockets();
        // A socket wake may have no name-based request to supply the DO name.
        this.name = ctx.id.name ?? (sockets[0].deserializeAttachment() as Attachment).name;
        this.room = this.name.split('/')[0] as Room;
        for (const socket of sockets) {
            const {range, seq} = socket.deserializeAttachment() as Attachment;
            this.seq = Math.max(this.seq, seq);
            this.peers.set(socket,new Peer(socket,range));
        }
    }

    // Only one attachment needs to carry the shared stream cursor. Transfer
    // it on close. A passive shard can forward pushes without loading a board.
    private saveCursor() {
        for (const [socket,peer] of this.peers) {
            if (socket.readyState !== WebSocket.OPEN) continue;
            socket.serializeAttachment({name:this.name,range:peer.range,seq:this.seq});
            break;
        }
    }

    private reload() {
        return this.ctx.blockConcurrencyWhile(async () => {
            const bytes = await this.env.ROOMS.getByName(this.room).join(this.name);
            this.board = new Replica(this.room);
            this.board.reset(bytes.buffer as ArrayBuffer);
            if (this.seq !== this.board.seq) {
                this.seq = this.board.seq;
                for (const peer of this.peers.values()) peer.send(this.board.snapshot(peer.range));
                this.saveCursor();
            }
        });
    }

    async fetch(request: Request): Promise<Response> {
        if (!this.board || !this.peers.size) await this.reload();
        const [client,socket] = Object.values(new WebSocketPair());
        const range = initialView(new URL(request.url));
        const peer = new Peer(socket,range);
        this.ctx.acceptWebSocket(socket);
        this.peers.set(socket,peer);
        socket.serializeAttachment({name:this.name,range,seq:this.seq});
        peer.send(this.board!.snapshot(range));
        return new Response(null,{status:101,webSocket:client});
    }

    async webSocketMessage(socket: WebSocket, data: string | ArrayBuffer) {
        const peer = this.peers.get(socket);
        if (!peer) return;
        if (!this.board) await this.reload();
        const prior = peer.range;
        const batch = peer.receive(data,this.board!);
        if (prior !== peer.range) socket.serializeAttachment({name:this.name,range:peer.range,seq:this.seq});
        if (!batch) return;
        if (this.queue.length >= 1024 || this.editCount + batch.edits.length > 8192)
            return socket.close(1013,'Busy, retry');
        this.queue.push({...batch,sender:socket});
        this.editCount += batch.edits.length;
        this.schedule();
    }

    private schedule() {
        if (this.sending || !this.queue.length) return;
        this.sending = true;
        setTimeout(() => this.ctx.waitUntil(this.submit()),10);
    }

    private async submit() {
        const requests = this.queue;
        this.queue = [];
        this.editCount = 0;
        try {
            const packet = await this.env.ROOMS.getByName(this.room).submit(
                this.name, requests.map(({token,edits}) => ({token,edits})));
            const own = new Map<WebSocket,Receipt[]>();
            for (const [i,r] of packet.receipts.entries()) {
                const socket = requests[i].sender;
                if (!own.has(socket)) own.set(socket,[]);
                own.get(socket)!.push(r);
            }
            // Workers RPC types widen numeric tuples to number[] in transit.
            await this.consume(packet as Packet,own);
        } catch (error) {
            console.error('Shard commit failed',error);
            for (const socket of this.peers.keys()) socket.close(1012,'Reconnect and retry');
            this.board = undefined;
        }
        this.sending = false;
        this.schedule();
    }

    async deliver(update: Update) {
        if (!this.peers.size) return false;
        await this.consume(update,new Map());
        return true;
    }

    private async consume(update: Update, own: Map<WebSocket,Receipt[]>) {
        if (update.seq > this.seq && update.from !== this.seq) await this.reload();
        if (update.seq <= this.seq) {
            // A snapshot may already include this commit. Preserve its private
            // receipts at the current cursor, never repeat deltas or rewind.
            if (!own.size) return;
            for (const list of own.values()) for (const r of list) r.duplicate = true;
            broadcast(this.peers,{from:this.seq,seq:this.seq,count:this.board!.count,edits:[]},own);
            return;
        }
        this.board?.apply(update.seq,update.edits);
        this.seq = update.seq;
        this.saveCursor();
        broadcast(this.peers,update,own);
    }

    webSocketClose(socket: WebSocket, code: number, reason: string) {
        this.peers.delete(socket);
        this.saveCursor();
        if (socket.readyState !== WebSocket.CLOSED) {
            if (code >= 1000 && code < 5000 && ![1004,1005,1006,1015].includes(code)) socket.close(code,reason);
            else socket.close();
        }
    }

    webSocketError(socket: WebSocket) {
        this.peers.delete(socket);
        this.saveCursor();
    }
}
