import { DurableObject } from 'cloudflare:workers';
import { parseBatch, snapshotFrame, type Room } from '../src/protocol';

interface Env {
    ROOMS: DurableObjectNamespace<BoardRoom>;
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
        return env.ROOMS.getByName(room).fetch(request);
    },
};

// One named object per room, regardless of which region accepts an upgrade.
// The hibernation API keeps sockets connected while this object sleeps.
export class BoardRoom extends DurableObject<Env> {
    private readonly sql = this.ctx.storage.sql;
    private readonly room = this.ctx.id.name as Room;
    private cached?: string | Uint8Array;

    constructor(ctx: DurableObjectState, env: Env) {
        super(ctx,env);
        this.sql.exec('CREATE TABLE IF NOT EXISTS receipts(seq INTEGER PRIMARY KEY, token TEXT UNIQUE NOT NULL)');
        this.sql.exec('CREATE TABLE IF NOT EXISTS pages(id INTEGER PRIMARY KEY, inks BLOB NOT NULL)');
    }

    private snapshot() {
        if (this.cached) return this.cached;
        const seq = this.sql.exec<{n:number}>('SELECT coalesce(max(seq),0) n FROM receipts').one().n;
        const cells = new Map<number,number>();
        for (const row of this.sql.exec<{id:number, inks:ArrayBuffer}>('SELECT id, inks FROM pages')) {
            const page = new Uint8Array(row.inks);
            for (let i=0;i<page.length;i++) {
                if (page[i]) cells.set(row.id * 1024 + i, page[i] === 6 ? 0 : page[i]);
            }
        }
        return this.cached = snapshotFrame(this.room, seq, cells);
    }

    fetch(): Response {
        const [client,server] = Object.values(new WebSocketPair());
        this.ctx.acceptWebSocket(server);
        server.send(this.snapshot());
        return new Response(null,{status:101,webSocket:client});
    }

    webSocketClose(ws: WebSocket, code: number, reason: string) {
        if (ws.readyState !== WebSocket.CLOSED) {
            const reserved = code === 1005 || code === 1006 || code === 1015;
            ws.close(reserved ? 1000 : code, reason);
        }
    }

    webSocketMessage(ws: WebSocket, text: string | ArrayBuffer) {
        if (typeof text !== 'string' || text.length > 8192) return ws.close(1008,'Invalid frame');
        const batch = parseBatch(text);
        if (!batch) return ws.close(1008,'Invalid edit');
        const now = Date.now();
        const prev = ws.deserializeAttachment() ?? {time:now, budget:120};
        const budget = Math.min(120,prev.budget + (now-prev.time)*0.06);
        if (budget < 1) return ws.close(1008,'Edit rate exceeded');
        ws.serializeAttachment({time:now,budget:budget-1});

        const {token, edits} = batch;
        const prior = this.sql.exec<{seq:number}>('SELECT seq FROM receipts WHERE token=?',token).toArray()[0];
        if (prior) return ws.send(JSON.stringify({type:'ack',seq:prior.seq,token}));

        // Keep dense strokes cheap by writing each touched page only once.
        const pages = new Map<number,Uint8Array>();
        for (const [id,ink] of edits) {
            const key = id >> 10;
            let page = pages.get(key);
            if (!page) {
                const row = this.sql.exec<{inks:ArrayBuffer}>('SELECT inks FROM pages WHERE id=?',key).toArray()[0];
                page = row ? new Uint8Array(row.inks) : new Uint8Array(1024);
                pages.set(key,page);
            }
            page[id & 1023] = !ink && this.room === 'backdrop' ? 6 : ink;
        }
        const seq = this.ctx.storage.transactionSync(() => {
            for (const [key,page] of pages) {
                this.sql.exec('INSERT OR REPLACE INTO pages VALUES(?,?)',key,page);
            }
            return this.sql.exec<{seq:number}>('INSERT INTO receipts(token) VALUES(?) RETURNING seq',token).one().seq;
        });
        this.cached = undefined;
        const frame = JSON.stringify({type:'delta',seq,token,edits});
        for (const peer of this.ctx.getWebSockets()) {
            try { peer.send(frame); }
            catch { peer.close(1011,'Reconnect for snapshot'); }
        }
    }
}
