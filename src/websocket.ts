import type { Server } from 'node:http';
import { WebSocket, WebSocketServer } from 'ws';
import { Board, openStore } from './board';
import { Room } from './protocol';
import { acknowledgements, broadcast, FLUSH_MS, initialView, MAX_EDITS, MAX_REQUESTS, Peer, Submission } from './realtime';

class LocalRoom {
    readonly peers = new Map<WebSocket, Peer>();
    private queue: Submission<WebSocket>[] = [];
    private edits = 0;
    private timer?: NodeJS.Timeout;
    constructor(readonly board: Board) {}

    enqueue(request: Submission<WebSocket>) {
        if (this.queue.length >= MAX_REQUESTS || this.edits + request.edits.length > MAX_EDITS)
            return request.sender.close(1013, 'Busy, retry');
        this.edits += request.edits.length;
        this.queue.push(request);
        this.timer ??= setTimeout(() => this.flush(), FLUSH_MS);
    }

    flush() {
        clearTimeout(this.timer);
        this.timer = undefined;
        if (!this.queue.length) return;
        const requests = this.queue;
        this.queue = [];
        this.edits = 0;
        try {
            const update = this.board.prepare(requests)();
            broadcast(this.peers, update, acknowledgements(requests));
        } catch (err) {
            console.error('SQLite flush failed',err);
            for (const ws of this.peers.keys()) ws.close(1011,'Storage unavailable');
        }
    }
}

export function setupWebSocketRoute(server: Server, path: string) {
    const db = openStore(path);
    const rooms = new Map<Room, LocalRoom>([
        ['board',new LocalRoom(new Board(db,'board'))],
        ['backdrop',new LocalRoom(new Board(db,'backdrop'))],
    ]);
    const waiting = new Set<WebSocket>();
    const wss = new WebSocketServer({noServer:true, maxPayload:8192});
    server.on('upgrade', (req, socket, head) => {
        let url: URL;
        try { url = new URL(req.url, 'http://localhost'); }
        catch { socket.destroy(); return; }
        const room = rooms.get((url.searchParams.get('room') ?? 'board') as Room);
        if (url.pathname !== '/ws' || !room) return socket.destroy();
        const range = initialView(url);
        if (!range) return socket.end('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');
        wss.handleUpgrade(req, socket, head, ws => {
            const peer = new Peer(ws, range);
            room.peers.set(ws, peer);
            ws.on('error', () => ws.terminate());
            ws.on('close', () => { room.peers.delete(ws); waiting.delete(ws); });
            ws.on('pong', () => waiting.delete(ws));
            peer.send(room.board.snapshot(peer.range));
            ws.on('message', (data, binary) => {
                if (ws.readyState !== WebSocket.OPEN) return;
                const batch = peer.receive(binary ? null : data.toString(), room.board);
                if (batch) room.enqueue({...batch, sender:ws});
            });
        });
    });
    // Protocol keepalive only. No board reads, resends or application polling.
    const timer = setInterval(() => {
        for (const ws of wss.clients) {
            if (waiting.has(ws)) ws.terminate();
            else { waiting.add(ws); ws.ping(); }
        }
    }, 25000).unref();
    return () => {
        clearInterval(timer);
        for (const room of rooms.values()) room.flush();
        for (const ws of wss.clients) ws.terminate();
        wss.close();
        db.close();
    };
}
