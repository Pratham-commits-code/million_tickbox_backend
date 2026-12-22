import type { Server } from 'node:http';
import { WebSocket, WebSocketServer } from 'ws';
import { Board, openStore } from './board';
import { parseBatch, type Room } from './protocol';

export function setupWebSocketRoute(server: Server, path: string) {
    const db = openStore(path);
    const rooms = new Map<Room, Board>([
        ['board',new Board(db,'board')], ['backdrop',new Board(db,'backdrop')],
    ]);
    const peers = new Map<WebSocket, Board>();
    const waiting = new Set<WebSocket>();
    const wss = new WebSocketServer({noServer:true, maxPayload:8192});
    server.on('upgrade', (req, socket, head) => {
        let url: URL;
        try { url = new URL(req.url, 'http://localhost'); }
        catch { socket.destroy(); return; }
        const board = rooms.get((url.searchParams.get('room') ?? 'board') as Room);
        if (url.pathname !== '/ws' || !board) return socket.destroy();
        wss.handleUpgrade(req, socket, head, ws => {
            peers.set(ws, board);
            ws.on('error', () => ws.terminate());
            ws.on('close', () => { peers.delete(ws); waiting.delete(ws); });
            ws.on('pong', () => waiting.delete(ws));
            // Synchronous with peer registration and commits: no snapshot/delta gap.
            ws.send(board.snapshot());
            let budget = 120, last = Date.now();
            ws.on('message', (data, binary) => {
                if (ws.readyState !== WebSocket.OPEN) return;
                const now = Date.now();
                budget = Math.min(120, budget + (now-last)*0.06);
                last = now;
                if (budget < 1) return ws.close(1008,'Edit rate exceeded');
                budget--;
                const batch = !binary && parseBatch(data.toString());
                if (!batch) return ws.close(1008,'Invalid edit');
                let result;
                try { result = board.commit(batch); }
                catch (err) {
                    console.error('SQLite commit failed',err);
                    return ws.close(1011,'Storage unavailable');
                }
                const frame = JSON.stringify(result);
                if (result.type === 'ack') return ws.send(frame);
                for (const [peer, room] of peers) {
                    if (room !== board || peer.readyState !== WebSocket.OPEN) continue;
                    if (peer.bufferedAmount > 2_000_000) peer.terminate();
                    else peer.send(frame);
                }
            });
        });
    });
    // Protocol keepalive only. No board reads, resends or application polling.
    const timer = setInterval(() => {
        for (const ws of peers.keys()) {
            if (waiting.has(ws)) ws.terminate();
            else { waiting.add(ws); ws.ping(); }
        }
    }, 25000).unref();
    return () => {
        clearInterval(timer);
        for (const ws of peers.keys()) ws.terminate();
        wss.close();
        db.close();
    };
}
