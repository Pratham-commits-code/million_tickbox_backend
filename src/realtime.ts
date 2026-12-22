import { Batch, Edit, validateBatch, Room, SIZE, snapshotFrame } from './protocol';

export const FLUSH_MS = 70;
export const MAX_REQUESTS = 8192;
export const MAX_EDITS = 65536;
export interface View { start: number; end: number }
export type Submission<T> = Batch & { sender: T };
export type Receipt = { token: string; seq: number; duplicate: boolean };
export interface Update {
    from: number;
    seq: number;
    count: number;
    edits: Edit[];
    // Only shards serving legacy clients need the original individual deltas.
    deltas?: Batch[];
}

export function view(start: number, end: number): View {
    start = Math.max(0, Math.min(SIZE, start));
    return { start, end: Math.max(start, Math.min(SIZE, start + 8192, end)) };
}

export function initialView(url: URL): View | undefined {
    const params = url.searchParams;
    if (params.get('v') !== '2') return;
    const start = Number(params.get('start'));
    const left = Number.isInteger(start) ? start : 0;
    const end = Number(params.get('end') ?? left + 1024);
    return view(left, Number.isInteger(end) ? end : left + 1024);
}

// Zero means absent. Six is the original pages format for a backdrop override.
export class Replica {
    readonly inks = new Uint8Array(SIZE);
    seq = 0;
    count = 0;
    private cached?: string | Uint8Array;
    constructor(readonly room: Room) {}

    apply(seq: number, edits: Edit[]) {
        for (const [id, ink] of edits) {
            if (this.inks[id] && this.inks[id] !== 6) this.count--;
            if (ink) this.count++;
            this.inks[id] = !ink && this.room === 'backdrop' ? 6 : ink;
        }
        this.seq = seq;
        this.cached = undefined;
    }

    // Internal shard snapshot. Never sent to a viewport subscriber.
    encode() {
        const bytes = new Uint8Array(SIZE + 16);
        const header = new DataView(bytes.buffer);
        header.setFloat64(0, this.seq);
        header.setFloat64(8, this.count);
        bytes.set(this.inks, 16);
        return bytes;
    }

    reset(buffer: ArrayBuffer) {
        if (buffer.byteLength !== SIZE + 16) throw new Error('Invalid replica snapshot');
        const header = new DataView(buffer);
        this.seq = header.getFloat64(0);
        this.count = header.getFloat64(8);
        this.inks.set(new Uint8Array(buffer, 16));
        this.cached = undefined;
    }

    snapshot(range?: View) {
        if (!range && this.cached) return this.cached;
        const { start, end } = range ?? { start: 0, end: SIZE };
        if (!range && this.room === 'board' && this.count > 16384) {
            return this.cached = snapshotFrame(this.room, this.seq, this.inks);
        }
        const edits: Edit[] = [];
        for (let id = start; id < end; id++) {
            const ink = this.inks[id];
            if (ink) edits.push([id, ink === 6 ? 0 : ink]);
        }
        if (range) return JSON.stringify({type:'snapshot', seq:this.seq, count:this.count, start, end, edits});
        return this.cached = JSON.stringify({type:'snapshot', seq:this.seq, edits});
    }
}

export interface Socket {
    send(frame: string | Uint8Array): void;
    close(code: number, reason: string): void;
    readonly bufferedAmount?: number;
    readonly readyState: number;
}

export class Peer {
    private budget = 120;
    private last = Date.now();
    constructor(readonly socket: Socket, public range?: View) {}

    send(frame: string | Uint8Array) {
        if (this.socket.readyState !== 1) return;
        try {
            if ((this.socket.bufferedAmount ?? 0) > 2_000_000) this.socket.close(1013, 'Slow consumer');
            else this.socket.send(frame);
        } catch { this.socket.close(1011, 'Reconnect for snapshot'); }
    }

    receive(text: unknown, board: Replica): Batch | undefined {
        if (typeof text !== 'string' || text.length > 8192) {
            this.socket.close(1008, 'Invalid frame');
            return;
        }
        const now = Date.now();
        this.budget = Math.min(120, this.budget + (now - this.last) * 0.06);
        this.last = now;
        if (this.budget < 1) {
            this.socket.close(1008, 'Edit rate exceeded');
            return;
        }
        this.budget--;
        let data;
        try { data = JSON.parse(text); } catch { /* rejected below */ }
        if (this.range && data?.type === 'subscribe') {
            if (Number.isInteger(data.start) && Number.isInteger(data.end)) {
                this.range = view(data.start, data.end);
                this.send(board.snapshot(this.range));
            } else this.socket.close(1008, 'Invalid viewport');
            return;
        }
        const batch = validateBatch(data);
        if (!batch) this.socket.close(1008, 'Invalid edit');
        return batch ?? undefined;
    }
}

function lowerBound(edits: Edit[], id: number) {
    let lo = 0, hi = edits.length;
    while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if (edits[mid][0] < id) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}

// Sorted once per commit. Peers sharing a slice (including empty slices) reuse
// the encoded frame, and no peer scans unrelated changes.
export function broadcast<T>(peers: Map<T, Peer>, update: Update, receipts: Map<T, Receipt[]>) {
    const {from, seq, count, edits, deltas} = update;
    const prefix = '{"type":"batch","from":' + from + ',"seq":' + seq + ',"count":' + count + ',"edits":';
    const slices = new Map<string, string>();
    let legacy: string[] | undefined;
    for (const [id, peer] of peers) {
        const own = receipts.get(id);
        if (!peer.range) {
            legacy ??= deltas?.map(({token,edits},i) =>
                JSON.stringify({type:'delta',seq:from + i + 1,token,edits})) ?? [];
            for (const frame of legacy) peer.send(frame);
            for (const r of own ?? []) if (r.duplicate)
                peer.send(JSON.stringify({type:'ack',seq:r.seq,token:r.token}));
            continue;
        }
        if (from === seq && !own) continue;
        const lo = lowerBound(edits, peer.range.start);
        const hi = lowerBound(edits, peer.range.end);
        const key = lo === hi ? '' : lo + '/' + hi;
        let body = slices.get(key);
        if (!body) {
            body = prefix + JSON.stringify(edits.slice(lo, hi)) + ',"acks":';
            slices.set(key, body);
        }
        peer.send(body + (own ? JSON.stringify(own.map(r => r.token)) : '[]') + '}');
    }
}
