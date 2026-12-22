import { Batch, Edit, Room } from './protocol';
import { Receipt, Replica, Submission } from './realtime';

export interface JournalRow { seq: number; tokens: string; edits: string }
interface Store {
    lookup(tokens: string[]): Iterable<{token: string; seq: number}>;
    append(row: JournalRow): void;
    checkpoint(board: Replica, dirty: Set<number>): void;
}

// One row per flush. A row's ending sequence and ordered tokens also encode
// every individual receipt. Only the compacted final edits are needed on replay.
export class Journal extends Replica {
    private readonly recent = new Map<string, number>();
    private readonly dirty = new Set<number>();
    private entries = 0;

    constructor(room: Room, private readonly store: Store) { super(room); }

    recover(row: JournalRow) {
        const tokens: string[] = JSON.parse(row.tokens);
        if (this.seq + tokens.length !== row.seq) throw new Error('Missing journal entry');
        this.record(tokens, JSON.parse(row.edits));
    }

    private record(tokens: string[], edits: Edit[]) {
        for (const [i, token] of tokens.entries()) this.recent.set(token, this.seq + i + 1);
        for (const [id] of edits) this.dirty.add(id);
        this.entries++;
        this.apply(this.seq + tokens.length, edits);
    }

    checkpoint() {
        if (!this.entries) return;
        this.store.checkpoint(this, this.dirty);
        this.recent.clear();
        this.dirty.clear();
        this.entries = 0;
    }

    // Single writer. Call publish exactly once after the durable write barrier.
    // While waiting, a newly attached shard still sees the previous revision.
    prepare<T>(requests: Submission<T>[]) {
        if (this.entries >= 128 || this.recent.size >= 8192 || this.dirty.size >= 32768)
            this.checkpoint();
        const from = this.seq;
        const known = new Map<string, number>();
        const missing = requests.map(r => r.token).filter(token => !this.recent.has(token));
        if (missing.length) {
            for (const row of this.store.lookup(missing)) known.set(row.token, row.seq);
        }
        const receipts = new Map<T, Receipt[]>();
        const deltas: Batch[] = [];
        const final = new Map<number, number>();
        for (const {sender, token, edits} of requests) {
            const prior = this.recent.get(token) ?? known.get(token);
            const seq = prior ?? from + deltas.length + 1;
            if (prior === undefined) {
                known.set(token, seq);
                deltas.push({token, edits});
                for (const [id, ink] of edits) final.set(id, ink);
            }
            if (!receipts.has(sender)) receipts.set(sender, []);
            receipts.get(sender)!.push({token, seq, duplicate:prior !== undefined});
        }
        const edits = [...final].sort((a,b) => a[0] - b[0]);
        const tokens = deltas.map(d => d.token);
        if (tokens.length) this.store.append({
            seq:from + tokens.length, tokens:JSON.stringify(tokens), edits:JSON.stringify(edits),
        });
        return () => {
            if (tokens.length) this.record(tokens, edits);
            return {update:{from, seq:this.seq, count:this.count, edits, deltas}, receipts};
        };
    }
}
