import { Batch, Edit, Room } from './protocol';
import { Replica, Update } from './realtime';

export interface JournalRow { seq: number; tokens: string; edits: string }
interface Store {
    lookup(tokens: string[]): Iterable<{token: string}>;
    append(row: JournalRow): void;
    checkpoint(board: Replica, dirty: Set<number>): void;
}

// One row per flush. A row's ending sequence and ordered tokens also encode
// every individual receipt. Only the compacted final edits are needed on replay.
export class Journal extends Replica {
    private readonly recent = new Set<string>();
    private readonly dirty = new Set<number>();
    private entries = 0;

    constructor(room: Room, private readonly store: Store) { super(room); }

    recover(row: JournalRow) {
        const tokens: string[] = JSON.parse(row.tokens);
        if (this.seq + tokens.length !== row.seq) throw new Error('Missing journal entry');
        this.record(tokens, JSON.parse(row.edits));
    }

    private record(tokens: string[], edits: Edit[]) {
        for (const token of tokens) this.recent.add(token);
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
    prepare(requests: Batch[]): () => Update {
        if (this.entries >= 128 || this.recent.size >= 8192 || this.dirty.size >= 32768)
            this.checkpoint();
        const from = this.seq;
        const known = new Set<string>();
        const missing = requests.map(r => r.token).filter(token => !this.recent.has(token));
        if (missing.length) {
            for (const row of this.store.lookup(missing)) known.add(row.token);
        }
        const tokens: string[] = [];
        const final = new Map<number, number>();
        for (const {token, edits} of requests) {
            if (this.recent.has(token) || known.has(token)) continue;
            known.add(token);
            tokens.push(token);
            for (const [id, ink] of edits) final.set(id, ink);
        }
        const edits = [...final].sort((a,b) => a[0] - b[0]);
        if (tokens.length) this.store.append({
            seq:from + tokens.length, tokens:JSON.stringify(tokens), edits:JSON.stringify(edits),
        });
        return () => {
            if (tokens.length) this.record(tokens, edits);
            return {from, seq:this.seq, count:this.count, edits};
        };
    }
}
