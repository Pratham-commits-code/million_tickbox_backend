import { DatabaseSync } from 'node:sqlite';

import { type Room, type Batch, snapshotFrame } from './protocol';

// A single SQLite owner serializes durable commits and broadcasts. Acquiring the
// exclusive lock at startup prevents two independent hubs silently diverging.
export function openStore(path: string) {
    const db = new DatabaseSync(path);
    db.exec(`
        PRAGMA locking_mode = EXCLUSIVE;
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = FULL;
        BEGIN EXCLUSIVE;
        CREATE TABLE IF NOT EXISTS cells(
            room TEXT, id INTEGER, ink INTEGER NOT NULL, PRIMARY KEY(room,id)
        ) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS receipts(
            room TEXT, token TEXT, seq INTEGER NOT NULL, PRIMARY KEY(room,token)
        ) WITHOUT ROWID;
        CREATE UNIQUE INDEX IF NOT EXISTS revisions ON receipts(room,seq);
        COMMIT;
    `);
    return db;
}

export class Board {
    private seq: number;
    private readonly cells = new Map<number,number>();
    private cached?: string | Uint8Array;
    private readonly insert;
    private readonly erase;
    private readonly receipt;
    private readonly lookup;

    constructor(private db: DatabaseSync, private room: Room) {
        this.seq = Number(db.prepare('SELECT COALESCE(MAX(seq),0) AS seq FROM receipts WHERE room=?').get(room).seq);
        for (const row of db.prepare('SELECT id,ink FROM cells WHERE room=?').iterate(room))
            this.cells.set(Number(row.id),Number(row.ink));
        this.insert = db.prepare('INSERT OR REPLACE INTO cells VALUES(?,?,?)');
        this.erase = db.prepare('DELETE FROM cells WHERE room=? AND id=?');
        this.receipt = db.prepare('INSERT INTO receipts VALUES(?,?,?)');
        this.lookup = db.prepare('SELECT seq FROM receipts WHERE room=? AND token=?');
    }

    snapshot(): string | Uint8Array {
        if (this.cached) return this.cached;
        return this.cached = snapshotFrame(this.room, this.seq, this.cells);
    }

    commit({token, edits}: Batch) {
        const prior = this.lookup.get(this.room, token);
        if (prior) return {type:'ack',seq:prior.seq,token};
        const seq = this.seq + 1;
        this.db.exec('BEGIN IMMEDIATE');
        try {
            for (const [id, ink] of edits) {
                // Zero in the backdrop explicitly clears a seeded checkmark.
                if (!ink && this.room === 'board') this.erase.run(this.room,id);
                else this.insert.run(this.room,id,ink);
            }
            this.receipt.run(this.room,token,seq);
            this.db.exec('COMMIT');
        } catch (error) {
            this.db.exec('ROLLBACK');
            throw error;
        }
        for (const [id, ink] of edits) {
            if (!ink && this.room === 'board') this.cells.delete(id);
            else this.cells.set(id,ink);
        }
        this.seq = seq;
        this.cached = undefined;
        return {type:'delta', seq, token, edits};
    }
}
