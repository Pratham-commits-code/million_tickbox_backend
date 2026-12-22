import { DatabaseSync } from 'node:sqlite';
import { Journal } from './journal';
import { Batch, Room } from './protocol';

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
        CREATE TABLE IF NOT EXISTS journal(
            room TEXT, seq INTEGER, tokens TEXT NOT NULL, edits TEXT NOT NULL, PRIMARY KEY(room,seq)
        ) WITHOUT ROWID;
        COMMIT;
    `);
    return db;
}

export class Board extends Journal {
    constructor(db: DatabaseSync, room: Room) {
        const lookup = db.prepare('SELECT token,seq FROM receipts WHERE room=? AND token IN (SELECT value FROM json_each(?))');
        const append = db.prepare('INSERT INTO journal VALUES(?,?,?,?)');
        const insert = db.prepare('INSERT OR REPLACE INTO cells VALUES(?,?,?)');
        const erase = db.prepare('DELETE FROM cells WHERE room=? AND id=?');
        const archive = db.prepare(`INSERT INTO receipts(room,token,seq)
            WITH batches AS MATERIALIZED (
                SELECT room, seq - json_array_length(tokens) AS base, tokens FROM journal WHERE room=?
            )
            SELECT b.room, t.value, b.base + t.key + 1 FROM batches b, json_each(b.tokens) t`);
        const prune = db.prepare('DELETE FROM journal WHERE room=?');
        super(room, {
            lookup: tokens => lookup.all(room,JSON.stringify(tokens)) as {token:string;seq:number}[],
            append: row => append.run(room, row.seq, row.tokens, row.edits),
            checkpoint(board, dirty) {
                db.exec('BEGIN IMMEDIATE');
                try {
                    for (const id of dirty) {
                        const ink = board.inks[id];
                        if (!ink) erase.run(room,id);
                        else insert.run(room,id,ink === 6 ? 0 : ink);
                    }
                    archive.run(room);
                    prune.run(room);
                    db.exec('COMMIT');
                } catch (error) {
                    db.exec('ROLLBACK');
                    throw error;
                }
            },
        });
        this.seq = Number(db.prepare('SELECT COALESCE(MAX(seq),0) AS seq FROM receipts WHERE room=?').get(room).seq);
        for (const row of db.prepare('SELECT id,ink FROM cells WHERE room=?').iterate(room)) {
            this.inks[Number(row.id)] = Number(row.ink) || (room === 'backdrop' ? 6 : 0);
            if (row.ink) this.count++;
        }
        for (const row of db.prepare('SELECT * FROM journal WHERE room=? ORDER BY seq').iterate(room))
            this.recover({seq:Number(row.seq),tokens:String(row.tokens),edits:String(row.edits)});
    }

    commit(batch: Batch) {
        const {receipts} = this.prepare([{...batch, sender:0}])();
        const {token, seq, duplicate} = receipts.get(0)[0];
        return duplicate ? {type:'ack', seq, token} : {type:'delta', seq, ...batch};
    }
}
