export const SIZE = 1_000_000;
export type Room = 'board' | 'backdrop';
export type Edit = [number, number];
export interface Batch { token: string; edits: Edit[] }

export function parseBatch(text: string): Batch | null {
    try { return validateBatch(JSON.parse(text)); } catch { return null; }
}

export function validateBatch(data: any): Batch | null {
    if (typeof data?.token !== 'string' || !/^[\w-]{16,80}$/.test(data.token) ||
        !Array.isArray(data.edits) || !data.edits.length || data.edits.length > 128) return null;
    const ids = new Set<number>();
    for (const pair of data.edits) {
        if (!Array.isArray(pair) || pair.length !== 2) return null;
        const [id, ink] = pair;
        if (!Number.isInteger(id) || id < 0 || id >= SIZE || ids.has(id) ||
            !Number.isInteger(ink) || ink < 0 || ink > 5) return null;
        ids.add(id);
    }
    return { token: data.token, edits: data.edits };
}


export function snapshotFrame(room: Room, seq: number, cells: Map<number,number> | Uint8Array) {
    if (cells instanceof Map && (room === 'backdrop' || cells.size <= 16384))
        return JSON.stringify({type:'snapshot',seq,edits:[...cells]});
    // Big-endian Float64 sequence, then two 4-bit inks per byte, even index first.
    const packed = new Uint8Array(8 + SIZE / 2);
    new DataView(packed.buffer).setFloat64(0,seq);
    if (cells instanceof Uint8Array) {
        for (let i = 0; i < SIZE; i += 2)
            packed[8 + (i >> 1)] = (cells[i] << 4) | cells[i+1];
    } else {
        for (const [id, ink] of cells)
            packed[8 + (id >> 1)] |= ink << (id % 2 ? 0 : 4);
    }
    return packed;
}
