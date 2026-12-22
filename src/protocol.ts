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
