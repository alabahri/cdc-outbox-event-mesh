/**
 * Deterministic 32-bit FNV-1a hash partitioner ensuring strict per-aggregate ordering.
 */
export function fnv1a32(key: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < key.length; i++) {
    hash ^= key.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

export function partitionForKey(partitionKey: string, partitionCount: number): number {
  if (partitionCount < 1) {
    throw new Error("partitionCount must be >= 1");
  }
  return fnv1a32(partitionKey) % partitionCount;
}
