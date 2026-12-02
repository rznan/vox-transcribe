/**
 * Reconcile a server snapshot into the existing keyed objects. Entity and array
 * identity stays stable for IDs that remain present; keyed Svelte each blocks
 * can therefore retain DOM nodes, focus, and selection during refresh.
 */
export function reconcileById<T extends { id: Id }, Id extends string | number>(
  current: T[],
  incoming: T[],
  update: (existing: T, snapshot: T) => void = Object.assign,
): T[] {
  const existingById = new Map(current.map((item) => [item.id, item]));
  const next = incoming.map((snapshot) => {
    const existing = existingById.get(snapshot.id);
    if (!existing) return snapshot;
    update(existing, snapshot);
    return existing;
  });
  current.splice(0, current.length, ...next);
  return current;
}

export function reconcileBatchTasks<T extends { id: number }>(
  existing: T[],
  snapshot: T[],
): T[] {
  return reconcileById(existing, snapshot);
}
