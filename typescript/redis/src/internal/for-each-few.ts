/** Items that are worked on at the same time. */
const AT_A_TIME = 32;

/**
 * Calls `work` for every item, for a few at a time, so that no call spends its
 * timeout behind thousands of others. A failure does not stop the rest, and the
 * first one is thrown when all are done. Once `isStopped`, nothing new starts.
 */
export async function forEachFew<Item>(
  items: readonly Item[],
  work: (item: Item) => Promise<void>,
  isStopped: () => boolean = () => false,
): Promise<void> {
  const left = items.values();
  const failures: unknown[] = [];
  const worker = async () => {
    for (const item of left) {
      if (isStopped()) return;
      await work(item).catch((cause: unknown) => failures.push(cause));
    }
  };
  const workers = Math.min(AT_A_TIME, items.length);
  await Promise.all(Array.from({ length: workers }, worker));
  if (failures.length > 0) throw failures[0];
}
