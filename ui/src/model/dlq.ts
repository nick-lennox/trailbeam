/*
  Whether a message is still in its dead-letter queue (QV-795). Both APIs' in_dead_letter_queue says the message's
  queue is a dead-letter queue: it stays true once the message is received and deleted (or purged) from the DLQ, so on
  its own it does not say the message is still there. A message is still in the DLQ when its queue is a DLQ and its
  state is not one that ends it there: deleted, deleted by Lambda or purged. Pure.
*/
const ENDED = new Set(["deleted", "deleted_inferred", "purged"]);

export type DlqOf = { state?: string | null; in_dead_letter_queue?: boolean | null };

/** In a dead-letter queue now: moved there and not deleted or purged from it since. */
export const stillInDlq = (m: DlqOf): boolean => !!m.in_dead_letter_queue && !ENDED.has(String(m.state ?? ""));

/** Moved to a dead-letter queue, then deleted or purged from it: handled, with the move still worth saying. */
export const leftDlq = (m: DlqOf): boolean => !!m.in_dead_letter_queue && ENDED.has(String(m.state ?? ""));
