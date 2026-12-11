import type { StoredMessage } from "../storage/message-store.js";

/** Message types that are not worth showing in a digest. */
const HIDDEN_TYPES = new Set([
  "pollUpdateMessage",
  "reactionMessage",
  "protocolMessage",
  "senderKeyDistributionMessage",
  "messageContextInfo",
]);

/**
 * Combine the stored unread counts of one chat's aliases (LID and PN JIDs).
 * A positive count wins over "marked unread" (-1); among positive counts
 * the largest is kept, since aliases usually see the same messages.
 */
export function combineUnread(counts: number[]): number {
  const positive = counts.filter((n) => n > 0);
  if (positive.length > 0) return Math.max(...positive);
  return counts.some((n) => n < 0) ? -1 : 0;
}

/**
 * Pick the incoming messages to show for an unread chat: newest first,
 * without system messages, one per id. With a known count, at most that
 * many; for a chat marked unread by hand (-1), the latest few. Returned
 * oldest first so they read in order.
 */
export function pickUnreadMessages(
  messages: StoredMessage[],
  unread: number,
  perChat: number,
): StoredMessage[] {
  const want = unread > 0 ? Math.min(unread, perChat) : perChat;
  const seen = new Set<string>();
  const picked: StoredMessage[] = [];
  const sorted = [...messages].sort((a, b) => b.timestamp - a.timestamp);
  for (const m of sorted) {
    if (m.from_me || HIDDEN_TYPES.has(m.type) || seen.has(m.id)) continue;
    seen.add(m.id);
    picked.push(m);
    if (picked.length >= want) break;
  }
  return picked.reverse();
}
