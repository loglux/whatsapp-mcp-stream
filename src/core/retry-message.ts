import type { proto } from "baileys";
import { decodeMediaSource } from "./media-content.js";
import type { StoredMessage } from "../storage/message-store.js";

export interface RetrySource {
  getMessageById(id: string): StoredMessage | null;
  getMediaSource(id: string): Uint8Array | null;
}

const TEXT_TYPES = new Set(["conversation", "extendedTextMessage"]);

/**
 * Content of a message this account sent, rebuilt from the database, for a
 * recipient who could not decrypt it and asks again after a restart. Text is
 * sent as plain text (without its quote or mentions). Polls and events are not
 * rebuilt: their secret is not stored.
 */
export function rebuildSentMessage(
  store: RetrySource,
  ids: string[],
): proto.IMessage | undefined {
  for (const id of ids) {
    const stored = store.getMessageById(id);
    if (!stored?.from_me) continue;
    if (TEXT_TYPES.has(stored.type) && stored.body) {
      return { conversation: stored.body };
    }
    const source = store.getMediaSource(id);
    if (source) return decodeMediaSource(source).message ?? undefined;
  }
  return undefined;
}
