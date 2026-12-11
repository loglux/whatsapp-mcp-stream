import type { StoredMessage } from "../storage/message-store.js";

/** A reference to a message: the chat it lives in and its WhatsApp key id. */
export interface MessageRef {
  chatJid: string;
  keyId: string;
}

/**
 * Parse a `reply_to` value. Accepts the full message id returned by the
 * read tools (`<chat_jid>:<key_id>`) or a bare key id, which is then taken
 * to belong to `defaultChatJid`. The key id never contains `:`, a JID may
 * (device suffix), so the split is on the last `:`.
 */
export function parseMessageRef(
  value: string,
  defaultChatJid: string,
): MessageRef | null {
  const trimmed = value.trim();
  if (!trimmed) return null;
  const sep = trimmed.lastIndexOf(":");
  if (sep === -1) {
    return defaultChatJid ? { chatJid: defaultChatJid, keyId: trimmed } : null;
  }
  const chatJid = trimmed.slice(0, sep);
  const keyId = trimmed.slice(sep + 1);
  if (!chatJid || !keyId) return null;
  return { chatJid, keyId };
}

const MEDIA_WITH_CAPTION = new Set([
  "imageMessage",
  "videoMessage",
  "documentMessage",
]);
const MEDIA_WITHOUT_CAPTION = new Set(["audioMessage", "stickerMessage"]);

/**
 * Build the minimal message object Baileys needs for `{ quoted }` when the
 * original raw message is no longer in memory and only the SQLite row is
 * left. The quote preview shows the stored text (or caption for media);
 * WhatsApp links the reply to the original by key id either way.
 */
export function buildQuotedFromStored(stored: StoredMessage): any {
  const sep = stored.id.lastIndexOf(":");
  const keyId = sep === -1 ? stored.id : stored.id.slice(sep + 1);
  const chatJid = stored.chat_jid;
  const fromMe = Boolean(stored.from_me);
  const isGroup = chatJid.endsWith("@g.us");
  const body = stored.body || "";

  let message: Record<string, unknown>;
  if (MEDIA_WITH_CAPTION.has(stored.type)) {
    message = { [stored.type]: body ? { caption: body } : {} };
  } else if (MEDIA_WITHOUT_CAPTION.has(stored.type)) {
    message = { [stored.type]: {} };
  } else {
    message = { conversation: body };
  }

  return {
    key: {
      remoteJid: chatJid,
      id: keyId,
      fromMe,
      ...(isGroup && !fromMe && stored.from
        ? { participant: stored.from }
        : {}),
    },
    message,
  };
}
