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
    // Stored timestamps are milliseconds; WhatsApp keys use seconds.
    messageTimestamp: Math.floor((stored.timestamp || 0) / 1000),
  };
}

/** Message timestamp in seconds, from a raw Baileys message or a rebuilt one. */
export function messageTimestampSeconds(msg: any): number {
  const raw = msg?.messageTimestamp;
  if (typeof raw === "number") return raw;
  if (typeof raw?.toNumber === "function") return raw.toNumber();
  return Number(raw || 0);
}

/**
 * Pick the messages to mark as read: newest first, one per key id, at most
 * `limit`. Returns them oldest first, the order WhatsApp expects in a
 * message range.
 */
export function pickRecentMessages(messages: any[], limit: number): any[] {
  const seen = new Set<string>();
  const unique: any[] = [];
  const sorted = [...messages]
    .filter((m) => m?.key?.id && m?.key?.remoteJid)
    .sort((a, b) => messageTimestampSeconds(b) - messageTimestampSeconds(a));
  for (const m of sorted) {
    if (seen.has(m.key.id)) continue;
    seen.add(m.key.id);
    unique.push(m);
    if (unique.length >= limit) break;
  }
  return unique.reverse();
}

/** WhatsApp lets senders edit a message for 15 minutes after sending it. */
export const EDIT_WINDOW_MS = 15 * 60 * 1000;

const EDITABLE_TYPES = new Set(["conversation", "extendedTextMessage"]);

/**
 * Check that a message (raw or rebuilt from SQLite) can be edited by us:
 * our own, plain text, and still inside the edit window.
 */
export function checkEditable(
  msg: any,
  nowMs: number,
): { ok: true } | { ok: false; reason: string } {
  if (!msg?.key?.fromMe) {
    return { ok: false, reason: "Only your own messages can be edited" };
  }
  const content = msg.message || {};
  const type = Object.keys(content).find((k) => EDITABLE_TYPES.has(k));
  if (!type) {
    const actual =
      Object.keys(content).filter((k) => k !== "messageContextInfo")[0] ||
      "unknown";
    return {
      ok: false,
      reason: `Only text messages can be edited (this one is ${actual})`,
    };
  }
  const sentMs = messageTimestampSeconds(msg) * 1000;
  if (!sentMs || nowMs - sentMs > EDIT_WINDOW_MS) {
    return {
      ok: false,
      reason: "WhatsApp only allows editing within 15 minutes of sending",
    };
  }
  return { ok: true };
}

/**
 * WhatsApp lets senders delete a message for everyone for about 2 days and
 * 12 hours after sending it.
 */
export const DELETE_WINDOW_MS = 60 * 60 * 60 * 1000;

/** Check that a message can be deleted for everyone by us. */
export function checkDeletable(
  msg: any,
  nowMs: number,
): { ok: true } | { ok: false; reason: string } {
  if (!msg?.key?.fromMe) {
    return { ok: false, reason: "Only your own messages can be deleted" };
  }
  const sentMs = messageTimestampSeconds(msg) * 1000;
  if (!sentMs || nowMs - sentMs > DELETE_WINDOW_MS) {
    return {
      ok: false,
      reason:
        "WhatsApp only allows deleting for everyone within about 2.5 days of sending",
    };
  }
  return { ok: true };
}
