import {
  mapContact,
  mapMessage,
  resolveStoredSender,
} from "../core/mappers.js";
import { encodeMediaSource } from "../core/media-content.js";
import { extractQuote } from "../core/message-quote.js";
import { jidNormalizedUser } from "baileys";
import { log } from "../utils/logger.js";
import { MessageIndexStore } from "./message-index-store.js";
import type { StoreService } from "../providers/store/store-service.js";
import type {
  StoredChat,
  StoredContact,
  StoredGroupMeta,
  StoredGroupParticipant,
  StoredMessage,
} from "../storage/message-store.js";

export interface StorageWriterDeps {
  storeService: StoreService | null;
  /** The bot's own normalised JID, looked up dynamically (set on connection.open). */
  getOwnJid: () => string | null;
}

export class StorageWriter {
  constructor(private readonly deps: StorageWriterDeps) {}

  /**
   * `source` says which path delivered the message ("notify", "append",
   * "history"); it only appears in the log line written when a message teaches
   * us a sender name we did not have.
   */
  upsertMessage(msg: any, source = "other"): void {
    const store = this.deps.storeService;
    if (!store) return;
    this.learnSenderName(msg, source);
    const mapped = mapMessage(msg, MessageIndexStore.serializeMessageId);
    const record: StoredMessage = {
      id: mapped.id,
      chat_jid: mapped.to,
      from: resolveStoredSender(mapped, this.deps.getOwnJid()),
      to: mapped.to,
      timestamp: mapped.timestamp,
      from_me: mapped.fromMe ? 1 : 0,
      body: mapped.body || "",
      has_media: mapped.hasMedia ? 1 : 0,
      type: mapped.type,
    };
    store.upsertMessage(record);
    this.keepMediaSource(mapped.id, mapped.to, msg);
    const quote = extractQuote(msg?.message);
    if (quote) store.upsertMessageQuote(mapped.id, mapped.to, quote);
  }

  /**
   * A received message carries the sender's profile name (`pushName`). Baileys
   * turns it into a contact update only for live messages, so names that came
   * with history or catch-up messages were lost. Keep them from any path.
   */
  private learnSenderName(msg: any, source: string): void {
    const name = typeof msg?.pushName === "string" ? msg.pushName : "";
    if (!name || msg?.key?.fromMe) return;
    const raw = msg.key?.participant || msg.key?.remoteJid;
    if (typeof raw !== "string") return;
    this.learnName(raw, name, source);
  }

  /**
   * Remember the profile name of a person. A saved (address book) name is kept,
   * the same name is not written twice, and the bot's own JID is skipped. One
   * log line says which `source` filled a name that was missing.
   */
  learnName(rawJid: string, rawName: string, source: string): void {
    const store = this.deps.storeService;
    const name = rawName.trim();
    if (!store || !name) return;
    if (rawJid.endsWith("@g.us") || rawJid.endsWith("@broadcast")) return;
    const jid = jidNormalizedUser(rawJid);
    if (!jid || jid === this.deps.getOwnJid()) return;
    const existing = store.getContactById(jid);
    if (existing?.pushname === name) return;
    store.upsertContact({
      jid,
      // null keeps a stored (address book) name; a new contact gets this one.
      name: existing?.name ? null : name,
      pushname: name,
      number: null,
      is_group: 0,
      is_my_contact: existing?.is_my_contact ?? 0,
      updated_at: Date.now(),
    });
    if (!existing?.pushname) {
      log.info(
        { source, hadContact: Boolean(existing) },
        "Learned a sender name",
      );
    }
  }

  private keepMediaSource(id: string, chatJid: string, msg: any): void {
    const source = encodeMediaSource(msg);
    if (source) this.deps.storeService?.upsertMediaSource(id, chatJid, source);
  }

  updateMessageContent(msg: any): void {
    const store = this.deps.storeService;
    if (!store) return;
    const mapped = mapMessage(msg, MessageIndexStore.serializeMessageId);
    const changes = store.updateMessageContent(
      mapped.id,
      mapped.body || "",
      mapped.hasMedia ? 1 : 0,
      mapped.type,
    );
    if (changes === 0) {
      this.upsertMessage(msg);
    } else {
      this.keepMediaSource(mapped.id, mapped.to, msg);
    }
  }

  /**
   * Store a chat record from Baileys.
   *
   * `unreadMode` says how to read `chat.unreadCount`:
   * - "absolute" (chats.set, chats.upsert, history sync): the value is the
   *   chat's unread count.
   * - "delta" (chats.update): Baileys sends +N for N new incoming messages,
   *   0 when the chat was read, and -1 when it was marked unread by hand.
   *   Positive values are added to the stored count.
   * A missing count keeps the stored one. -1 is stored as -1 ("marked
   * unread", count unknown).
   *
   * Updates often carry only an id and a timestamp, so a missing name keeps
   * the stored name instead of overwriting it with the JID.
   */
  upsertChat(chat: any, unreadMode: "absolute" | "delta" = "absolute"): void {
    const store = this.deps.storeService;
    if (!store) return;
    const id = chat?.id || chat?.jid;
    if (!id) return;
    const existing = store.getChatById(id);
    const rawTs = chat?.conversationTimestamp;
    const tsValue =
      typeof rawTs === "number"
        ? rawTs
        : typeof rawTs?.toNumber === "function"
          ? rawTs.toNumber()
          : Number(rawTs || 0);
    const existingName =
      existing?.name && existing.name !== id ? existing.name : null;
    const record: StoredChat = {
      id,
      name: chat?.name || chat?.subject || existingName || id,
      is_group: String(id).endsWith("@g.us") ? 1 : 0,
      unread_count: nextUnreadCount(
        existing?.unread_count ?? 0,
        chat?.unreadCount,
        unreadMode,
      ),
      timestamp: tsValue * 1000,
    };
    store.upsertChat(record);
  }

  /** Reset the stored unread count after we marked the chat read. */
  markChatRead(jid: string): void {
    const store = this.deps.storeService;
    const existing = store?.getChatById(jid);
    if (!store || !existing) return;
    store.upsertChat({ ...existing, unread_count: 0 });
  }

  upsertContact(contact: any): void {
    const store = this.deps.storeService;
    if (!store || !contact) return;
    const jid = contact?.id || contact?.jid;
    if (!jid) return;
    const mapped = mapContact(contact);
    const record: StoredContact = {
      jid,
      name: mapped.name,
      pushname: mapped.pushname,
      number: mapped.number || null,
      is_group: mapped.isGroup ? 1 : 0,
      is_my_contact: mapped.isMyContact ? 1 : 0,
      updated_at: Date.now(),
    };
    store.upsertContact(record);
  }

  /** Applies a partial `groups.update` payload on top of the stored metadata. */
  mergeGroupMetadataUpdate(update: any): void {
    const store = this.deps.storeService;
    const jid = update?.id;
    if (!store || !jid) return;
    const existing = store.getGroupMeta(jid);
    const changed = Object.fromEntries(
      Object.entries(update).filter(([, value]) => value !== undefined),
    );
    this.persistGroupMetadata({
      subject: existing?.subject,
      owner: existing?.owner,
      subjectOwner: existing?.subject_owner,
      size: existing?.size,
      creation: existing?.creation,
      desc: existing?.desc,
      ...changed,
      id: jid,
    });
  }

  persistGroupMetadata(metadata: any): void {
    const store = this.deps.storeService;
    if (!store || !metadata) return;
    const jid = metadata?.id;
    if (!jid) return;
    const record: StoredGroupMeta = {
      jid,
      subject: metadata?.subject || null,
      owner: metadata?.owner || metadata?.ownerPn || null,
      subject_owner: metadata?.subjectOwner || metadata?.subjectOwnerPn || null,
      size: typeof metadata?.size === "number" ? metadata.size : null,
      creation:
        typeof metadata?.creation === "number" ? metadata.creation : null,
      desc: metadata?.desc || null,
      updated_at: Date.now(),
    };
    store.upsertGroupMeta(record);

    const participants: StoredGroupParticipant[] = Array.isArray(
      metadata?.participants,
    )
      ? metadata.participants.map((p: any) => ({
          group_jid: jid,
          participant_jid: p?.id || "",
          admin: p?.admin || null,
          updated_at: Date.now(),
        }))
      : [];
    if (participants.length) {
      store.replaceGroupParticipants(jid, participants);
    }
  }
}

/** Apply a Baileys unreadCount value to the stored count. */
export function nextUnreadCount(
  current: number,
  value: unknown,
  mode: "absolute" | "delta",
): number {
  if (typeof value !== "number" || Number.isNaN(value)) return current;
  if (value < 0) return -1;
  if (mode === "delta" && value > 0) return Math.max(current, 0) + value;
  return value;
}
