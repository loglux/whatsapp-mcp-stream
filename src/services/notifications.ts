import fs from "fs";
import path from "path";
import { normalizeMessageContent } from "baileys";
import { mapMessage } from "../core/mappers.js";
import { MessageIndexStore } from "./message-index-store.js";
import { log } from "../utils/logger.js";

/**
 * Which incoming messages become notifications. Kept in its own file
 * (NOTIFICATIONS_PATH, default <MEDIA_DIR>/notifications.json) next to the
 * admin settings.
 *
 * `auto_reply_chats` is the list of chats where an assistant may answer on
 * its own. It is changed only by a person (admin UI / REST API), never
 * through MCP tools: otherwise an incoming message could talk the model into
 * adding its sender to the list.
 */
export interface NotificationSettings {
  enabled: boolean;
  /**
   * all: every direct chat, plus groups as set by `groups`;
   * selected: only the chats in `chats`.
   */
  scope: "all" | "selected";
  /** Chats that always notify, with all their messages (direct or group). */
  chats: string[];
  /** With scope "all": group messages all, only @mentions of you, or none. */
  groups: "all" | "mentions" | "none";
  /** Chats where the assistant may reply without asking. Human-managed. */
  auto_reply_chats: string[];
}

export const DEFAULT_NOTIFICATION_SETTINGS: NotificationSettings = {
  // Off until a person turns it on: the stream carries message texts.
  enabled: false,
  scope: "all",
  chats: [],
  groups: "mentions",
  auto_reply_chats: [],
};

const jidList = (value: unknown): string[] =>
  Array.isArray(value)
    ? [
        ...new Set(
          value
            .filter((v): v is string => typeof v === "string")
            .map((v) => v.trim())
            .filter(Boolean),
        ),
      ]
    : [];

export function normalizeNotificationSettings(
  input: unknown,
): NotificationSettings {
  const v = (input ?? {}) as Record<string, unknown>;
  const d = DEFAULT_NOTIFICATION_SETTINGS;
  return {
    enabled: typeof v.enabled === "boolean" ? v.enabled : d.enabled,
    scope: ["selected", "all"].includes(v.scope as string)
      ? (v.scope as NotificationSettings["scope"])
      : d.scope,
    chats: jidList(v.chats),
    groups: ["all", "mentions", "none"].includes(v.groups as string)
      ? (v.groups as NotificationSettings["groups"])
      : d.groups,
    auto_reply_chats: jidList(v.auto_reply_chats),
  };
}

/** A new incoming message, as sent to subscribers. */
export interface NotificationEvent {
  seq: number;
  messageId: string;
  chatId: string;
  chatName: string;
  isGroup: boolean;
  senderId: string;
  senderName: string | null;
  type: string;
  text: string;
  hasMedia: boolean;
  timestamp: number;
  mentionsMe: boolean;
  autoReplyAllowed: boolean;
}

export interface NotificationCandidate {
  chatId: string;
  /** All JIDs of this chat (LID and phone-number aliases). */
  chatAliases: string[];
  isGroup: boolean;
  mentionsMe: boolean;
}

/** Whether an incoming message passes the notification filter. */
export function shouldNotify(
  m: NotificationCandidate,
  s: NotificationSettings,
): boolean {
  if (!s.enabled) return false;
  if (m.chatAliases.some((jid) => s.chats.includes(jid))) return true;
  if (s.scope === "selected") return false;
  if (!m.isGroup) return true;
  if (s.groups === "all") return true;
  return s.groups === "mentions" && m.mentionsMe;
}

/** Message types that are not conversation (votes, reactions, protocol). */
const SILENT_TYPES = new Set([
  "pollUpdateMessage",
  "reactionMessage",
  "protocolMessage",
  "senderKeyDistributionMessage",
  "messageContextInfo",
  "encReactionMessage",
  "encEventResponseMessage",
  "secretEncryptedMessage",
  "keepInChatMessage",
  "pinInChatMessage",
]);

export interface HubDeps {
  settingsPath: string;
  ownIds: () => string[];
  relatedJids: (jid: string) => string[];
  canonicalJid: (jid: string) => string;
  chatName: (jid: string, aliases: string[]) => string | null;
  contactName: (jid: string) => string | null;
}

type Listener = (event: NotificationEvent) => void;

/**
 * Turns incoming messages into notification events and hands them to
 * subscribers (the /api/events stream). Keeps the last events so a client
 * that reconnects with Last-Event-ID does not miss any.
 */
export class NotificationHub {
  private settings: NotificationSettings;
  private seq = 0;
  private readonly recent: NotificationEvent[] = [];
  private readonly listeners = new Set<Listener>();

  constructor(
    private readonly deps: HubDeps,
    private readonly keep = 200,
  ) {
    this.settings = this.load();
  }

  getSettings(): NotificationSettings {
    return { ...this.settings };
  }

  /**
   * Update settings. `allowAutoReply` must be true to change
   * auto_reply_chats; callers acting for the model pass false.
   */
  updateSettings(
    patch: Partial<NotificationSettings>,
    { allowAutoReply }: { allowAutoReply: boolean },
  ): NotificationSettings {
    if (!allowAutoReply && "auto_reply_chats" in patch) {
      throw new Error(
        "auto_reply_chats can only be changed in the admin UI, not through the assistant",
      );
    }
    this.settings = normalizeNotificationSettings({
      ...this.settings,
      ...patch,
    });
    try {
      fs.mkdirSync(path.dirname(this.deps.settingsPath), { recursive: true });
      fs.writeFileSync(
        this.deps.settingsPath,
        JSON.stringify(this.settings, null, 2),
      );
    } catch (error) {
      log.warn({ err: error }, "Failed to save notification settings");
    }
    return this.getSettings();
  }

  /** Display name of a chat, for showing settings to people. */
  chatName(jid: string): string {
    const canonical = this.deps.canonicalJid(jid);
    const aliases = [
      ...new Set([jid, canonical, ...this.deps.relatedJids(jid)]),
    ];
    return this.deps.chatName(canonical, aliases) || jid;
  }

  subscribe(listener: Listener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  get subscriberCount(): number {
    return this.listeners.size;
  }

  /** Events after `seq` still in memory, for reconnecting clients. */
  since(seq: number): NotificationEvent[] {
    return this.recent.filter((e) => e.seq > seq);
  }

  /** Feed every message from messages.upsert of type "notify". */
  publish(msg: any): NotificationEvent | null {
    if (!msg?.key || msg.key.fromMe) return null;
    const rawChat = msg.key.remoteJid || "";
    if (!rawChat || rawChat === "status@broadcast") return null;
    if (rawChat.endsWith("@newsletter") || rawChat.endsWith("@broadcast"))
      return null;
    const content = normalizeMessageContent(msg.message);
    if (!content) return null;
    const mapped = mapMessage(msg, MessageIndexStore.serializeMessageId);
    if (SILENT_TYPES.has(mapped.type)) return null;

    const chatId = this.deps.canonicalJid(rawChat);
    const chatAliases = [
      ...new Set([rawChat, chatId, ...this.deps.relatedJids(rawChat)]),
    ];
    const isGroup = rawChat.endsWith("@g.us");
    const own = this.deps.ownIds().map((j) => j.split(":")[0].split("@")[0]);
    const contentObj = (content as Record<string, any>)[mapped.type];
    const mentioned: string[] = contentObj?.contextInfo?.mentionedJid ?? [];
    const mentionsMe = mentioned.some((j) =>
      own.includes(String(j).split(":")[0].split("@")[0]),
    );

    if (
      !shouldNotify({ chatId, chatAliases, isGroup, mentionsMe }, this.settings)
    )
      return null;

    const senderId = isGroup
      ? msg.key.participant || msg.key.participantAlt || ""
      : rawChat;
    const event: NotificationEvent = {
      seq: ++this.seq,
      messageId: mapped.id,
      chatId,
      chatName: this.deps.chatName(chatId, chatAliases) || chatId,
      isGroup,
      senderId,
      senderName: senderId ? this.deps.contactName(senderId) : null,
      type: mapped.type,
      text: mapped.body || "",
      hasMedia: mapped.hasMedia,
      timestamp: mapped.timestamp,
      mentionsMe,
      autoReplyAllowed: chatAliases.some((j) =>
        this.settings.auto_reply_chats.includes(j),
      ),
    };
    this.recent.push(event);
    if (this.recent.length > this.keep) this.recent.shift();
    for (const listener of this.listeners) {
      try {
        listener(event);
      } catch (error) {
        log.warn({ err: error }, "Notification listener failed");
      }
    }
    return event;
  }

  private load(): NotificationSettings {
    try {
      if (fs.existsSync(this.deps.settingsPath)) {
        return normalizeNotificationSettings(
          JSON.parse(fs.readFileSync(this.deps.settingsPath, "utf8")),
        );
      }
    } catch (error) {
      log.warn({ err: error }, "Failed to read notification settings");
    }
    return { ...DEFAULT_NOTIFICATION_SETTINGS };
  }
}
