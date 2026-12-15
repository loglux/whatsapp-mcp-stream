import fs from "fs";
import { normalizeMessageContent } from "baileys";
import { mapMessage } from "../core/mappers.js";
import { MessageIndexStore } from "./message-index-store.js";
import { log } from "../utils/logger.js";
import { writeConfigFile } from "../utils/media-paths.js";

/**
 * Which incoming messages become notifications. Kept in its own file
 * (NOTIFICATIONS_PATH, default <SESSION_DIR>/config/notifications.json) next to the
 * admin settings.
 *
 * `auto_reply_chats` is the list of chats where an assistant may answer on
 * its own. It is changed only by a person (admin UI / REST API), never
 * through MCP tools: otherwise an incoming message could talk the model into
 * adding its sender to the list.
 */
/** The stream every existing client reads: `/api/events` without a name. */
export const MAIN_STREAM = "main";
/** Admin-only pseudo stream that carries every event (the live feed). */
export const ALL_STREAMS = "all";
const STREAM_NAME = /^[a-z0-9][a-z0-9_-]{0,31}$/;
const MAX_STREAMS = 8;

/**
 * Which unpinned chats a named stream takes besides its pinned chats:
 * none; every direct chat; every group message; only group messages that
 * @mention the user.
 */
export type StreamTakes = "none" | "direct" | "groups" | "mentions";

/**
 * A named stream: a separate feed for one assistant (`/api/events?stream=NAME`).
 * Every chat belongs to exactly one stream, so two assistants never get the
 * same message: a pinned chat goes to its stream only; the rest goes to the
 * first enabled stream (by name) whose `takes` fits, else to the main stream.
 */
export interface StreamSettings {
  enabled: boolean;
  /** Pinned chats: always notify this stream, with all their messages. */
  chats: string[];
  takes: StreamTakes;
  /** Chats where the assistant of this stream may reply without asking. Human-managed. */
  auto_reply_chats: string[];
}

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
  /** Named streams for more than one assistant. Human-managed. */
  streams: Record<string, StreamSettings>;
}

export const DEFAULT_NOTIFICATION_SETTINGS: NotificationSettings = {
  // Off until a person turns it on: the stream carries message texts.
  enabled: false,
  scope: "all",
  chats: [],
  groups: "mentions",
  auto_reply_chats: [],
  streams: {},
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

function normalizeStream(input: unknown): StreamSettings {
  const v = (input ?? {}) as Record<string, unknown>;
  return {
    enabled: typeof v.enabled === "boolean" ? v.enabled : true,
    chats: jidList(v.chats),
    takes: ["none", "direct", "groups", "mentions"].includes(v.takes as string)
      ? (v.takes as StreamTakes)
      : "none",
    auto_reply_chats: jidList(v.auto_reply_chats),
  };
}

export function isValidStreamName(name: string): boolean {
  return STREAM_NAME.test(name) && name !== MAIN_STREAM && name !== ALL_STREAMS;
}

export function normalizeNotificationSettings(
  input: unknown,
): NotificationSettings {
  const v = (input ?? {}) as Record<string, unknown>;
  const d = DEFAULT_NOTIFICATION_SETTINGS;
  const rawStreams =
    v.streams && typeof v.streams === "object" && !Array.isArray(v.streams)
      ? (v.streams as Record<string, unknown>)
      : {};
  const streams: Record<string, StreamSettings> = {};
  const pinned = new Set<string>();
  for (const name of Object.keys(rawStreams).sort()) {
    if (!isValidStreamName(name) || Object.keys(streams).length >= MAX_STREAMS)
      continue;
    const stream = normalizeStream(rawStreams[name]);
    // A chat belongs to one stream only: the first stream (by name) keeps it.
    stream.chats = stream.chats.filter((jid) => !pinned.has(jid));
    stream.chats.forEach((jid) => pinned.add(jid));
    streams[name] = stream;
  }
  return {
    enabled: typeof v.enabled === "boolean" ? v.enabled : d.enabled,
    scope: ["selected", "all"].includes(v.scope as string)
      ? (v.scope as NotificationSettings["scope"])
      : d.scope,
    // A chat pinned to a named stream leaves the main stream.
    chats: jidList(v.chats).filter((jid) => !pinned.has(jid)),
    groups: ["all", "mentions", "none"].includes(v.groups as string)
      ? (v.groups as NotificationSettings["groups"])
      : d.groups,
    auto_reply_chats: jidList(v.auto_reply_chats),
    streams,
  };
}

/** A new incoming message, as sent to subscribers. */
export interface NotificationEvent {
  seq: number;
  /** The stream this event belongs to (`main` unless a named stream owns the chat). */
  stream: string;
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

/**
 * Which stream receives a message: the stream the chat is pinned to; else the
 * first enabled named stream whose `takes` fits; else the main stream if its
 * filter lets the message through. Null: nobody gets it.
 */
export function routeMessage(
  m: NotificationCandidate,
  s: NotificationSettings,
): string | null {
  const names = Object.keys(s.streams).sort();
  for (const name of names) {
    const stream = s.streams[name];
    if (m.chatAliases.some((jid) => stream.chats.includes(jid))) {
      return stream.enabled ? name : null;
    }
  }
  for (const name of names) {
    const stream = s.streams[name];
    if (!stream.enabled) continue;
    const fits =
      (stream.takes === "direct" && !m.isGroup) ||
      (stream.takes === "groups" && m.isGroup) ||
      (stream.takes === "mentions" && m.isGroup && m.mentionsMe);
    if (fits) return name;
  }
  return shouldNotify(m, s) ? MAIN_STREAM : null;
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
interface Subscription {
  listener: Listener;
  stream: string;
}

/**
 * Turns incoming messages into notification events and hands them to
 * subscribers (the /api/events stream). Keeps the last events so a client
 * that reconnects with Last-Event-ID does not miss any.
 */
export class NotificationHub {
  private settings: NotificationSettings;
  private seq = 0;
  private readonly recent: NotificationEvent[] = [];
  private readonly listeners = new Set<Subscription>();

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
    if (
      !allowAutoReply &&
      ("auto_reply_chats" in patch || "streams" in patch)
    ) {
      throw new Error(
        "auto_reply_chats and streams can only be changed in the admin UI, not through the assistant",
      );
    }
    this.settings = normalizeNotificationSettings({
      ...this.settings,
      ...patch,
    });
    try {
      writeConfigFile(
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

  /**
   * Receive the events of one stream (`all`: every stream, for the admin live
   * feed).
   */
  subscribe(listener: Listener, stream: string = MAIN_STREAM): () => void {
    const subscription = { listener, stream };
    this.listeners.add(subscription);
    return () => this.listeners.delete(subscription);
  }

  get subscriberCount(): number {
    return this.listeners.size;
  }

  /** Whether `name` is the main stream, `all`, or a configured named stream. */
  hasStream(name: string): boolean {
    return (
      name === MAIN_STREAM ||
      name === ALL_STREAMS ||
      Object.prototype.hasOwnProperty.call(this.settings.streams, name)
    );
  }

  /** Events after `seq` still in memory, for reconnecting clients. */
  since(seq: number, stream: string = MAIN_STREAM): NotificationEvent[] {
    return this.recent.filter(
      (e) => e.seq > seq && (stream === ALL_STREAMS || e.stream === stream),
    );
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

    const stream = routeMessage(
      { chatId, chatAliases, isGroup, mentionsMe },
      this.settings,
    );
    if (stream === null) return null;
    const replyList =
      stream === MAIN_STREAM
        ? this.settings.auto_reply_chats
        : (this.settings.streams[stream]?.auto_reply_chats ?? []);

    const senderId = isGroup
      ? msg.key.participant || msg.key.participantAlt || ""
      : rawChat;
    const event: NotificationEvent = {
      seq: ++this.seq,
      stream,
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
      autoReplyAllowed: chatAliases.some((j) => replyList.includes(j)),
    };
    this.recent.push(event);
    if (this.recent.length > this.keep) this.recent.shift();
    for (const { listener, stream: wanted } of this.listeners) {
      if (wanted !== ALL_STREAMS && wanted !== event.stream) continue;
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
