import fs from "fs";
import path from "path";
import os from "node:os";
import { fetchRemoteMedia } from "../utils/safe-fetch.js";
import {
  getSessionDir,
  resolveConfigFilePath,
  resolveReadableMediaPath,
} from "../utils/media-paths.js";
import { fileTypeFromBuffer } from "file-type";
import { log } from "../utils/logger.js";
import { mapContact, mapMessage, mapStoredMessage } from "../core/mappers.js";
import {
  ResolvedContact,
  SimpleChat,
  SimpleContact,
  SimpleMessage,
} from "../core/types.js";
import {
  AdminChat,
  StoredGroupParticipant,
  StoredMedia,
  StoredMessage,
} from "../storage/message-store.js";
import { StoreService } from "../providers/store/store-service.js";
import {
  BaileysClient,
  BaileysLogEvent,
} from "../providers/wa/baileys-client.js";
import { mediaFileName } from "../utils/media-file-name.js";
import { decodeMediaSource, findMedia } from "../core/media-content.js";
import {
  summariseReactions,
  type ReactionSummary,
} from "../core/reaction-summary.js";
import { rebuildSentMessage } from "../core/retry-message.js";
import { WhatsAppSync } from "./whatsapp-sync.js";
import { GroupAuditEngine } from "./group-audit.js";
import { IdempotencyManager } from "./idempotency-manager.js";
import { MessageIndexStore } from "./message-index-store.js";
import { JidResolver } from "./jid-resolver.js";
import { RecoveryManager } from "./recovery-manager.js";
import { withTimeout } from "../utils/with-timeout.js";
import { clearAuthState } from "../utils/auth-state-dir.js";
import {
  buildExtendedPollMessage,
  needsExtendedPoll,
  selectableCount,
  type ExtendedPollSpec,
} from "../core/poll-builder.js";
import { rotateFile, rotationLimitsFromEnv } from "../utils/log-rotation.js";
import {
  attachCallerNames,
  attachGroupNotificationNames,
} from "./group-notification-names.js";
import {
  RawStanzaLog,
  rawStanzaLogEnabled,
  rawStanzaLogPath,
} from "./raw-stanza-log.js";
import { AutoDownloadManager } from "./auto-download-manager.js";
import { StorageWriter } from "./storage-writer.js";
import { ContactPresenter } from "./contact-presenter.js";
import { PollArchive } from "./poll-archive.js";
import { EventArchive } from "./event-archive.js";
import { MessageScheduler } from "./message-scheduler.js";
import { describeRejection, SendAckTracker } from "./send-ack-tracker.js";
import { NotificationHub } from "./notifications.js";
import { applyMentionTokens, resolveMentions } from "../core/mentions.js";
import { combineUnread, pickUnreadMessages } from "../core/unread-digest.js";
import {
  buildQuotedFromStored,
  checkDeletable,
  checkEditable,
  messageTimestampSeconds,
  parseMessageRef,
  pickRecentMessages,
} from "../core/quoted-message.js";

import {
  ALL_WA_PATCH_NAMES,
  DisconnectReason,
  downloadMediaMessage,
  generateWAMessageFromContent,
  type WAMessage,
  type WAMessageKey,
} from "baileys";

export interface DownloadedMedia {
  data: Buffer;
  mimetype: string;
  filename?: string;
  filesize?: number;
}

/** How many recent messages mark_read covers when no ids are given. */
const MARK_READ_RECENT_LIMIT = 20;

type PollTally = NonNullable<ReturnType<PollArchive["getResults"]>>;

type EventAnswers = NonNullable<ReturnType<EventArchive["getResponses"]>>;

type AdminMessage = StoredMessage & {
  author?: string;
  reactions?: ReactionSummary[];
  quote?: { author: string; text: string };
  poll?: PollTally;
  event?: EventAnswers;
};

export class WhatsAppService {
  private latestQrCode: string | null = null;
  private isAuthenticatedFlag = false;
  private isReadyFlag = false;
  private ownJid: string | null = null;
  private legacySenderBackfilled = false;
  private initializing: Promise<void> | null = null;
  private readonly initializeTimeoutMs: number = (() => {
    const raw = process.env.WA_INITIALIZE_TIMEOUT_MS;
    if (raw === undefined || raw === "") return 120_000;
    const n = Number(raw);
    return Number.isFinite(n) ? Math.max(0, n) : 120_000;
  })();
  private readonly messageIndexStore: MessageIndexStore;
  private lifecycleLock: Promise<void> = Promise.resolve();
  private sessionDir: string;
  private readonly dbPath: string;
  private storeService: StoreService | null = null;
  private client: BaileysClient;
  private sync: WhatsAppSync;
  private readonly eventLogEnabled =
    (process.env.WA_EVENT_LOG || "").toLowerCase() === "1";
  private readonly eventStreamEnabled =
    (process.env.WA_EVENT_STREAM || "").toLowerCase() === "1";
  private readonly eventStreamPath =
    process.env.WA_EVENT_STREAM_PATH || "/app/wa-events.log";
  private eventStreamWriter: fs.WriteStream | null = null;
  private rawStanzaLog: RawStanzaLog | null = null;
  private eventStreamBytes = 0;
  private readonly logRotation = rotationLimitsFromEnv();
  private groupAudit: GroupAuditEngine;
  private idempotency: IdempotencyManager;
  private jidResolver: JidResolver;
  private recovery: RecoveryManager;
  private autoDownload!: AutoDownloadManager;
  private storage!: StorageWriter;
  private contactPresenter!: ContactPresenter;
  private readonly pollArchive: PollArchive;
  private readonly eventArchive: EventArchive;
  readonly scheduler: MessageScheduler;
  readonly notifications: NotificationHub;
  private readonly sendAcks = new SendAckTracker();
  /** How long a send waits for WhatsApp's server ack (0 disables). */
  private readonly sendAckTimeoutMs = Number(
    process.env.WA_SEND_ACK_TIMEOUT_MS ?? 3000,
  );

  constructor() {
    const baseDir = getSessionDir();
    this.sessionDir = baseDir;
    this.dbPath =
      process.env.DB_PATH || path.join(this.sessionDir, "store.sqlite");
    this.messageIndexStore = new MessageIndexStore({
      maxIndexSize: Math.max(
        1000,
        Number(process.env.WA_MESSAGE_INDEX_MAX) || 20000,
      ),
      maxKeyIndexSize: Math.max(
        1000,
        Number(process.env.WA_MESSAGE_KEY_INDEX_MAX) || 20000,
      ),
    });
    this.client = new BaileysClient(this.sessionDir, (event) =>
      this.handleBaileysLogEvent(event),
    );
    this.initStoreService();
    this.storeService?.deleteExpiredIdempotencyRecords();
    this.jidResolver = new JidResolver(this.storeService);
    this.storage = new StorageWriter({
      storeService: this.storeService,
      getOwnJid: () => this.ownJid,
    });
    this.contactPresenter = new ContactPresenter({
      storeService: this.storeService,
      jidResolver: this.jidResolver,
    });
    const getOwnAccount = () => {
      const account = this.getSocketOptional()?.user;
      const accountId = account?.id || account?.lid;
      return {
        id: accountId ?? this.ownJid,
        lid: account?.lid,
        name: accountId ? account?.name : undefined,
      };
    };
    this.pollArchive = new PollArchive(
      this.storeService,
      this.jidResolver,
      this.contactPresenter,
      getOwnAccount,
    );
    this.eventArchive = new EventArchive(
      this.storeService,
      this.jidResolver,
      this.contactPresenter,
      getOwnAccount,
    );
    this.notifications = new NotificationHub({
      settingsPath: resolveConfigFilePath(
        process.env.NOTIFICATIONS_PATH,
        "notifications.json",
      ),
      ownIds: () => {
        const own = getOwnAccount();
        return [own.id, own.lid, this.ownJid].filter((id): id is string =>
          Boolean(id),
        );
      },
      relatedJids: (jid) => this.jidResolver.getRelatedJids(jid),
      canonicalJid: (jid) => this.jidResolver.resolveCanonicalChatId(jid),
      chatName: (jid, aliases) =>
        this.contactPresenter.getBestChatName(aliases, jid, null),
      contactName: (jid) => this.contactPresenter.getBestContactName(jid),
    });
    const store = this.storeService;
    this.scheduler = new MessageScheduler(
      {
        store: {
          insertScheduledMessage: (job) => store?.insertScheduledMessage(job),
          getScheduledMessage: (id) => store?.getScheduledMessage(id) ?? null,
          listScheduledMessages: (statuses, limit) =>
            store?.listScheduledMessages(statuses, limit) ?? [],
          transitionScheduledMessage: (id, from, to, fields, now) =>
            store?.transitionScheduledMessage(id, from, to, fields, now) ??
            false,
        },
        isReady: () => this.isReady(),
        send: async (job, idempotencyKey) => {
          const sent = await this.sendMessageWithOptions(
            job.chat_jid,
            job.text,
            {
              idempotencyKey,
              replyTo: job.reply_to,
              mentions: job.mentions_json
                ? JSON.parse(job.mentions_json)
                : null,
            },
          );
          return sent?.key?.remoteJid && sent?.key?.id
            ? `${sent.key.remoteJid}:${sent.key.id}`
            : null;
        },
      },
      {
        maxDelayMs:
          Number(process.env.WA_SCHEDULE_MAX_DELAY_MS) || 60 * 60 * 1000,
        tickMs: Number(process.env.WA_SCHEDULE_TICK_MS) || 30_000,
      },
    );
    this.autoDownload = new AutoDownloadManager(
      {
        storeService: this.storeService,
        downloadMedia: (messageId: string) => this.downloadMedia(messageId),
      },
      {
        // Read on every message: the admin UI settings are applied to the
        // environment after this service has been constructed.
        enabled: () =>
          ["true", "1"].includes(
            (process.env.AUTO_DOWNLOAD_MEDIA || "").toLowerCase(),
          ),
        maxBytes: () =>
          (Number(process.env.AUTO_DOWNLOAD_MAX_MB) || 0) * 1024 * 1024,
        concurrency: Number(process.env.WA_AUTO_DOWNLOAD_CONCURRENCY) || 3,
        maxQueued: Number(process.env.WA_AUTO_DOWNLOAD_QUEUE_MAX) || 200,
      },
    );
    this.sync = new WhatsAppSync(
      this.storeService,
      () => this.getSocketOptional(),
      (chat: any) => this.normalizeChatRecord(chat),
      (msg: any) => this.trackMessage(msg),
      (chat: any, unreadMode?: "absolute" | "delta") =>
        this.storage.upsertChat(chat, unreadMode),
      (msg: WAMessage) => this.archiveMessage(msg, "history"),
      () => this.getChatCount(),
    );
    this.groupAudit = new GroupAuditEngine({
      storeService: this.storeService,
      listGroups: (limit, refresh) => this.listGroups(limit, refresh),
      getGroupInfo: (jid) => this.getGroupInfo(jid),
      resolveCanonicalChatId: (jid) =>
        this.jidResolver.resolveCanonicalChatId(jid),
      getRelatedJids: (jid) => this.jidResolver.getRelatedJids(jid),
      normalizeJid: (jid) => JidResolver.normalizeJid(jid),
      normalizePnNumber: (jid) => JidResolver.normalizePnNumber(jid),
      getContactSummary: (jid) => this.contactPresenter.getContactSummary(jid),
    });
    this.idempotency = new IdempotencyManager(this.storeService, {
      sendDedupWindowMs: Number(process.env.WA_SEND_DEDUP_WINDOW_MS) || 45000,
      idempotencyTtlMs: Number(process.env.WA_IDEMPOTENCY_TTL_MS) || 86400000,
    });
    this.recovery = new RecoveryManager(
      {
        withLifecycleLock: (fn) => this.withLifecycleLock(fn),
        destroyInternal: () => this.destroyInternal(),
        initializeWithinLifecycleLock: () =>
          this.initializeWithinLifecycleLock(),
        forceResync: () => this.forceResync(),
        restart: () => this.restart(),
        isReady: () => this.isReadyFlag,
      },
      {
        syncRecoveryCooldownMs: Math.max(
          30000,
          Number(process.env.WA_SYNC_RECOVERY_COOLDOWN_MS) || 300000,
        ),
        syncRecoveryWindowMs: Math.max(
          60000,
          Number(process.env.WA_SYNC_RECOVERY_WINDOW_MS) || 900000,
        ),
        syncSoftRecoveryLimit: Math.max(
          1,
          Number(process.env.WA_SYNC_SOFT_RECOVERY_LIMIT) || 2,
        ),
        disconnectRecoveryDelayMs: Math.max(
          5000,
          Number(process.env.WA_DISCONNECT_RECOVERY_DELAY_MS) || 30000,
        ),
        disconnectRecoveryRestartCodes: String(
          process.env.WA_DISCONNECT_RECOVERY_RESTART_CODES || "428",
        )
          .split(",")
          .map((value) => Number(value.trim()))
          .filter((value) => Number.isFinite(value)),
        resyncReconnectEnabled:
          (process.env.WA_RESYNC_RECONNECT || "1").toLowerCase() === "1",
        resyncReconnectDelayMs: Number(
          process.env.WA_RESYNC_RECONNECT_DELAY_MS || 15000,
        ),
        readinessGraceMs: Math.max(
          30000,
          Number(process.env.WA_READINESS_GRACE_MS) || 180000,
        ),
      },
    );
  }

  private initStoreService(): void {
    if (this.storeService) return;
    this.storeService = new StoreService(this.dbPath);
  }

  private handleBaileysLogEvent(event: BaileysLogEvent): void {
    const message = String(event.message || "");
    const payloadText =
      event.payload && typeof event.payload === "object"
        ? JSON.stringify(event.payload)
        : "";
    const combined = `${message} ${payloadText}`.toLowerCase();

    if (
      combined.includes("failed to sync state from version") ||
      (combined.includes("failed to find key") &&
        combined.includes("decode mutation"))
    ) {
      this.recovery.scheduleSyncRecovery(message);
    }
  }

  private archiveMessage(message: WAMessage, source?: string): void {
    this.storage.upsertMessage(message, source);
    this.pollArchive.ingestMessage(message);
    this.eventArchive.ingestMessage(message);
  }

  private getCachedGroupInfo(groupJid: string): any | null {
    if (!this.storeService) return null;
    const meta = this.storeService.getGroupMeta(groupJid);
    if (!meta) return null;
    const participants = this.storeService.listGroupParticipants(groupJid);
    return {
      id: meta.jid,
      subject: meta.subject,
      owner: meta.owner,
      subjectOwner: meta.subject_owner,
      size: meta.size,
      creation: meta.creation,
      desc: meta.desc,
      participants: participants.map((p: StoredGroupParticipant) => {
        const contact = this.contactPresenter.getContactSummary(
          p.participant_jid,
        );
        return {
          id: p.participant_jid,
          admin: p.admin,
          ...contact,
        };
      }),
    };
  }

  private normalizeChatRecord(chat: any): any | null {
    if (!chat) return null;
    if (!chat.id && chat.jid) {
      return { ...chat, id: chat.jid };
    }
    return chat;
  }

  private trackMessage(msg: any): void {
    this.messageIndexStore.add(msg);
    this.jidResolver.storeLidMappingFromKey(msg?.key);
  }

  private clearAuthStateKeepingHistory(): void {
    try {
      const removed = clearAuthState(this.sessionDir, this.dbPath);
      log.warn(
        { removed: removed.length, dbPath: this.dbPath },
        "Cleared WhatsApp auth state; message history kept",
      );
    } catch (error) {
      log.error({ err: error }, "Failed to clear WhatsApp auth state");
    }
  }

  // Group subjects are otherwise only stored when get_group_info is called,
  // which left list_groups / list_chats showing bare group JIDs.
  private async syncGroupMetadata(sock: any): Promise<void> {
    try {
      const groups = await sock.groupFetchAllParticipating();
      const list = Object.values(groups || {});
      for (const group of list) {
        this.storage.persistGroupMetadata(group);
      }
      log.info({ groups: list.length }, "Synced WhatsApp group metadata");
    } catch (err) {
      log.warn({ err }, "Failed to sync WhatsApp group metadata");
    }
  }

  private chatJidsForKey(key: any): string[] {
    const jids = new Set<string>();
    for (const raw of [key?.remoteJid, key?.remoteJidAlt]) {
      if (typeof raw !== "string" || !raw) continue;
      jids.add(raw);
      for (const related of this.jidResolver.getRelatedJids(raw)) {
        jids.add(related);
      }
    }
    return Array.from(jids);
  }

  executeIdempotentOperation<T>(
    operation: string,
    requestFingerprint: string,
    action: () => Promise<T>,
    options?: { idempotencyKey?: string | null; scopeJid?: string | null },
  ): Promise<T | any> {
    return this.idempotency.executeIdempotent(
      operation,
      requestFingerprint,
      action,
      options,
    );
  }

  private async buildMediaMessage(
    buffer: Buffer,
    mimetype: string,
    filename?: string,
    caption?: string,
    asAudioMessage = false,
  ): Promise<any> {
    if (mimetype.startsWith("image/")) {
      return { image: buffer, mimetype, caption };
    }
    if (mimetype.startsWith("video/")) {
      return { video: buffer, mimetype, caption };
    }
    if (mimetype.startsWith("audio/")) {
      return { audio: buffer, mimetype, ptt: asAudioMessage };
    }
    return {
      document: buffer,
      mimetype,
      fileName: filename || "file",
      caption,
    };
  }

  private async waitForInitializing(): Promise<void> {
    if (!this.initializing) return;
    await withTimeout(
      this.initializing,
      this.initializeTimeoutMs,
      "WhatsApp initialize",
    );
  }

  private async initializeWithinLifecycleLock(): Promise<void> {
    if (this.initializing) {
      log.info(
        "Initialize requested while another initialize is already running",
      );
      await this.waitForInitializing();
      return;
    }

    this.initStoreService();

    this.initializing = (async () => {
      log.info("Initializing WhatsApp client");
      const getCachedMessage = async (key: WAMessageKey) => {
        const chatJids = this.chatJidsForKey(key);
        const found = this.messageIndexStore.getByKey(key, chatJids);
        log.info(
          {
            remoteJid: key?.remoteJid,
            remoteJidAlt: key?.remoteJidAlt,
            id: key?.id,
            fromMe: key?.fromMe,
            chatJids,
            found: Boolean(found),
            matchedJid: found?.key?.remoteJid,
          },
          "getMessage lookup",
        );
        if (found?.message) return found.message;
        // Sent before the last restart: rebuild it from the database.
        const rebuilt =
          this.storeService && key?.id && key.fromMe !== false
            ? rebuildSentMessage(
                this.storeService,
                chatJids.map((chatJid) => `${chatJid}:${key.id}`),
              )
            : undefined;
        if (rebuilt)
          log.info({ id: key.id }, "getMessage served from database");
        return rebuilt;
      };
      await this.client.initialize(getCachedMessage);

      const sock = this.client.getSocket();
      // Server acks for our sends; rejections (e.g. error 479) arrive here.
      (sock as any).ws?.on?.("CB:ack,class:message", (node: any) =>
        this.sendAcks.observe(node),
      );
      const recoverPollVotes = (messages: WAMessage[]) => {
        void this.pollArchive
          .recoverBufferedVotes(messages, sock, getCachedMessage)
          .catch(() =>
            log.warn("Failed to recover buffered WhatsApp poll votes"),
          );
        void this.pollArchive
          .recoverAddedOptions(messages, sock, getCachedMessage)
          .catch((err) =>
            log.warn({ err }, "Failed to read added WhatsApp poll options"),
          );
      };
      log.info("WhatsApp client initialized; wiring socket events");
      log.info(
        {
          eventLogEnabled: this.eventLogEnabled,
          eventStreamEnabled: this.eventStreamEnabled,
          eventStreamPath: this.eventStreamPath,
        },
        "WhatsApp event debug config",
      );

      if (this.eventLogEnabled || this.eventStreamEnabled) {
        if (this.eventStreamEnabled) {
          try {
            fs.writeFileSync(this.eventStreamPath, "", { flag: "a" });
          } catch (err) {
            log.warn({ err }, "Failed to touch WhatsApp event stream file");
          }
        }
        const originalEmit = sock.ev.emit.bind(sock.ev);
        sock.ev.emit = ((event: string, ...args: any[]) => {
          if (this.eventStreamEnabled) {
            this.writeEventStream(event, args);
          }
          if (this.eventLogEnabled) {
            const summary = this.summarizeEventPayload(event, args);
            log.info({ event, ...summary }, "WhatsApp event (raw)");
          }
          return originalEmit(event, ...args);
        }) as typeof sock.ev.emit;
      }

      if (this.eventStreamEnabled) {
        try {
          this.openEventStream();
          log.info(
            { path: this.eventStreamPath },
            "WhatsApp event stream capture enabled",
          );
        } catch (err) {
          log.warn({ err }, "Failed to enable WhatsApp event stream capture");
        }
      }

      if (rawStanzaLogEnabled()) {
        try {
          this.rawStanzaLog?.close();
          this.rawStanzaLog = new RawStanzaLog(rawStanzaLogPath());
          this.rawStanzaLog.attach(sock.ws);
          log.info(
            { path: rawStanzaLogPath() },
            "Raw WhatsApp packet capture enabled (groups, participants, notifications)",
          );
        } catch (err) {
          log.warn({ err }, "Failed to enable raw WhatsApp packet capture");
        }
      }

      // Baileys drops the author's name from group notifications; keep it.
      if (sock.ws) {
        attachGroupNotificationNames(sock.ws, (jid, name) =>
          this.storage.learnName(jid, name, "group-notification"),
        );
        attachCallerNames(sock.ws, (jid, name) =>
          this.storage.learnName(jid, name, "call"),
        );
      }

      sock.ev.on("connection.update", (update: any) => {
        const { connection, lastDisconnect, qr } = update;

        if (connection) {
          log.info({ connection }, "WhatsApp connection update");
        }
        this.logEvent("connection.update", {
          connection,
          hasQr: Boolean(qr),
          isOnline: update?.isOnline,
          receivedPendingNotifications: update?.receivedPendingNotifications,
          statusCode: lastDisconnect?.error?.output?.statusCode,
          reason: lastDisconnect?.error?.message,
        });

        if (qr) {
          this.latestQrCode = qr;
          log.info("QR code received.");
        }

        if (connection === "open") {
          this.isAuthenticatedFlag = true;
          this.isReadyFlag = true;
          this.latestQrCode = null;
          const userId = sock?.user?.id;
          if (typeof userId === "string" && userId.length > 0) {
            this.ownJid = JidResolver.normalizeJid(userId);
            if (!this.legacySenderBackfilled && this.storeService) {
              const changed = this.storeService.backfillLegacySender(
                this.ownJid,
              );
              this.legacySenderBackfilled = true;
              if (changed > 0) {
                log.info(
                  { updated: changed, ownJid: this.ownJid },
                  "Backfilled legacy 'me' sender entries to real JID",
                );
              }
            }
          }
          this.recovery.markConnectionOpen();
          log.info("WhatsApp connection opened.");
          void this.syncGroupMetadata(sock);
          this.sync.scheduleWarmup(() => this.forceResync());
        }

        if (connection === "close") {
          this.isReadyFlag = false;
          this.isAuthenticatedFlag = false;
          const statusCode = lastDisconnect?.error?.output?.statusCode;
          const reason = lastDisconnect?.error?.message;
          const reasonText = reason ? String(reason) : "";
          this.recovery.markDisconnect(
            reasonText ||
              (typeof statusCode === "number" ? String(statusCode) : null),
          );
          if (
            statusCode === DisconnectReason.connectionReplaced ||
            reasonText.toLowerCase().includes("conflict") ||
            reasonText.toLowerCase().includes("replaced")
          ) {
            this.recovery.markSessionReplaced();
          }
          log.warn({ statusCode, reason }, "WhatsApp connection closed.");
          // Skip reconnect watchdog for closes we caused ourselves via destroyInternal().
          // Those fires would re-schedule a watchdog that then kills the freshly-created
          // socket (e.g. one waiting for QR scan), producing an infinite 30s reconnect loop.
          if (reasonText !== "Client destroyed") {
            this.recovery.scheduleDisconnectRecovery(statusCode, reasonText);
          }
          if (statusCode === DisconnectReason.loggedOut) {
            log.warn("WhatsApp logged out. Clearing auth state.");
            this.clearAuthStateKeepingHistory();
            this.recovery
              .reconnect()
              .catch((err) =>
                log.error({ err }, "Failed to reconnect WhatsApp"),
              );
          } else {
            // Any close that is not an explicit loggedOut is treated as
            // transient: reconnect using the EXISTING credentials.
            //
            // This previously had an extra branch that wiped sessionDir when
            // the reason string contained "Connection Failure". Baileys emits
            // that text for ordinary server-side conditions (503
            // unavailableService, 428 connectionClosed, 408 connectionLost),
            // so a brief WhatsApp outage deleted creds.json and every pre-key
            // and forced a QR re-scan. The `statusCode === 401` half of that
            // condition was unreachable: DisconnectReason.loggedOut IS 401 and
            // is already handled above.
            //
            // Credentials are now cleared only on a real loggedOut, and by the
            // explicit logout() method.
            this.recovery
              .reconnect()
              .catch((err) =>
                log.error({ err }, "Failed to reconnect WhatsApp"),
              );
          }
        }
      });

      sock.ev.on("messages.upsert", (ev: any) => {
        this.logEvent("messages.upsert", {
          type: ev?.type,
          count: Array.isArray(ev?.messages) ? ev.messages.length : 0,
          jids: Array.isArray(ev?.messages)
            ? ev.messages.map((m: any) => m?.key?.remoteJid).filter(Boolean)
            : [],
          ids: Array.isArray(ev?.messages)
            ? ev.messages.map((m: any) => m?.key?.id).filter(Boolean)
            : [],
        });
        if (!ev?.messages) return;
        for (const msg of ev.messages) {
          // A send WhatsApp rejected was never delivered; its own-message
          // echo can arrive after the rejection, so skip it here.
          if (msg?.key?.fromMe && this.sendAcks.wasRejected(msg.key.id)) {
            continue;
          }
          this.trackMessage(msg);
          this.archiveMessage(msg, ev?.type);
          const jid = msg?.key?.remoteJid;
          if (jid) {
            this.storage.upsertChat({
              id: jid,
              conversationTimestamp: msg?.messageTimestamp,
            });
          }
          this.autoDownload.maybeProcess(msg);
          if (ev.type === "notify") {
            this.notifications.publish(msg);
          }
        }
        recoverPollVotes(ev.messages);
      });

      sock.ev.on("groups.upsert", (groups: any[]) => {
        for (const group of groups || []) {
          this.storage.persistGroupMetadata(group);
        }
      });

      sock.ev.on("groups.update", (updates: any[]) => {
        for (const update of updates || []) {
          this.storage.mergeGroupMetadataUpdate(update);
        }
      });

      sock.ev.on("messages.update", (updates: any[]) => {
        this.logEvent("messages.update", {
          count: Array.isArray(updates) ? updates.length : 0,
        });
        if (!updates) return;
        for (const update of updates) {
          if (update?.key) {
            this.pollArchive.ingestVotes(
              update.key,
              update.update?.pollUpdates,
            );
            this.eventArchive.ingestResponses(
              update.key,
              update.update?.eventResponses,
            );
          }
          const key =
            update?.key?.remoteJid && update?.key?.id
              ? `${update.key.remoteJid}:${update.key.id}`
              : null;
          const merged = key
            ? this.messageIndexStore.updateById(key, (existing) => ({
                ...existing,
                ...update.update,
                message: {
                  ...(existing.message || {}),
                  ...(update.update?.message || {}),
                },
              }))
            : undefined;
          if (merged) {
            if (update.update?.message) {
              this.storage.updateMessageContent(merged);
            }
          } else if (update?.update?.message && update?.key?.remoteJid) {
            const synthetic = {
              key: update.key,
              message: update.update.message,
              messageTimestamp:
                update.update?.messageTimestamp ??
                update.update?.timestamp ??
                0,
            };
            this.storage.updateMessageContent(synthetic);
          }
        }
      });

      sock.ev.on("messages.media-update", (updates: any[]) => {
        this.logEvent("messages.media-update", {
          count: Array.isArray(updates) ? updates.length : 0,
        });
        if (!updates) return;
        for (const update of updates) {
          const key = update?.key;
          const msgId = MessageIndexStore.serializeKeyId(key);
          this.messageIndexStore.updateById(msgId, (existing) => ({
            ...existing,
            media: {
              ...(existing.media || {}),
              ...(update.media || {}),
            },
          }));
        }
      });

      sock.ev.on("messages.reaction", (updates: any[]) => {
        this.logEvent("messages.reaction", {
          count: Array.isArray(updates) ? updates.length : 0,
        });
        if (!updates) return;
        for (const update of updates) {
          const key = update?.key;
          const msgId = MessageIndexStore.serializeKeyId(key);
          const reaction = update?.reaction;
          this.messageIndexStore.updateById(msgId, (existing) => ({
            ...existing,
            reactions: reaction
              ? [...(existing.reactions || []), reaction]
              : existing.reactions,
          }));
          if (this.storeService) {
            try {
              this.storeService.insertMessageReaction(
                msgId,
                JSON.stringify(update),
              );
            } catch (error) {
              log.warn({ err: error }, "Failed to persist message reaction");
            }
          }
        }
      });

      sock.ev.on("message-receipt.update", (updates: any[]) => {
        this.logEvent("message-receipt.update", {
          count: Array.isArray(updates) ? updates.length : 0,
        });
        if (!updates) return;
        for (const update of updates) {
          const key = update?.key;
          const msgId = MessageIndexStore.serializeKeyId(key);
          const receipts = update?.receipt;
          this.messageIndexStore.updateById(msgId, (existing) => ({
            ...existing,
            receipts: receipts
              ? [...(existing.receipts || []), receipts]
              : existing.receipts,
          }));
          if (this.storeService) {
            try {
              this.storeService.insertMessageReceipt(
                msgId,
                JSON.stringify(update),
              );
            } catch (error) {
              log.warn({ err: error }, "Failed to persist message receipt");
            }
          }
        }
      });

      sock.ev.on("messages.delete", (payload: any) => {
        this.logEvent("messages.delete", {
          all: Boolean(payload?.all),
          jid: payload?.jid,
          count: Array.isArray(payload?.keys) ? payload.keys.length : 0,
        });
        if (!payload) return;
        if (payload.all && payload.jid) {
          if (this.storeService) {
            this.storeService.deleteMessagesByChat(payload.jid);
          }
          this.messageIndexStore.deleteByChat(payload.jid);
          return;
        }
        const keys = payload.keys || [];
        for (const key of keys) {
          const jid = key?.remoteJid;
          const id = key?.id;
          if (!jid || !id) continue;
          const msgId = `${jid}:${id}`;
          this.messageIndexStore.deleteByKey(key);
          if (this.storeService) {
            this.storeService.deleteMessageById(msgId);
          }
        }
      });

      sock.ev.on("chats.set", (payload: any) => {
        this.logEvent("chats.set", {
          count: Array.isArray(payload?.chats) ? payload.chats.length : 0,
        });
        this.sync.handleChatsSet(payload);
      });

      sock.ev.on("messages.set", (payload: any) => {
        this.logEvent("messages.set", {
          count: Array.isArray(payload?.messages) ? payload.messages.length : 0,
        });
        this.sync.handleMessagesSet(payload);
        if (Array.isArray(payload?.messages))
          recoverPollVotes(payload.messages);
      });

      sock.ev.on("chats.upsert", (payload: any) => {
        this.logEvent("chats.upsert", {
          count: Array.isArray(payload) ? payload.length : 0,
        });
        this.sync.handleChatsUpsert(payload);
      });

      sock.ev.on("chats.update", (payload: any) => {
        this.logEvent("chats.update", {
          count: Array.isArray(payload) ? payload.length : 0,
        });
        this.sync.handleChatsUpdate(payload);
      });

      sock.ev.on("contacts.upsert", (payload: any) => {
        this.logEvent("contacts.upsert", {
          count: Array.isArray(payload) ? payload.length : 0,
        });
        if (payload && Array.isArray(payload)) {
          log.info({ count: payload.length }, "Contacts upsert");
          for (const contact of payload) {
            this.storage.upsertContact(contact);
            this.jidResolver.storeLidMappingFromContact(contact);
          }
        }
      });

      sock.ev.on("contacts.update", (payload: any) => {
        this.logEvent("contacts.update", {
          count: Array.isArray(payload) ? payload.length : 0,
        });
        if (payload && Array.isArray(payload)) {
          log.info({ count: payload.length }, "Contacts update");
          for (const contact of payload) {
            this.storage.upsertContact(contact);
            this.jidResolver.storeLidMappingFromContact(contact);
          }
        }
      });

      sock.ev.on("lid-mapping.update", (payload: any) => {
        this.logEvent("lid-mapping.update", {
          type: Array.isArray(payload) ? "array" : typeof payload,
        });
        const mappings = Array.isArray(payload) ? payload : [payload];
        for (const item of mappings) {
          if (!item) continue;
          const lid = item?.lid || item?.lidJid || item?.jid || null;
          const pn = item?.pn || item?.pnJid || item?.phoneNumber || null;
          if (lid && pn) {
            this.jidResolver.storeLidMapping(
              String(lid),
              JidResolver.isPnJid(String(pn))
                ? String(pn)
                : `${pn}@s.whatsapp.net`,
            );
          }
        }
      });

      sock.ev.on("messaging-history.set", (payload: any) => {
        this.logEvent("messaging-history.set", {
          chats: Array.isArray(payload?.chats) ? payload.chats.length : 0,
          contacts: Array.isArray(payload?.contacts)
            ? payload.contacts.length
            : 0,
          messages: Array.isArray(payload?.messages)
            ? payload.messages.length
            : 0,
          isLatest: payload?.isLatest,
          progress: payload?.progress,
          syncType: payload?.syncType,
        });
        this.sync.handleMessagingHistorySet(payload);
        if (Array.isArray(payload?.messages))
          recoverPollVotes(payload.messages);
        const contacts = payload?.contacts;
        if (contacts && Array.isArray(contacts)) {
          for (const contact of contacts) {
            this.storage.upsertContact(contact);
            this.jidResolver.storeLidMappingFromContact(contact);
          }
        }
      });
    })().finally(() => {
      this.initializing = null;
      log.info("Initialize flow settled");
    });

    await this.waitForInitializing();
  }

  async initialize(): Promise<void> {
    await this.withLifecycleLock(async () => {
      await this.initializeWithinLifecycleLock();
    });
    this.scheduler.start();
  }

  /**
   * Schedule a text message. reply_to and mentions are checked now, so
   * mistakes surface at once rather than at send time; they are resolved
   * again when the message is sent.
   */
  async scheduleMessage(input: {
    chatJid: string;
    text: string;
    sendAt: Date;
    replyTo?: string | null;
    mentions?: string[] | null;
  }) {
    const normalized = this.jidResolver.resolveLookupJid(input.chatJid);
    if (input.replyTo) this.resolveQuotedMessage(input.replyTo, normalized);
    if (input.mentions?.length) {
      await this.prepareMentions(normalized, input.text, input.mentions);
    }
    return this.scheduler.schedule({ ...input, chatJid: normalized });
  }

  async forceResync(): Promise<void> {
    await this.withLifecycleLock(async () => {
      await this.sync.forceResync(async () => {
        const sock = this.getSocketOptional();
        if (sock?.authState?.keys?.set) {
          const resetMap: Record<string, null> = {};
          for (const name of ALL_WA_PATCH_NAMES) {
            resetMap[name] = null;
          }
          await sock.authState.keys.set({
            "app-state-sync-version": resetMap,
          });
          log.info("Force resync: reset app state versions");
        }
        if (sock?.authState?.creds) {
          sock.authState.creds.accountSyncCounter = 0;
          sock.ev.emit("creds.update", { accountSyncCounter: 0 });
          log.info("Force resync: reset account sync counter");
        }
      });
      await this.destroyInternal();
      await this.initializeWithinLifecycleLock();
      this.recovery.ensureReconnectAfterResync();
    });
  }

  async destroy(): Promise<void> {
    this.scheduler.stop();
    await this.withLifecycleLock(async () => {
      await this.destroyInternal();
    });
  }

  async restart(): Promise<void> {
    await this.withLifecycleLock(async () => {
      await this.destroyInternal();
      await this.initializeWithinLifecycleLock();
    });
  }

  async logout(): Promise<void> {
    await this.withLifecycleLock(async () => {
      await this.destroyInternal();
      this.clearAuthStateKeepingHistory();
    });
  }

  isAuthenticated(): boolean {
    return this.isAuthenticatedFlag;
  }

  isReady(): boolean {
    return this.isReadyFlag;
  }

  getLatestQrCode(): string | null {
    return this.latestQrCode;
  }

  getOwnJid(): string | null {
    return this.ownJid;
  }

  getSyncStats(): {
    chatCount: number;
    messageCount: number;
    lastHistorySyncAt: number | null;
    lastChatsSyncAt: number | null;
    lastMessagesSyncAt: number | null;
    warmupAttempts: number;
    warmupInProgress: boolean;
  } {
    const chatCount = this.getChatCount();
    const messageCount = this.messageIndexStore.messageCount;
    const syncStats = this.sync.getStats();
    return {
      chatCount,
      messageCount,
      lastHistorySyncAt: syncStats.lastHistorySyncAt,
      lastChatsSyncAt: syncStats.lastChatsSyncAt,
      lastMessagesSyncAt: syncStats.lastMessagesSyncAt,
      warmupAttempts: syncStats.warmupAttempts,
      warmupInProgress: syncStats.warmupInProgress,
    };
  }

  getHealthStatus(): {
    ok: boolean;
    reason: string;
    ready: boolean;
    authenticated: boolean;
    chatCount: number;
    lastDisconnectAt: number | null;
    lastRecoveryAt: number | null;
    syncRecoveryInProgress: boolean;
  } {
    const now = Date.now();
    const chatCount = this.getChatCount();
    const stats = this.recovery.getStats();
    const graceMs = this.recovery.readinessGraceMs;
    const recoveringRecently =
      stats.syncRecoveryInProgress ||
      (stats.lastRecoveryAt !== null && now - stats.lastRecoveryAt <= graceMs);
    const disconnectedRecently =
      stats.lastDisconnectAt !== null &&
      now - stats.lastDisconnectAt <= graceMs;

    const base = {
      ready: this.isReadyFlag,
      authenticated: this.isAuthenticatedFlag,
      chatCount,
      lastDisconnectAt: stats.lastDisconnectAt,
      lastRecoveryAt: stats.lastRecoveryAt,
      syncRecoveryInProgress: stats.syncRecoveryInProgress,
    };

    if (this.isReadyFlag) {
      return { ok: true, reason: "ready", ...base };
    }
    if (recoveringRecently) {
      return { ok: true, reason: "recovering", ...base };
    }
    if (!this.isAuthenticatedFlag && this.latestQrCode) {
      return { ok: true, reason: "awaiting-qr", ...base };
    }
    if (disconnectedRecently) {
      return { ok: true, reason: "recent-disconnect", ...base };
    }
    return { ok: false, reason: "not-ready", ...base };
  }

  private async withLifecycleLock<T>(fn: () => Promise<T>): Promise<T> {
    let release: () => void;
    const next = new Promise<void>((resolve) => {
      release = resolve;
    });
    const current = this.lifecycleLock;
    this.lifecycleLock = current.then(() => next);
    await current;
    try {
      return await fn();
    } finally {
      release!();
    }
  }

  private async destroyInternal(): Promise<void> {
    log.info("Destroying WhatsApp client internals");
    await this.client.destroy();
    if (this.eventStreamWriter) {
      try {
        this.eventStreamWriter.end();
      } catch {
        // ignore
      }
      this.eventStreamWriter = null;
    }
    this.rawStanzaLog?.close();
    this.rawStanzaLog = null;
    this.sync.clearWarmupTimer();
    this.isAuthenticatedFlag = false;
    this.isReadyFlag = false;
    this.latestQrCode = null;
    log.info("Finished destroying WhatsApp client internals");
  }

  private logEvent(event: string, payload: Record<string, unknown>): void {
    if (!this.eventLogEnabled) return;
    log.info({ event, ...payload }, "WhatsApp event");
  }

  private summarizeEventPayload(
    event: string,
    args: any[],
  ): Record<string, unknown> {
    const payload = args.length === 1 ? args[0] : args;
    if (Array.isArray(payload)) {
      const itemTypes = Array.from(
        new Set(
          payload.map((item) => (Array.isArray(item) ? "array" : typeof item)),
        ),
      ).slice(0, 5);
      return {
        payloadType: "array",
        arrayLength: payload.length,
        itemTypes,
      };
    }
    if (payload && typeof payload === "object") {
      return {
        payloadType: "object",
        keys: Object.keys(payload).slice(0, 25),
      };
    }
    return {
      payloadType: typeof payload,
      hasPayload: Boolean(payload),
      event,
    };
  }

  private writeEventStream(event: string, args: any[]): void {
    if (!this.eventStreamEnabled || !this.eventStreamWriter) return;
    const payload = args.length === 1 ? args[0] : args;
    try {
      const line = JSON.stringify(
        { ts: Date.now(), event, payload },
        (_key, value) => {
          if (typeof value === "bigint") return value.toString();
          if (value instanceof Buffer) {
            return { __type: "Buffer", length: value.length };
          }
          if (value instanceof Uint8Array) {
            return { __type: "Uint8Array", length: value.length };
          }
          return value;
        },
      );
      const chunk = `${line}\n`;
      this.eventStreamWriter.write(chunk);
      this.eventStreamBytes += Buffer.byteLength(chunk);
      if (this.eventStreamBytes > this.logRotation.maxBytes) {
        const previous = this.eventStreamWriter;
        rotateFile(this.eventStreamPath, this.logRotation.maxFiles);
        this.openEventStream();
        previous.end();
      }
    } catch (err) {
      log.warn({ err, event }, "Failed to write WhatsApp event stream");
    }
  }

  private openEventStream(): void {
    this.eventStreamWriter = fs.createWriteStream(this.eventStreamPath, {
      flags: "a",
    });
    try {
      this.eventStreamBytes = fs.statSync(this.eventStreamPath).size;
    } catch {
      this.eventStreamBytes = 0;
    }
  }

  getConnectionInfo(): {
    sessionReplaced: boolean;
    lastDisconnectReason: string | null;
    lastDisconnectAt: number | null;
    lastRecoveryReason: string | null;
    lastRecoveryAt: number | null;
    syncRecoveryAttempts: number;
    syncRecoveryInProgress: boolean;
  } {
    const stats = this.recovery.getStats();
    return {
      sessionReplaced: stats.sessionReplaced,
      lastDisconnectReason: stats.lastDisconnectReason,
      lastDisconnectAt: stats.lastDisconnectAt,
      lastRecoveryReason: stats.lastRecoveryReason,
      lastRecoveryAt: stats.lastRecoveryAt,
      syncRecoveryAttempts: stats.syncRecoveryAttempts,
      syncRecoveryInProgress: stats.syncRecoveryInProgress,
    };
  }

  getMessageStoreStats(): {
    chats: number;
    messages: number;
    media: number;
    contacts: number;
  } | null {
    if (!this.storeService) return null;
    return this.storeService.stats();
  }

  getChatsPage(
    limit: number,
    offset: number,
    search: string,
  ): { chats: AdminChat[]; total: number } {
    if (!this.storeService) return { chats: [], total: 0 };
    const chats = this.storeService.listChatsForAdmin(limit, offset, search);
    const resolved = chats.map((chat) => {
      const isUnresolved =
        chat.display_name === chat.id ||
        chat.display_name.endsWith("@lid") ||
        chat.display_name.endsWith("@s.whatsapp.net");
      if (!isUnresolved) return chat;
      const related = this.jidResolver.getRelatedJids(chat.id);
      const name = this.contactPresenter.getBestChatName(
        related,
        chat.id,
        null,
      );
      return name ? { ...chat, display_name: name } : chat;
    });
    return {
      chats: resolved,
      total: this.storeService.countChatsForAdmin(search),
    };
  }

  /** One page of a chat for the admin UI; polls and events come with answers. */
  getMessagesPage(
    jid: string,
    limit: number,
    offset: number,
  ): {
    messages: Array<StoredMessage & { poll?: PollTally; event?: EventAnswers }>;
    total: number;
  } {
    if (!this.storeService) return { messages: [], total: 0 };
    const isGroup = jid.endsWith("@g.us");
    const messages = this.storeService
      .listMessagesPage(jid, limit, offset)
      .map((message) => this.describeForAdmin(message, isGroup));
    return { messages, total: this.storeService.countMessages(jid) };
  }

  private describeForAdmin(
    message: StoredMessage,
    isGroup: boolean,
  ): AdminMessage {
    const result: AdminMessage = { ...message };
    const jid = message.chat_jid;
    if (isGroup && !message.from_me) {
      result.author = this.displayName(message.from);
    }
    const reactions = summariseReactions(
      this.storeService?.listReactionEvents(message.id) ?? [],
    );
    if (reactions.length) {
      result.reactions = reactions.map(({ emoji, by }) => ({
        emoji,
        by: by.map((who) => this.displayName(who)),
      }));
    }
    const quote = this.storeService?.getMessageQuote(message.id);
    if (quote) {
      result.quote = {
        author: quote.author ? this.displayName(quote.author) : "",
        text: quote.text,
      };
    }
    if (message.type === "pollCreationMessage") {
      const poll = this.pollArchive.getResults(jid, message.id);
      if (poll) result.poll = poll;
    }
    if (message.type === "eventMessage") {
      const event = this.eventArchive.getResponses(jid, message.id);
      if (event) result.event = event;
    }
    return result;
  }

  /** A name for people; the phone number, or the raw id, when none is known. */
  private displayName(who: string): string {
    if (who === "me") return "You";
    const jid = JidResolver.normalizeJid(who);
    if (jid === JidResolver.normalizeJid(this.ownJid || "")) return "You";
    const name = this.contactPresenter.getBestContactName(jid);
    if (name) return name;
    const mapped = JidResolver.isLidJid(jid)
      ? this.storeService?.getPnForLid(jid)
      : null;
    const phone = mapped?.pnNumber || mapped?.pnJid?.split("@")[0];
    return phone ? `+${phone}` : jid.split("@")[0];
  }

  getAutoDownloadStats(): {
    enabled: boolean;
    inFlight: number;
    queued: number;
  } {
    return this.autoDownload.getStats();
  }

  getRecoveryStats(): ReturnType<RecoveryManager["getStats"]> {
    return this.recovery.getStats();
  }

  getMessageIndexStats(): { messageCount: number; chatCount: number } {
    return {
      messageCount: this.messageIndexStore.messageCount,
      chatCount: this.messageIndexStore.chatCount,
    };
  }

  private getChatCount(): number {
    if (this.storeService) {
      const stats = this.storeService.stats();
      if (stats) return stats.chats;
    }
    return this.messageIndexStore.chatCount;
  }

  async runWarmup(): Promise<{ chatCount: number; messageCount: number }> {
    return this.sync.runWarmup(
      () => this.messageIndexStore.messageCount,
      () => this.forceResync(),
    );
  }

  getSocket(): any {
    return this.client.getSocket();
  }

  private getSocketOptional(): any | null {
    return this.client.getSocketOptional();
  }

  /**
   * Chats with unread messages, newest first, each with its latest unread
   * incoming messages. LID/PN aliases of one chat are merged. Counts come
   * from WhatsApp's own unread state as tracked in the database.
   */
  getUnreadDigest(
    maxChats = 20,
    messagesPerChat = 5,
  ): {
    chats: Array<{
      id: string;
      name: string;
      isGroup: boolean;
      unreadCount: number | null;
      markedUnread: boolean;
      timestamp: number;
      messages: Array<SimpleMessage & { senderName: string | null }>;
    }>;
    totalChats: number;
  } {
    const stored = this.storeService?.listUnreadChats(500) || [];
    const groups = new Map<string, typeof stored>();
    for (const chat of stored) {
      const canonical = this.jidResolver.resolveCanonicalChatId(chat.id);
      groups.set(canonical, [...(groups.get(canonical) || []), chat]);
    }
    const chats = [...groups.entries()].map(([canonical, entries]) => {
      const related = new Set<string>([canonical]);
      for (const e of entries) {
        related.add(e.id);
        for (const j of this.jidResolver.getRelatedJids(e.id)) related.add(j);
      }
      const unread = combineUnread(entries.map((e) => e.unread_count));
      const recent = [...related].flatMap(
        (jid) =>
          this.storeService?.listMessages(jid, messagesPerChat * 4) || [],
      );
      const messages = pickUnreadMessages(recent, unread, messagesPerChat).map(
        (m) => ({
          ...mapStoredMessage(m),
          senderName: this.contactPresenter.getBestContactName(m.from),
        }),
      );
      const isGroup = canonical.endsWith("@g.us");
      const name =
        this.contactPresenter.getBestChatName(
          [...related],
          canonical,
          entries[0].name,
        ) || canonical;
      return {
        id: canonical,
        name,
        isGroup,
        unreadCount: unread > 0 ? unread : null,
        markedUnread: unread < 0,
        timestamp: Math.max(...entries.map((e) => e.timestamp || 0)),
        messages,
      };
    });
    chats.sort((a, b) => b.timestamp - a.timestamp);
    return { chats: chats.slice(0, maxChats), totalChats: chats.length };
  }

  async listChats(
    limit = 20,
    includeLastMessage = true,
    includeSystemMessages = false,
  ): Promise<SimpleChat[]> {
    if (this.storeService) {
      const expandedLimit = Math.max(limit * 5, 50);
      const stored = this.storeService.listChats(expandedLimit);
      if (stored.length > 0) {
        const merged = new Map<string, SimpleChat>();
        for (const chat of stored) {
          if (chat.id === "status@broadcast") {
            continue;
          }
          const canonicalId = this.jidResolver.resolveCanonicalChatId(chat.id);
          const related = this.jidResolver.getRelatedJids(chat.id);
          const lastMessage = includeLastMessage
            ? this.getLastMessageForChat(chat.id)
            : undefined;
          const fallbackName = this.contactPresenter.getBestChatName(
            related,
            canonicalId,
            chat.name,
          );
          const entry: SimpleChat = {
            id: canonicalId,
            name: fallbackName || chat.name,
            isGroup: Boolean(chat.is_group),
            unreadCount: chat.unread_count || 0,
            timestamp: chat.timestamp || 0,
            lastMessage,
          };
          const existing = merged.get(canonicalId);
          if (!existing) {
            merged.set(canonicalId, entry);
            continue;
          }
          const existingTs = existing.timestamp || 0;
          const entryTs = entry.timestamp || 0;
          const bestMessage =
            (existing.lastMessage?.timestamp || 0) >=
            (entry.lastMessage?.timestamp || 0)
              ? existing.lastMessage
              : entry.lastMessage;
          merged.set(canonicalId, {
            ...existing,
            name:
              existing.name && existing.name !== existing.id
                ? existing.name
                : entry.name,
            unreadCount: Math.max(existing.unreadCount, entry.unreadCount),
            timestamp: Math.max(existingTs, entryTs),
            lastMessage: bestMessage,
          });
        }
        const mapped = Array.from(merged.values()).filter(
          (chat) =>
            includeSystemMessages ||
            chat.lastMessage?.type !== "protocolMessage",
        );
        mapped.sort((a, b) => b.timestamp - a.timestamp);
        return mapped.slice(0, limit);
      }
    }

    await this.sync.warmup(() => this.forceResync());
    const chatIds = this.messageIndexStore.chatJids();
    if (chatIds.length > 0) {
      const merged = new Map<string, SimpleChat>();
      for (const jid of chatIds) {
        if (jid === "status@broadcast") {
          continue;
        }
        const canonicalId = this.jidResolver.resolveCanonicalChatId(jid);
        const lastMessage = includeLastMessage
          ? this.getLastMessageForChat(jid)
          : undefined;
        const entry: SimpleChat = {
          id: canonicalId,
          name: canonicalId,
          isGroup: canonicalId.endsWith("@g.us"),
          unreadCount: 0,
          timestamp: lastMessage?.timestamp || 0,
          lastMessage,
        };
        const existing = merged.get(canonicalId);
        if (!existing) {
          merged.set(canonicalId, entry);
          continue;
        }
        const bestMessage =
          (existing.lastMessage?.timestamp || 0) >=
          (entry.lastMessage?.timestamp || 0)
            ? existing.lastMessage
            : entry.lastMessage;
        merged.set(canonicalId, {
          ...existing,
          timestamp: Math.max(existing.timestamp, entry.timestamp),
          lastMessage: bestMessage,
        });
      }
      const mapped = Array.from(merged.values()).filter(
        (chat) =>
          includeSystemMessages || chat.lastMessage?.type !== "protocolMessage",
      );
      mapped.sort((a, b) => b.timestamp - a.timestamp);
      return mapped.slice(0, limit);
    }

    const mapped = chatIds
      .map((jid) => ({
        id: jid,
        name: jid,
        isGroup: jid.endsWith("@g.us"),
        unreadCount: 0,
        timestamp: 0,
        lastMessage: includeLastMessage
          ? this.getLastMessageForChat(jid)
          : undefined,
      }))
      .filter(
        (chat) =>
          includeSystemMessages || chat.lastMessage?.type !== "protocolMessage",
      );
    return mapped.slice(0, limit);
  }

  async listSystemChats(limit = 20): Promise<SimpleChat[]> {
    const chats = await this.listChats(limit * 5, true, true);
    const system = chats.filter(
      (chat) => chat.lastMessage?.type === "protocolMessage",
    );
    return system.slice(0, limit);
  }

  async listGroups(
    limit = 20,
    includeLastMessage = true,
  ): Promise<SimpleChat[]> {
    const chats = await this.listChats(limit * 5, includeLastMessage);
    const groups = chats.filter((chat) => chat.isGroup);
    return groups.slice(0, limit);
  }

  async getChatById(jid: string): Promise<SimpleChat | null> {
    if (this.storeService) {
      const related = this.jidResolver.getRelatedJids(jid);
      const merged = new Map<string, SimpleChat>();
      for (const entry of related) {
        const stored = this.storeService.getChatById(entry);
        if (!stored) continue;
        const canonicalId = this.jidResolver.resolveCanonicalChatId(stored.id);
        const name = this.contactPresenter.getBestChatName(
          related,
          canonicalId,
          stored.name,
        );
        const candidate: SimpleChat = {
          id: canonicalId,
          name: name || stored.name,
          isGroup: Boolean(stored.is_group),
          unreadCount: stored.unread_count || 0,
          timestamp: stored.timestamp || 0,
          lastMessage: this.getLastMessageForChat(canonicalId),
        };
        const existing = merged.get(canonicalId);
        if (!existing) {
          merged.set(canonicalId, candidate);
          continue;
        }
        const existingTs = existing.timestamp || 0;
        const candidateTs = candidate.timestamp || 0;
        merged.set(canonicalId, {
          ...existing,
          name:
            existing.name && existing.name !== existing.id
              ? existing.name
              : candidate.name,
          unreadCount: Math.max(existing.unreadCount, candidate.unreadCount),
          timestamp: Math.max(existingTs, candidateTs),
          lastMessage:
            (existing.lastMessage?.timestamp || 0) >=
            (candidate.lastMessage?.timestamp || 0)
              ? existing.lastMessage
              : candidate.lastMessage,
        });
      }
      const mergedList = Array.from(merged.values());
      if (mergedList.length === 0) return null;
      mergedList.sort((a, b) => b.timestamp - a.timestamp);
      return mergedList[0];
    }

    return null;
  }

  async getMessages(jid: string, limit = 50): Promise<SimpleMessage[]> {
    const related = this.jidResolver.getRelatedJids(jid);
    const perLimit = related.length > 1 ? Math.max(limit * 2, 100) : limit;
    const fromMemory = related.flatMap((entry) =>
      (this.messageIndexStore.listByChat(entry) || []).map((msg) =>
        mapMessage(msg, MessageIndexStore.serializeMessageId),
      ),
    );
    const store = this.storeService;
    const fromDb = store
      ? related.flatMap((entry) =>
          store
            .listMessages(entry, perLimit)
            .map((msg) => mapStoredMessage(msg)),
        )
      : [];

    const merged = new Map<string, SimpleMessage>();
    for (const msg of fromDb) merged.set(msg.id, msg);
    for (const msg of fromMemory) merged.set(msg.id, msg);

    const combined = Array.from(merged.values()).sort(
      (a, b) => a.timestamp - b.timestamp,
    );
    return combined.slice(-limit);
  }

  async exportChat(
    jid: string,
    includeMedia: boolean,
  ): Promise<{
    chat: SimpleChat | null;
    messages: SimpleMessage[];
    media: StoredMedia[];
  }> {
    if (!this.storeService) {
      return { chat: null, messages: [], media: [] };
    }
    const normalized = this.jidResolver.resolveLookupJid(jid);
    const chat = await this.getChatById(normalized);
    const messages = this.storeService
      .listMessagesAll(normalized)
      .map((msg) => mapStoredMessage(msg));
    const media = includeMedia
      ? this.storeService.listMediaByChat(normalized)
      : [];
    return { chat, messages, media };
  }

  async searchMessages(
    query: string,
    limit = 20,
    chatId?: string,
  ): Promise<SimpleMessage[]> {
    const q = query.toLowerCase();
    const results: SimpleMessage[] = [];

    const pushIfMatch = (msg: SimpleMessage) => {
      if (msg.body && msg.body.toLowerCase().includes(q)) {
        results.push(msg);
      }
    };

    const searchRawList = (msgs: any[]) => {
      for (const msg of msgs) {
        pushIfMatch(mapMessage(msg, MessageIndexStore.serializeMessageId));
      }
    };

    if (chatId) {
      const normalized = this.jidResolver.resolveLookupJid(chatId);
      const list = this.messageIndexStore.listByChat(normalized) || [];
      if (list.length > 0) {
        searchRawList(list);
      }
      if (this.storeService) {
        const stored = this.storeService.listMessages(
          normalized,
          Math.max(50, limit * 5),
        );
        for (const msg of stored) {
          pushIfMatch(mapStoredMessage(msg));
        }
      }
    } else {
      const all = Array.from(this.messageIndexStore.messages());
      searchRawList(all);
    }

    if (results.length === 0 && this.storeService && !chatId) {
      const stored = this.storeService.searchMessages(query, limit);
      return stored.map((msg) => mapStoredMessage(msg));
    }

    results.sort((a, b) => b.timestamp - a.timestamp);
    return results.slice(0, limit);
  }

  getPollResults(chatId: string, messageId: string, voter?: string) {
    return this.pollArchive.getResults(chatId, messageId, voter);
  }

  async getMessageById(messageId: string): Promise<SimpleMessage | null> {
    const msg = this.messageIndexStore.getById(messageId);
    if (msg) {
      return mapMessage(msg, MessageIndexStore.serializeMessageId);
    }
    if (this.storeService) {
      const stored = this.storeService.getMessageById(messageId);
      if (stored) {
        return mapStoredMessage(stored);
      }
    }
    return null;
  }

  async getProfilePicUrl(jid: string): Promise<string | null> {
    const socket = this.getSocket();
    try {
      const normalized = this.jidResolver.resolveLookupJid(jid);
      const url = await socket.profilePictureUrl(normalized, "image");
      return url || null;
    } catch {
      return null;
    }
  }

  async getGroupInfo(groupJid: string): Promise<any> {
    const socket = this.getSocket();
    const normalized = this.jidResolver.resolveLookupJid(groupJid);
    try {
      const metadata = await socket.groupMetadata(normalized);
      this.storage.persistGroupMetadata(metadata);
      const participants = Array.isArray(metadata?.participants)
        ? metadata.participants.map((p: any) => {
            const jid = JidResolver.normalizeJid(p?.id || "");
            if (p?.id && (p?.pn || p?.pnJid || p?.phoneNumber)) {
              const pn = p?.pn || p?.pnJid || p?.phoneNumber;
              this.jidResolver.storeLidMappingFromPair(
                String(p.id),
                String(pn),
              );
            }
            const contact = jid
              ? this.contactPresenter.getContactSummary(jid)
              : null;
            return {
              ...p,
              ...(contact || {}),
            };
          })
        : metadata?.participants;
      return {
        ...metadata,
        participants,
      };
    } catch (error: any) {
      if (this.storeService) {
        const cached = this.getCachedGroupInfo(normalized);
        if (cached) {
          return { ...cached, source: "cached" };
        }
      }
      throw error;
    }
  }

  async sendPoll(
    jid: string,
    question: string,
    options: string[],
    settings?: {
      allowMultipleAnswers?: boolean;
      anonymous?: boolean;
      allowAddOption?: boolean;
      maxAnswers?: number;
      endsAt?: Date;
      idempotencyKey?: string | null;
    },
  ): Promise<any> {
    const socket = this.getSocket();
    const normalized = this.jidResolver.resolveLookupJid(jid);
    const spec: ExtendedPollSpec = {
      question,
      options,
      allowMultipleAnswers: settings?.allowMultipleAnswers ?? true,
      anonymous: settings?.anonymous ?? false,
      allowAddOption: settings?.allowAddOption ?? false,
      maxAnswers: settings?.maxAnswers,
      endsAt: settings?.endsAt,
    };
    // Dedup and idempotency work on a text fingerprint of the whole poll.
    const fingerprintText = [
      "poll",
      question,
      ...options,
      `select:${selectableCount(spec)}`,
      spec.anonymous ? "anonymous" : "named",
      spec.allowAddOption ? "open" : "closed",
      `ends:${spec.endsAt?.toISOString() ?? ""}`,
    ].join("\n");
    const idempotencyKey = settings?.idempotencyKey?.trim() || null;
    const requestFingerprint = this.idempotency.buildRequestFingerprint(
      normalized,
      fingerprintText,
    );
    if (idempotencyKey) {
      const stored = this.idempotency.getStoredIdempotentResult(
        "send_poll",
        idempotencyKey,
        requestFingerprint,
      );
      if (stored) return stored;
    }
    const duplicate = this.idempotency.getRecentSendResult(
      normalized,
      fingerprintText,
    );
    if (duplicate) {
      log.warn(
        { jid: normalized, messageId: duplicate.__originalMessageId },
        "Suppressed duplicate WhatsApp poll send request",
      );
      return duplicate;
    }
    const result = await this.idempotency.executeSendWithDedup(
      idempotencyKey ||
        this.idempotency.buildSendDedupKey(normalized, fingerprintText),
      normalized,
      fingerprintText,
      () =>
        this.confirmAccepted(
          needsExtendedPoll(spec)
            ? this.relayExtendedPoll(socket, normalized, spec)
            : socket.sendMessage(normalized, {
                poll: {
                  name: question,
                  values: options,
                  selectableCount: selectableCount(spec),
                },
              }),
        ),
    );
    if (idempotencyKey) {
      this.idempotency.persistIdempotentResult(
        "send_poll",
        idempotencyKey,
        normalized,
        requestFingerprint,
        result,
      );
    }
    return result;
  }

  /**
   * Wait briefly for WhatsApp's server ack of a sent message. A rejected
   * message (e.g. error 479) was never delivered: drop the local copy and
   * throw, so the caller (and the idempotency record) do not report success.
   * Without an ack in time the send is treated as successful.
   */
  private async confirmAccepted<T>(sending: Promise<T>): Promise<T> {
    const result: any = await sending;
    const key = result?.key;
    if (!key?.id || !this.sendAckTimeoutMs) return result;
    const outcome = await this.sendAcks.waitFor(key.id, this.sendAckTimeoutMs);
    if (outcome.ok === false) {
      this.messageIndexStore.deleteByKey(key);
      this.storeService?.deleteMessageById(`${key.remoteJid}:${key.id}`);
      log.warn(
        { jid: key.remoteJid, id: key.id, code: outcome.code },
        "WhatsApp rejected a sent message",
      );
      throw new Error(describeRejection(outcome.code));
    }
    if (outcome.ok === null) {
      log.warn(
        { jid: key.remoteJid, id: key.id },
        "No server ack for a sent message in time; treating it as sent",
      );
    }
    return result;
  }

  getEventResponses(chatId: string, messageId: string) {
    return this.eventArchive.getResponses(chatId, messageId);
  }

  /**
   * Send a WhatsApp event (name, start, optional end, description, location
   * and whether guests may bring others). Baileys generates and remembers
   * the message secret, so responses can be decrypted.
   */
  async sendEvent(
    jid: string,
    event: {
      name: string;
      start: Date;
      end?: Date;
      description?: string;
      location?: string;
      extraGuestsAllowed?: boolean;
    },
    options?: { idempotencyKey?: string | null },
  ): Promise<any> {
    const socket = this.getSocket();
    const normalized = this.jidResolver.resolveLookupJid(jid);
    const fingerprintText = [
      "event",
      event.name,
      event.start.toISOString(),
      event.end?.toISOString() || "",
      event.description || "",
      event.location || "",
      event.extraGuestsAllowed ? "guests" : "no-guests",
    ].join("\n");
    const idempotencyKey = options?.idempotencyKey?.trim() || null;
    const requestFingerprint = this.idempotency.buildRequestFingerprint(
      normalized,
      fingerprintText,
    );
    if (idempotencyKey) {
      const stored = this.idempotency.getStoredIdempotentResult(
        "send_event",
        idempotencyKey,
        requestFingerprint,
      );
      if (stored) return stored;
    }
    const duplicate = this.idempotency.getRecentSendResult(
      normalized,
      fingerprintText,
    );
    if (duplicate) {
      log.warn(
        { jid: normalized, messageId: duplicate.__originalMessageId },
        "Suppressed duplicate WhatsApp event send request",
      );
      return duplicate;
    }
    const result = await this.idempotency.executeSendWithDedup(
      idempotencyKey ||
        this.idempotency.buildSendDedupKey(normalized, fingerprintText),
      normalized,
      fingerprintText,
      () =>
        this.confirmAccepted(
          socket.sendMessage(normalized, {
            event: {
              name: event.name,
              description: event.description,
              startDate: event.start,
              endDate: event.end,
              location: event.location ? { name: event.location } : undefined,
              extraGuestsAllowed: event.extraGuestsAllowed ?? false,
            },
          }),
        ),
    );
    if (idempotencyKey) {
      this.idempotency.persistIdempotentResult(
        "send_event",
        idempotencyKey,
        normalized,
        requestFingerprint,
        result,
      );
    }
    return result;
  }

  // Mirrors Baileys' sendMessage for polls: relayMessage remembers the message
  // secret (so votes decrypt), the poll needs the polltype=creation meta node,
  // and the own-message echo is emitted like emitOwnEvents does.
  private async relayExtendedPoll(
    socket: any,
    jid: string,
    spec: ExtendedPollSpec,
  ): Promise<any> {
    const message = buildExtendedPollMessage(
      spec,
      crypto.getRandomValues(new Uint8Array(32)),
    );
    const fullMsg = generateWAMessageFromContent(jid, message, {
      userJid: socket.user?.id,
    });
    await socket.relayMessage(jid, fullMsg.message, {
      messageId: fullMsg.key.id,
      additionalNodes: [{ tag: "meta", attrs: { polltype: "creation" } }],
    });
    Promise.resolve(socket.upsertMessage?.(fullMsg, "append")).catch((err) =>
      log.warn({ err, jid }, "Failed to emit sent poll locally"),
    );
    return fullMsg;
  }

  async sendMessage(jid: string, message: string): Promise<any> {
    return this.sendMessageWithOptions(jid, message);
  }

  /**
   * Resolve a message reference (`reply_to`, or the target of a reaction)
   * into a message object with a full key, as Baileys needs for `{ quoted }`
   * and `{ react }`. Prefers the raw message from the in-memory index and
   * falls back to the SQLite row. The message must belong to the given chat
   * (LID/PN aliases of that chat count as the same chat).
   */
  resolveQuotedMessage(
    replyTo: string,
    recipientJid: string,
    label = "reply_to",
  ): any {
    const ref = parseMessageRef(replyTo, recipientJid);
    if (!ref) {
      throw new Error(`Invalid ${label} value: ${replyTo}`);
    }
    const quotedChat = JidResolver.normalizeJid(ref.chatJid);
    const related = new Set([
      recipientJid,
      ...this.jidResolver.getRelatedJids(recipientJid),
    ]);
    if (!related.has(quotedChat)) {
      throw new Error(
        `${label} message ${replyTo} belongs to another chat (${quotedChat}), not ${recipientJid}`,
      );
    }
    for (const chatJid of related) {
      const id = `${chatJid}:${ref.keyId}`;
      const raw = this.messageIndexStore.getById(id);
      if (raw?.key?.id && raw?.message) {
        return raw;
      }
      const stored = this.storeService?.getMessageById(id);
      if (stored) {
        return buildQuotedFromStored(stored);
      }
    }
    throw new Error(`${label} message not found: ${replyTo}`);
  }

  /**
   * Mark a chat as read: send read receipts for incoming messages and clear
   * the unread mark on all linked devices (app-state `markChatAsRead`).
   * Without `messageIds` the latest messages of the chat are used. Read
   * receipts follow the account privacy setting (Baileys sends `read-self`
   * when read receipts are off), so senders only see blue ticks if allowed.
   */
  async markChatRead(
    chatJid: string,
    messageIds?: string[],
  ): Promise<{
    chatJid: string;
    receiptsSent: number;
    chatMarkedRead: boolean;
    chatMarkError: string | null;
  }> {
    const socket = this.getSocket();
    const normalized = this.jidResolver.resolveLookupJid(chatJid);
    let targets: any[];
    if (messageIds && messageIds.length > 0) {
      targets = pickRecentMessages(
        messageIds.map((id) =>
          this.resolveQuotedMessage(id, normalized, "message_ids"),
        ),
        messageIds.length,
      );
    } else {
      const related = new Set([
        normalized,
        ...this.jidResolver.getRelatedJids(normalized),
      ]);
      const candidates: any[] = [];
      for (const jid of related) {
        candidates.push(...this.messageIndexStore.listByChat(jid));
        for (const stored of this.storeService?.listMessages(
          jid,
          MARK_READ_RECENT_LIMIT,
        ) || []) {
          candidates.push(buildQuotedFromStored(stored));
        }
      }
      targets = pickRecentMessages(candidates, MARK_READ_RECENT_LIMIT);
    }
    if (targets.length === 0) {
      throw new Error(`No messages found in chat ${normalized}`);
    }

    const incoming = targets.filter((m) => !m.key.fromMe);
    if (incoming.length > 0) {
      await socket.readMessages(incoming.map((m) => m.key));
    }

    const last = targets[targets.length - 1];
    let chatMarkedRead = false;
    let chatMarkError: string | null = null;
    try {
      await socket.chatModify(
        {
          markRead: true,
          lastMessages: [
            {
              key: { ...last.key },
              messageTimestamp: messageTimestampSeconds(last),
            },
          ],
        },
        last.key.remoteJid,
      );
      chatMarkedRead = true;
    } catch (error) {
      chatMarkError = error instanceof Error ? error.message : String(error);
      log.warn(
        { err: error, jid: normalized },
        "Read receipts sent but marking the chat read on linked devices failed",
      );
    }
    for (const jid of new Set([normalized, last.key.remoteJid])) {
      this.storage.markChatRead(jid);
    }
    return {
      chatJid: normalized,
      receiptsSent: incoming.length,
      chatMarkedRead,
      chatMarkError,
    };
  }

  /**
   * Edit the text of one of our own text messages. WhatsApp only accepts
   * edits within EDIT_WINDOW_MS of sending; later edits are refused here
   * instead of being silently dropped by the recipients' apps. The stored
   * copy is updated right away so reads reflect the new text.
   */
  async editMessage(
    chatJid: string,
    messageId: string,
    newText: string,
  ): Promise<any> {
    const normalized = this.jidResolver.resolveLookupJid(chatJid);
    const target = this.resolveQuotedMessage(
      messageId,
      normalized,
      "message_id",
    );
    const check = checkEditable(target, Date.now());
    if (!check.ok) {
      throw new Error(check.reason);
    }
    const key = {
      remoteJid: target.key.remoteJid,
      id: target.key.id,
      fromMe: true,
    };
    const sent = await this.getSocket().sendMessage(normalized, {
      text: newText,
      edit: key,
    });
    const indexId = `${key.remoteJid}:${key.id}`;
    const edited = { editedMessage: { message: { conversation: newText } } };
    const merged = this.messageIndexStore.updateById(indexId, (existing) => ({
      ...existing,
      message: { ...(existing.message || {}), ...edited },
    }));
    this.storage.updateMessageContent(
      merged || {
        key: { ...key },
        message: { conversation: newText },
        messageTimestamp: messageTimestampSeconds(target),
      },
    );
    return sent;
  }

  /**
   * Delete one of our own messages for everyone. Refused for other people's
   * messages and outside WhatsApp's delete window. The message is also
   * removed from the local index and database, like a `messages.delete`
   * event would do.
   */
  async deleteMessage(chatJid: string, messageId: string): Promise<any> {
    const normalized = this.jidResolver.resolveLookupJid(chatJid);
    const target = this.resolveQuotedMessage(
      messageId,
      normalized,
      "message_id",
    );
    const check = checkDeletable(target, Date.now());
    if (!check.ok) {
      throw new Error(check.reason);
    }
    const key = {
      remoteJid: target.key.remoteJid,
      id: target.key.id,
      fromMe: true,
    };
    const sent = await this.getSocket().sendMessage(normalized, {
      delete: key,
    });
    this.messageIndexStore.deleteByKey(key);
    this.storeService?.deleteMessageById(`${key.remoteJid}:${key.id}`);
    log.info(
      { jid: normalized, id: key.id },
      "Deleted own message for everyone",
    );
    return sent;
  }

  /**
   * React to a message with an emoji, or remove our reaction with an empty
   * string. A new reaction replaces the previous one, so repeating the call
   * is harmless and needs no duplicate protection.
   */
  async sendReaction(
    chatJid: string,
    messageId: string,
    emoji: string,
  ): Promise<any> {
    const normalized = this.jidResolver.resolveLookupJid(chatJid);
    const target = this.resolveQuotedMessage(
      messageId,
      normalized,
      "message_id",
    );
    const key = {
      remoteJid: target.key.remoteJid,
      id: target.key.id,
      fromMe: Boolean(target.key.fromMe),
      ...(target.key.participant
        ? { participant: target.key.participant }
        : {}),
    };
    return await this.getSocket().sendMessage(normalized, {
      react: { text: emoji, key },
    });
  }

  /**
   * Resolve mentions for a group message: match each requested person to a
   * group participant and put the mention tokens into the text.
   */
  async prepareMentions(
    groupJid: string,
    text: string,
    mentions: string[],
  ): Promise<{ text: string; jids: string[]; names: (string | null)[] }> {
    if (!groupJid.endsWith("@g.us")) {
      throw new Error("Mentions are only supported in group chats");
    }
    const info = await this.getGroupInfo(groupJid);
    const participants = (info?.participants || []).map((p: any) => ({
      id: String(p.id),
      phoneNumber: p.phoneNumber || p.pn || null,
      name: p.name || p.notify || null,
    }));
    const resolved = resolveMentions(participants, mentions);
    return {
      text: applyMentionTokens(text, resolved),
      jids: resolved.map((m) => m.jid),
      names: resolved.map((m) => m.name),
    };
  }

  async sendMessageWithOptions(
    jid: string,
    rawMessage: string,
    options?: {
      idempotencyKey?: string | null;
      replyTo?: string | null;
      mentions?: string[] | null;
    },
  ): Promise<any> {
    const socket = this.getSocket();
    const normalized = this.jidResolver.resolveLookupJid(jid);
    const isGroup = normalized.endsWith("@g.us");
    const prepared = options?.mentions?.length
      ? await this.prepareMentions(normalized, rawMessage, options.mentions)
      : null;
    const message = prepared ? prepared.text : rawMessage;
    const mentionJids = prepared?.jids;
    const replyTo = options?.replyTo?.trim() || null;
    const quoted = replyTo
      ? this.resolveQuotedMessage(replyTo, normalized)
      : undefined;
    const sendOptions = quoted ? { quoted } : undefined;
    const content = mentionJids?.length
      ? { text: message, mentions: mentionJids }
      : { text: message };
    // A reply to a different message is a different request: keep it apart
    // from a plain send in the duplicate window and the idempotency check.
    const dedupBody =
      message +
      (quoted
        ? `\u0000reply_to:${quoted.key.remoteJid}:${quoted.key.id}`
        : "") +
      (mentionJids?.length ? `\u0000mentions:${mentionJids.join(",")}` : "");
    const dedupKey = this.idempotency.buildSendDedupKey(normalized, dedupBody);
    const idempotencyKey = options?.idempotencyKey?.trim() || null;
    const requestFingerprint = this.idempotency.buildRequestFingerprint(
      normalized,
      dedupBody,
    );
    if (idempotencyKey) {
      const stored = this.idempotency.getStoredIdempotentResult(
        "send_message",
        idempotencyKey,
        requestFingerprint,
      );
      if (stored) {
        log.warn(
          {
            jid: normalized,
            idempotencyKey,
            messageId: stored.__originalMessageId,
          },
          "Returned stored idempotent WhatsApp send result",
        );
        return stored;
      }
    }
    const duplicate = this.idempotency.getRecentSendResult(
      normalized,
      dedupBody,
    );
    if (duplicate) {
      log.warn(
        { jid: normalized, messageId: duplicate.__originalMessageId },
        "Suppressed duplicate WhatsApp send request",
      );
      return duplicate;
    }
    const operationKey = idempotencyKey || dedupKey;
    try {
      const result = await this.idempotency.executeSendWithDedup(
        operationKey,
        normalized,
        dedupBody,
        () =>
          this.confirmAccepted(
            socket.sendMessage(normalized, content, sendOptions),
          ),
      );
      if (idempotencyKey) {
        this.idempotency.persistIdempotentResult(
          "send_message",
          idempotencyKey,
          normalized,
          requestFingerprint,
          result,
        );
      }
      return result;
    } catch (error: any) {
      const msg = String(error?.message || error);
      const statusCode = error?.output?.statusCode;
      if (
        isGroup &&
        (msg.toLowerCase().includes("forbidden") || statusCode === 403)
      ) {
        try {
          await socket.groupMetadata(normalized);
        } catch (metaErr) {
          log.warn(
            { err: metaErr, jid: normalized },
            "Failed to refresh group metadata before retry",
          );
        }
        await new Promise((resolve) => setTimeout(resolve, 2000));
        try {
          const result = await this.idempotency.executeSendWithDedup(
            operationKey,
            normalized,
            dedupBody,
            () =>
              this.confirmAccepted(
                socket.sendMessage(normalized, content, sendOptions),
              ),
          );
          if (idempotencyKey) {
            this.idempotency.persistIdempotentResult(
              "send_message",
              idempotencyKey,
              normalized,
              requestFingerprint,
              result,
            );
          }
          return result;
        } catch (retryErr: any) {
          log.error(
            { err: retryErr, jid: normalized },
            "Failed to send WhatsApp message after retry",
          );
          throw retryErr;
        }
      }

      log.error(
        { err: error, jid: normalized },
        "Failed to send WhatsApp message",
      );
      throw error;
    }
  }

  async sendMedia(
    jid: string,
    input: string,
    caption?: string,
    asAudioMessage = false,
    options?: {
      idempotencyKey?: string | null;
      requestFingerprint?: string;
      replyTo?: string | null;
    },
  ): Promise<any> {
    let buffer: Buffer;
    let mimetype = "application/octet-stream";
    let filename: string | undefined;

    if (input.startsWith("http://") || input.startsWith("https://")) {
      buffer = await fetchRemoteMedia(input);
      const detected = await fileTypeFromBuffer(buffer);
      if (detected) {
        mimetype = detected.mime;
        filename = `file.${detected.ext}`;
      } else {
        try {
          const urlPathname = new URL(input).pathname;
          const urlBase = path.basename(urlPathname);
          if (urlBase && urlBase.includes(".")) filename = urlBase;
        } catch {
          // ignore URL parse errors
        }
      }
    } else {
      // Callers (the media tools) already confine the path; this is the second
      // line of defence. Temp files made for voice notes are allowed too.
      const safePath = resolveReadableMediaPath(input, [os.tmpdir()]);
      buffer = fs.readFileSync(safePath);
      filename = path.basename(safePath);
      const detected = await fileTypeFromBuffer(buffer);
      if (detected) {
        mimetype = detected.mime;
      } else {
        const extMimeMap: Record<string, string> = {
          pdf: "application/pdf",
          docx: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
          xlsx: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
          pptx: "application/vnd.openxmlformats-officedocument.presentationml.presentation",
          doc: "application/msword",
          xls: "application/vnd.ms-excel",
          ppt: "application/vnd.ms-powerpoint",
          txt: "text/plain",
          csv: "text/csv",
          zip: "application/zip",
          gz: "application/gzip",
        };
        const ext = path.extname(input).toLowerCase().replace(".", "");
        mimetype = extMimeMap[ext] || "application/octet-stream";
      }
    }

    const content = await this.buildMediaMessage(
      buffer,
      mimetype,
      filename,
      caption,
      asAudioMessage,
    );
    const normalized = this.jidResolver.resolveLookupJid(jid);
    const replyTo = options?.replyTo?.trim() || null;
    const quoted = replyTo
      ? this.resolveQuotedMessage(replyTo, normalized)
      : undefined;
    const send = () =>
      this.confirmAccepted(
        this.getSocket().sendMessage(
          normalized,
          content,
          quoted ? { quoted } : undefined,
        ),
      );
    if (options?.idempotencyKey) {
      return await this.executeIdempotentOperation(
        "send_media",
        options.requestFingerprint ||
          this.idempotency.buildRequestFingerprint(
            normalized,
            JSON.stringify({
              input,
              caption: caption || null,
              asAudioMessage,
              mimetype,
              filename: filename || null,
              replyTo,
            }),
          ),
        send,
        { idempotencyKey: options.idempotencyKey, scopeJid: normalized },
      );
    }
    return await send();
  }

  async sendMediaFromBase64(
    jid: string,
    base64: string,
    mimeType: string,
    filename?: string,
    caption?: string,
    asAudioMessage = false,
    options?: {
      idempotencyKey?: string | null;
      requestFingerprint?: string;
      replyTo?: string | null;
    },
  ): Promise<any> {
    const buffer = Buffer.from(base64, "base64");
    const content = await this.buildMediaMessage(
      buffer,
      mimeType,
      filename,
      caption,
      asAudioMessage,
    );
    const normalized = this.jidResolver.resolveLookupJid(jid);
    const replyTo = options?.replyTo?.trim() || null;
    const quoted = replyTo
      ? this.resolveQuotedMessage(replyTo, normalized)
      : undefined;
    const send = () =>
      this.confirmAccepted(
        this.getSocket().sendMessage(
          normalized,
          content,
          quoted ? { quoted } : undefined,
        ),
      );
    if (options?.idempotencyKey) {
      return await this.executeIdempotentOperation(
        "send_media",
        options.requestFingerprint ||
          this.idempotency.buildRequestFingerprint(
            normalized,
            JSON.stringify({
              base64,
              mimeType,
              filename: filename || null,
              caption: caption || null,
              asAudioMessage,
              replyTo,
            }),
          ),
        send,
        { idempotencyKey: options.idempotencyKey, scopeJid: normalized },
      );
    }
    return await send();
  }

  /** The already saved copy of a message's media, if there is one. */
  getSavedMedia(messageId: string): StoredMedia | null {
    return this.storeService?.getMediaByMessageId(messageId) ?? null;
  }

  async downloadMedia(messageId: string): Promise<DownloadedMedia | null> {
    let msg = this.messageIndexStore.getById(messageId);
    if (!msg?.message) {
      const parts = messageId.split(":");
      if (parts.length >= 2) {
        const jid = parts[0];
        const keyId = parts.slice(1).join(":");
        const list = this.messageIndexStore.listByChat(jid) || [];
        msg = list.find((m: any) => m?.key?.id === keyId);
        if (msg) {
          this.trackMessage(msg);
        }
      }
    }

    if (!msg?.message) {
      // Not seen since the last start: fall back to the stored descriptor.
      const source = this.storeService?.getMediaSource(messageId);
      if (!source) return null;
      msg = decodeMediaSource(source) as any;
    }

    const media = findMedia(msg!.message);
    if (!media) return null;
    const { content } = media;

    // Baileys asks the phone to upload the file again if WhatsApp has
    // already removed it from its servers.
    const socket = this.client.getSocket() as any;
    const data = await downloadMediaMessage(
      msg as any,
      "buffer",
      {},
      socket
        ? { reuploadRequest: socket.updateMediaMessage, logger: log as any }
        : undefined,
    );

    if (this.storeService) {
      const existing = this.storeService.getMediaByMessageId(messageId);
      if (!existing) {
        const mediaDir =
          process.env.MEDIA_DIR || path.join(process.cwd(), "media");
        fs.mkdirSync(mediaDir, { recursive: true });
        const filename = mediaFileName(content.fileName, content.mimetype);
        const filePath = path.join(mediaDir, filename);
        try {
          fs.writeFileSync(filePath, data);
          const record: StoredMedia = {
            message_id: messageId,
            chat_jid: msg?.key?.remoteJid || "",
            file_path: filePath,
            filename,
            mimetype: content.mimetype || "application/octet-stream",
            size: data.length,
          };
          this.storeService.upsertMedia(record);
        } catch (error) {
          log.warn({ err: error }, "Failed to persist media file");
        }
      }
    }

    return {
      data,
      mimetype: content.mimetype || "application/octet-stream",
      filename: content.fileName,
      filesize: content.fileLength ? Number(content.fileLength) : undefined,
    };
  }

  async searchContacts(query: string): Promise<SimpleContact[]> {
    if (this.storeService) {
      const stored = this.storeService.searchContacts(query, 50);
      return this.contactPresenter.mergeContacts(stored);
    }

    return [];
  }

  async resolveContacts(query: string, limit = 5): Promise<ResolvedContact[]> {
    const text = query.trim().toLowerCase();
    if (!text) return [];

    const digits = text.replace(/[^\d]/g, "");
    const hasDigits = digits.length >= 6;

    const contacts = this.storeService
      ? this.contactPresenter.mergeContacts(this.storeService.listContacts(200))
      : [];
    const scored = contacts.map((contact) => {
      const mapped = mapContact(contact);
      const name = (mapped.name || "").toLowerCase();
      const push = (mapped.pushname || "").toLowerCase();
      const id = String(mapped.id || "").toLowerCase();
      const number = String(mapped.number || "").replace(/[^\d]/g, "");

      let score = 0;
      let matchedBy: ResolvedContact["matchedBy"] = "id";

      if (hasDigits) {
        if (number === digits) {
          score = 100;
          matchedBy = "number";
        } else if (number.startsWith(digits)) {
          score = 90;
          matchedBy = "number";
        } else if (number.includes(digits)) {
          score = 70;
          matchedBy = "number";
        } else if (id.includes(digits)) {
          score = 60;
          matchedBy = "id";
        }
      }

      if (text && !hasDigits) {
        if (name === text) {
          score = 100;
          matchedBy = "name";
        } else if (push === text) {
          score = 95;
          matchedBy = "pushname";
        } else if (name.startsWith(text)) {
          score = Math.max(score, 80);
          matchedBy = "name";
        } else if (push.startsWith(text)) {
          score = Math.max(score, 75);
          matchedBy = "pushname";
        } else if (name.includes(text)) {
          score = Math.max(score, 60);
          matchedBy = "name";
        } else if (push.includes(text)) {
          score = Math.max(score, 55);
          matchedBy = "pushname";
        } else if (id.includes(text)) {
          score = Math.max(score, 50);
          matchedBy = "id";
        }
      }

      if (hasDigits && text && score === 0) {
        if (name.includes(text) || push.includes(text) || id.includes(text)) {
          score = 50;
          matchedBy = name.includes(text)
            ? "name"
            : push.includes(text)
              ? "pushname"
              : "id";
        }
      }

      return { ...mapped, matchedBy, score } as ResolvedContact;
    });

    return scored
      .filter((c) => c.score > 0)
      .sort(
        (a, b) =>
          b.score - a.score ||
          String(a.name || "").localeCompare(String(b.name || "")),
      )
      .slice(0, limit);
  }

  async getContactById(jid: string): Promise<SimpleContact | null> {
    if (this.storeService) {
      let contact = this.storeService.getContactById(jid);
      if (!contact && JidResolver.isPnJid(jid)) {
        const lid = this.storeService.getLidForPn(jid);
        if (lid) {
          contact = this.storeService.getContactById(lid);
        }
      }
      if (!contact && JidResolver.isLidJid(jid)) {
        const mapped = this.storeService.getPnForLid(jid);
        if (mapped?.pnJid) {
          contact = this.storeService.getContactById(mapped.pnJid);
        }
      }
      if (!contact) return null;
      const canonicalId = this.jidResolver.resolveCanonicalChatId(contact.jid);
      const mapped = this.contactPresenter.buildSimpleContact(
        contact,
        canonicalId,
      );
      if (!mapped.number && JidResolver.isLidJid(contact.jid)) {
        const pn = this.storeService.getPnForLid(contact.jid);
        if (pn?.pnNumber) {
          mapped.number = pn.pnNumber;
        }
      }
      return mapped;
    }

    return null;
  }

  private getLastMessageForChat(jid: string): SimpleMessage | undefined {
    const candidates: SimpleMessage[] = [];
    const canonicalId = this.jidResolver.resolveCanonicalChatId(jid);
    if (this.storeService) {
      const related = this.jidResolver.getRelatedJids(jid);
      for (const entry of related) {
        const stored = this.storeService.listMessages(entry, 1);
        if (stored.length > 0) {
          candidates.push(
            this.normalizeSimpleMessageId(
              mapStoredMessage(stored[0]),
              canonicalId,
            ),
          );
        }
      }
    }
    const related = this.jidResolver.getRelatedJids(jid);
    for (const entry of related) {
      const list = this.messageIndexStore.listByChat(entry) || [];
      const last = list[list.length - 1];
      if (last) {
        candidates.push(
          this.normalizeSimpleMessageId(
            mapMessage(last, MessageIndexStore.serializeMessageId),
            canonicalId,
          ),
        );
      }
    }
    if (candidates.length === 0) return undefined;
    return candidates.reduce((best, curr) =>
      (best.timestamp || 0) >= (curr.timestamp || 0) ? best : curr,
    );
  }

  private normalizeSimpleMessageId(
    message: SimpleMessage,
    canonicalChatId: string,
  ): SimpleMessage {
    if (!message?.id || !canonicalChatId) return message;
    const idx = message.id.indexOf(":");
    if (idx <= 0) return message;
    const rawChatId = message.id.slice(0, idx);
    if (rawChatId === canonicalChatId) return message;
    if (this.jidResolver.resolveCanonicalChatId(rawChatId) !== canonicalChatId)
      return message;
    return {
      ...message,
      id: `${canonicalChatId}:${message.id.slice(idx + 1)}`,
      to: canonicalChatId,
    };
  }

  analyzeGroupOverlaps(
    groupLimit = 200,
    refreshGroupInfo = false,
    minSharedGroups = 2,
  ) {
    return this.groupAudit.analyzeOverlaps(
      groupLimit,
      refreshGroupInfo,
      minSharedGroups,
    );
  }

  findMembersWithoutDirectChat(
    groupLimit = 200,
    refreshGroupInfo = false,
    minSharedGroups = 1,
  ) {
    return this.groupAudit.findWithoutDirectChat(
      groupLimit,
      refreshGroupInfo,
      minSharedGroups,
    );
  }

  findMembersNotInContacts(
    groupLimit = 200,
    refreshGroupInfo = false,
    minSharedGroups = 1,
  ) {
    return this.groupAudit.findNotInContacts(
      groupLimit,
      refreshGroupInfo,
      minSharedGroups,
    );
  }

  runGroupAudit(
    groupLimit = 200,
    refreshGroupInfo = false,
    overlapMinSharedGroups = 2,
    minSharedGroups = 1,
  ) {
    return this.groupAudit.runAudit(
      groupLimit,
      refreshGroupInfo,
      overlapMinSharedGroups,
      minSharedGroups,
    );
  }
}
