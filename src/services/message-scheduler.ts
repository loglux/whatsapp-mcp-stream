import { randomUUID } from "node:crypto";
import type {
  ScheduledStatus,
  StoredScheduledMessage,
} from "../storage/message-store.js";
import { log } from "../utils/logger.js";

/** The subset of StoreService the scheduler needs. */
export interface ScheduleStore {
  insertScheduledMessage(job: StoredScheduledMessage): void;
  getScheduledMessage(id: string): StoredScheduledMessage | null;
  listScheduledMessages(
    statuses: ScheduledStatus[] | null,
    limit?: number,
  ): StoredScheduledMessage[];
  transitionScheduledMessage(
    id: string,
    from: ScheduledStatus[],
    to: ScheduledStatus,
    fields?: Partial<
      Pick<StoredScheduledMessage, "attempts" | "sent_message_id" | "error">
    >,
    now?: number,
  ): boolean;
}

export interface SchedulerDeps {
  store: ScheduleStore;
  isReady: () => boolean;
  /** Sends one job; must use the given idempotency key. Returns the message id. */
  send: (
    job: StoredScheduledMessage,
    idempotencyKey: string,
  ) => Promise<string | null>;
  now?: () => number;
}

export interface SchedulerOptions {
  /** How late a job may still be sent after its time (default 1 hour). */
  maxDelayMs?: number;
  /** How often due jobs are checked (default 30 s). */
  tickMs?: number;
  /** Attempts before a job is marked failed (default 3). */
  maxAttempts?: number;
}

/** The longest time ahead a message can be scheduled. */
export const MAX_SCHEDULE_AHEAD_MS = 366 * 24 * 60 * 60 * 1000;

/**
 * Sends scheduled messages. Jobs live in SQLite, so they survive restarts.
 * Each job is sent with its own idempotency key, so a retry after a crash
 * returns the stored result instead of sending twice. Jobs found more than
 * maxDelayMs late (for example after downtime) are marked "missed" rather
 * than sent at an unexpected time.
 */
export class MessageScheduler {
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private readonly maxDelayMs: number;
  private readonly tickMs: number;
  private readonly maxAttempts: number;
  private readonly now: () => number;

  constructor(
    private readonly deps: SchedulerDeps,
    options: SchedulerOptions = {},
  ) {
    this.maxDelayMs = options.maxDelayMs ?? 60 * 60 * 1000;
    this.tickMs = options.tickMs ?? 30_000;
    this.maxAttempts = options.maxAttempts ?? 3;
    this.now = deps.now ?? Date.now;
  }

  start(): void {
    if (this.timer) return;
    // A job left in "sending" by a crash goes back to the queue; its
    // idempotency key prevents a second copy if the first send got through.
    for (const job of this.deps.store.listScheduledMessages(["sending"], 500)) {
      this.deps.store.transitionScheduledMessage(
        job.id,
        ["sending"],
        "pending",
        {},
        this.now(),
      );
    }
    this.timer = setInterval(() => void this.tick(), this.tickMs);
    this.timer.unref?.();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  schedule(input: {
    chatJid: string;
    text: string;
    sendAt: Date;
    replyTo?: string | null;
    mentions?: string[] | null;
  }): StoredScheduledMessage {
    const now = this.now();
    const sendAtMs = input.sendAt.getTime();
    if (sendAtMs <= now) {
      throw new Error("send_at must be in the future");
    }
    if (sendAtMs - now > MAX_SCHEDULE_AHEAD_MS) {
      throw new Error("send_at can be at most one year ahead");
    }
    const job: StoredScheduledMessage = {
      id: randomUUID(),
      chat_jid: input.chatJid,
      text: input.text,
      reply_to: input.replyTo || null,
      mentions_json: input.mentions?.length
        ? JSON.stringify(input.mentions)
        : null,
      send_at_ms: sendAtMs,
      status: "pending",
      attempts: 0,
      sent_message_id: null,
      error: null,
      created_at_ms: now,
      updated_at_ms: now,
    };
    this.deps.store.insertScheduledMessage(job);
    return job;
  }

  cancel(id: string): StoredScheduledMessage {
    const job = this.deps.store.getScheduledMessage(id);
    if (!job) throw new Error(`Scheduled message not found: ${id}`);
    if (
      !this.deps.store.transitionScheduledMessage(
        id,
        ["pending"],
        "canceled",
        {},
        this.now(),
      )
    ) {
      throw new Error(
        `Scheduled message ${id} is ${job.status} and can no longer be canceled`,
      );
    }
    return this.deps.store.getScheduledMessage(id)!;
  }

  list(
    statuses: ScheduledStatus[] | null,
    limit = 50,
  ): StoredScheduledMessage[] {
    return this.deps.store.listScheduledMessages(statuses, limit);
  }

  /** Send what is due. Public for tests; normally driven by the timer. */
  async tick(): Promise<void> {
    if (this.running) return;
    this.running = true;
    try {
      const now = this.now();
      const due = this.deps.store
        .listScheduledMessages(["pending"], 100)
        .filter((job) => job.send_at_ms <= now);
      for (const job of due) {
        if (now - job.send_at_ms > this.maxDelayMs) {
          this.deps.store.transitionScheduledMessage(
            job.id,
            ["pending"],
            "missed",
            { error: "The server was not able to send it in time" },
            now,
          );
          log.warn({ id: job.id }, "Scheduled message missed its time");
          continue;
        }
        if (!this.deps.isReady()) return;
        await this.sendOne(job);
      }
    } finally {
      this.running = false;
    }
  }

  private async sendOne(job: StoredScheduledMessage): Promise<void> {
    const { store } = this.deps;
    if (
      !store.transitionScheduledMessage(
        job.id,
        ["pending"],
        "sending",
        {},
        this.now(),
      )
    )
      return;
    const attempts = job.attempts + 1;
    try {
      const messageId = await this.deps.send(job, `scheduled:${job.id}`);
      store.transitionScheduledMessage(
        job.id,
        ["sending"],
        "sent",
        { attempts, sent_message_id: messageId },
        this.now(),
      );
      log.info({ id: job.id, messageId }, "Scheduled message sent");
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      const final = attempts >= this.maxAttempts;
      store.transitionScheduledMessage(
        job.id,
        ["sending"],
        final ? "failed" : "pending",
        { attempts, error: reason },
        this.now(),
      );
      log.warn(
        { id: job.id, attempts, err: error },
        final
          ? "Scheduled message failed"
          : "Scheduled message send failed, will retry",
      );
    }
  }
}
