import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MessageStore } from "../../src/storage/message-store.js";
import { MessageScheduler } from "../../src/services/message-scheduler.js";

const T0 = Date.UTC(2026, 11, 11, 12, 0, 0);
const MIN = 60_000;
let dir: string;
let store: MessageStore;
let now: number;
let ready: boolean;
let send: ReturnType<typeof vi.fn>;

function scheduler(options = {}) {
  return new MessageScheduler(
    { store, isReady: () => ready, send, now: () => now },
    { maxDelayMs: 60 * MIN, tickMs: 1_000_000, ...options },
  );
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "wa-sched-"));
  store = new MessageStore(join(dir, "s.sqlite"));
  now = T0;
  ready = true;
  send = vi.fn(async () => "chat@g.us:MSG");
});

afterEach(() => {
  store.close();
  rmSync(dir, { recursive: true, force: true });
});

describe("MessageScheduler", () => {
  it("sends a job once when it is due, with its own idempotency key", async () => {
    const s = scheduler();
    const job = s.schedule({
      chatJid: "chat@g.us",
      text: "Bring the tickets",
      sendAt: new Date(T0 + 10 * MIN),
      mentions: ["Dmitry"],
    });
    await s.tick();
    expect(send).not.toHaveBeenCalled();
    now = T0 + 10 * MIN;
    await s.tick();
    await s.tick();
    expect(send).toHaveBeenCalledTimes(1);
    expect(send.mock.calls[0][1]).toBe(`scheduled:${job.id}`);
    expect(send.mock.calls[0][0]).toMatchObject({
      text: "Bring the tickets",
      mentions_json: '["Dmitry"]',
    });
    expect(store.getScheduledMessage(job.id)).toMatchObject({
      status: "sent",
      sent_message_id: "chat@g.us:MSG",
      attempts: 1,
    });
  });

  it("waits while WhatsApp is not connected", async () => {
    const s = scheduler();
    const job = s.schedule({
      chatJid: "c@s.whatsapp.net",
      text: "x",
      sendAt: new Date(T0 + MIN),
    });
    now = T0 + 2 * MIN;
    ready = false;
    await s.tick();
    expect(send).not.toHaveBeenCalled();
    expect(store.getScheduledMessage(job.id)?.status).toBe("pending");
    ready = true;
    await s.tick();
    expect(store.getScheduledMessage(job.id)?.status).toBe("sent");
  });

  it("retries a failed send and gives up after three attempts", async () => {
    const s = scheduler();
    const job = s.schedule({
      chatJid: "c@s.whatsapp.net",
      text: "x",
      sendAt: new Date(T0 + MIN),
    });
    now = T0 + MIN;
    send.mockRejectedValue(new Error("Connection Closed"));
    await s.tick();
    expect(store.getScheduledMessage(job.id)).toMatchObject({
      status: "pending",
      attempts: 1,
      error: "Connection Closed",
    });
    await s.tick();
    await s.tick();
    expect(store.getScheduledMessage(job.id)).toMatchObject({
      status: "failed",
      attempts: 3,
    });
    await s.tick();
    expect(send).toHaveBeenCalledTimes(3);
  });

  it("marks a job missed instead of sending it hours late", async () => {
    const s = scheduler();
    const late = s.schedule({
      chatJid: "c@s.whatsapp.net",
      text: "late",
      sendAt: new Date(T0 + MIN),
    });
    const fine = s.schedule({
      chatJid: "c@s.whatsapp.net",
      text: "fine",
      sendAt: new Date(T0 + 3 * 60 * MIN),
    });
    now = T0 + 3 * 60 * MIN + 30 * MIN; // server was down for hours
    await s.tick();
    expect(store.getScheduledMessage(late.id)?.status).toBe("missed");
    expect(store.getScheduledMessage(fine.id)?.status).toBe("sent");
    expect(send).toHaveBeenCalledTimes(1);
  });

  it("cancels only pending jobs", async () => {
    const s = scheduler();
    const job = s.schedule({
      chatJid: "c@s.whatsapp.net",
      text: "x",
      sendAt: new Date(T0 + MIN),
    });
    expect(s.cancel(job.id).status).toBe("canceled");
    now = T0 + MIN;
    await s.tick();
    expect(send).not.toHaveBeenCalled();
    expect(() => s.cancel(job.id)).toThrow(/canceled and can no longer/);
    expect(() => s.cancel("nope")).toThrow(/not found/);
  });

  it("refuses times in the past or more than a year ahead", () => {
    const s = scheduler();
    expect(() =>
      s.schedule({ chatJid: "c", text: "x", sendAt: new Date(T0) }),
    ).toThrow(/future/);
    expect(() =>
      s.schedule({
        chatJid: "c",
        text: "x",
        sendAt: new Date(T0 + 400 * 24 * 60 * MIN),
      }),
    ).toThrow(/one year/);
  });

  it("puts a job interrupted mid-send back in the queue on start", async () => {
    const s = scheduler();
    const job = s.schedule({
      chatJid: "c@s.whatsapp.net",
      text: "x",
      sendAt: new Date(T0 + MIN),
    });
    store.transitionScheduledMessage(job.id, ["pending"], "sending");
    const restarted = scheduler();
    restarted.start();
    restarted.stop();
    expect(store.getScheduledMessage(job.id)?.status).toBe("pending");
    now = T0 + MIN;
    await restarted.tick();
    expect(send.mock.calls[0][1]).toBe(`scheduled:${job.id}`);
  });

  it("lists pending jobs soonest first", () => {
    const s = scheduler();
    s.schedule({ chatJid: "c", text: "b", sendAt: new Date(T0 + 2 * MIN) });
    s.schedule({ chatJid: "c", text: "a", sendAt: new Date(T0 + MIN) });
    expect(s.list(["pending"]).map((j) => j.text)).toEqual(["a", "b"]);
  });
});
