import { describe, expect, it, vi } from "vitest";
import {
  describeRejection,
  SendAckTracker,
} from "../../src/services/send-ack-tracker.js";

const ack = (id: string, error?: string) => ({
  attrs: { id, class: "message", ...(error ? { error } : {}) },
});

describe("SendAckTracker", () => {
  it("resolves a waiting send with the server's answer", async () => {
    const t = new SendAckTracker();
    const ok = t.waitFor("A", 1000);
    const rejected = t.waitFor("B", 1000);
    t.observe(ack("A"));
    t.observe(ack("B", "479"));
    await expect(ok).resolves.toEqual({ ok: true });
    await expect(rejected).resolves.toEqual({ ok: false, code: "479" });
  });

  it("keeps an ack that arrives before the send starts waiting", async () => {
    const t = new SendAckTracker();
    t.observe(ack("EARLY", "463"));
    await expect(t.waitFor("EARLY", 1000)).resolves.toEqual({
      ok: false,
      code: "463",
    });
  });

  it("gives up after the timeout", async () => {
    vi.useFakeTimers();
    try {
      const t = new SendAckTracker();
      const pending = t.waitFor("SLOW", 3000);
      vi.advanceTimersByTime(3000);
      await expect(pending).resolves.toEqual({ ok: null });
      // a late ack no longer reaches the finished waiter
      t.observe(ack("SLOW"));
    } finally {
      vi.useRealTimers();
    }
  });

  it("forgets old early acks", async () => {
    let now = 0;
    const t = new SendAckTracker(() => now);
    t.observe(ack("OLD"));
    now = 61_000;
    t.observe(ack("NEW"));
    vi.useFakeTimers();
    try {
      const old = t.waitFor("OLD", 10);
      vi.advanceTimersByTime(10);
      await expect(old).resolves.toEqual({ ok: null });
    } finally {
      vi.useRealTimers();
    }
  });

  it("remembers rejected ids so late own-message echoes can be skipped", () => {
    let now = 0;
    const t = new SendAckTracker(() => now);
    t.observe(ack("BAD", "479"));
    t.observe(ack("GOOD"));
    expect(t.wasRejected("BAD")).toBe(true);
    expect(t.wasRejected("GOOD")).toBe(false);
    expect(t.wasRejected(undefined)).toBe(false);
    now = 61_000;
    t.observe(ack("LATER", "479"));
    expect(t.wasRejected("BAD")).toBe(false);
  });

  it("ignores nodes without an id", () => {
    const t = new SendAckTracker();
    expect(() => t.observe(undefined)).not.toThrow();
    expect(() => t.observe({ attrs: {} })).not.toThrow();
  });
});

describe("describeRejection", () => {
  it("explains known codes", () => {
    expect(describeRejection("479")).toMatch(/Message yourself/);
    expect(describeRejection("463")).toMatch(/restricted/);
    expect(describeRejection("999")).toBe(
      "WhatsApp rejected the message (error 999).",
    );
  });
});
