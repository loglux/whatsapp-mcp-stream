import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import express from "express";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  NotificationHub,
  normalizeNotificationSettings,
  routeMessage,
} from "../../src/services/notifications.js";
import { registerEventRoutes } from "../../src/http/events.js";

const ME = "265806952828985@lid";
const ANNA = "447700900111@s.whatsapp.net";
const BOB = "447700900222@s.whatsapp.net";
const GROUP = "120363000000000000@g.us";
let dir: string;

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "streams-"));
});
afterEach(() => rmSync(dir, { recursive: true, force: true }));

function hub() {
  const h = new NotificationHub({
    settingsPath: join(dir, "notifications.json"),
    ownIds: () => [ME],
    relatedJids: (jid) => [jid],
    canonicalJid: (jid) => jid,
    chatName: () => "Chat",
    contactName: () => "Person",
  });
  h.updateSettings({ enabled: true }, { allowAutoReply: true });
  return h;
}

const text = (chat: string, id: string, body: string, mentionsMe = false) => ({
  key: {
    remoteJid: chat,
    id,
    fromMe: false,
    ...(chat.endsWith("@g.us") ? { participant: "111122223333@lid" } : {}),
  },
  messageTimestamp: 1_800_000_000,
  message: mentionsMe
    ? {
        extendedTextMessage: {
          text: "hi",
          contextInfo: { mentionedJid: [ME] },
        },
      }
    : { conversation: body },
});

const stream = (extra: object = {}) => ({
  enabled: true,
  chats: [],
  takes: "none",
  auto_reply_chats: [],
  ...extra,
});

describe("stream settings", () => {
  it("keeps only valid names, at most 8, and never main or all", () => {
    const streams: Record<string, unknown> = {
      work: stream(),
      Main: stream(),
      main: stream(),
      all: stream(),
      "bad name": stream(),
    };
    for (let i = 0; i < 12; i++) streams[`s${i}`] = stream();
    const out = normalizeNotificationSettings({ streams });
    expect(Object.keys(out.streams)).not.toContain("main");
    expect(Object.keys(out.streams)).not.toContain("all");
    expect(Object.keys(out.streams)).not.toContain("bad name");
    expect(Object.keys(out.streams)).not.toContain("Main");
    expect(Object.keys(out.streams).length).toBe(8);
  });

  it("gives a chat to one stream only and takes it out of the main one", () => {
    const out = normalizeNotificationSettings({
      chats: [ANNA, BOB],
      streams: {
        b: stream({ chats: [ANNA] }),
        a: stream({ chats: [ANNA, GROUP] }),
      },
    });
    expect(out.streams.a.chats).toEqual([ANNA, GROUP]);
    expect(out.streams.b.chats).toEqual([]);
    expect(out.chats).toEqual([BOB]);
  });

  it("fills the defaults of a stream", () => {
    const out = normalizeNotificationSettings({ streams: { work: {} } });
    expect(out.streams.work).toEqual({
      enabled: true,
      chats: [],
      takes: "none",
      auto_reply_chats: [],
    });
    expect(normalizeNotificationSettings({}).streams).toEqual({});
  });
});

describe("routing", () => {
  const settings = normalizeNotificationSettings({
    enabled: true,
    streams: {
      work: stream({ chats: [ANNA] }),
      groups: stream({ takes: "groups" }),
    },
  });
  const direct = (chat: string) => ({
    chatId: chat,
    chatAliases: [chat],
    isGroup: false,
    mentionsMe: false,
  });

  it("sends a pinned chat to its stream only", () => {
    expect(routeMessage(direct(ANNA), settings)).toBe("work");
  });

  it("sends unpinned chats to the stream that takes them, else to main", () => {
    const g = { ...direct(GROUP), isGroup: true };
    expect(routeMessage(g, settings)).toBe("groups");
    expect(routeMessage(direct(BOB), settings)).toBe("main");
  });

  it("lets a disabled stream swallow nothing", () => {
    const s = normalizeNotificationSettings({
      enabled: true,
      streams: {
        groups: stream({ takes: "groups", enabled: false }),
        work: stream({ chats: [ANNA], enabled: false }),
      },
    });
    const g = { ...direct(GROUP), isGroup: true, mentionsMe: true };
    // The disabled "groups" stream does not take it; main's rule applies.
    expect(routeMessage(g, s)).toBe("main");
    // A pinned chat of a disabled stream notifies nobody, not main.
    expect(routeMessage(direct(ANNA), s)).toBeNull();
  });

  it("'mentions' takes only group messages that mention the user", () => {
    const s = normalizeNotificationSettings({
      enabled: true,
      groups: "none",
      streams: { duty: stream({ takes: "mentions" }) },
    });
    const g = { ...direct(GROUP), isGroup: true };
    expect(routeMessage({ ...g, mentionsMe: true }, s)).toBe("duty");
    expect(routeMessage(g, s)).toBeNull();
  });
});

describe("hub with streams", () => {
  it("delivers each event to the subscribers of its own stream", () => {
    const h = hub();
    h.updateSettings(
      { streams: { work: stream({ chats: [ANNA] }) } as any },
      { allowAutoReply: true },
    );
    const main: string[] = [];
    const work: string[] = [];
    const all: string[] = [];
    h.subscribe((e) => main.push(e.messageId));
    h.subscribe((e) => work.push(e.messageId), "work");
    h.subscribe((e) => all.push(e.stream), "all");
    h.publish(text(ANNA, "A1", "to work"));
    h.publish(text(BOB, "B1", "to main"));
    expect(work).toEqual([`${ANNA}:A1`]);
    expect(main).toEqual([`${BOB}:B1`]);
    expect(all).toEqual(["work", "main"]);
    expect(h.since(0, "work").map((e) => e.stream)).toEqual(["work"]);
    expect(h.since(0).map((e) => e.stream)).toEqual(["main"]);
    expect(h.since(0, "all").length).toBe(2);
  });

  it("uses the auto-reply list of the stream that owns the chat", () => {
    const h = hub();
    h.updateSettings(
      {
        auto_reply_chats: [BOB],
        streams: {
          work: stream({ chats: [ANNA], auto_reply_chats: [ANNA] }),
        } as any,
      },
      { allowAutoReply: true },
    );
    expect(h.publish(text(ANNA, "1", "x"))?.autoReplyAllowed).toBe(true);
    expect(h.publish(text(BOB, "2", "x"))?.autoReplyAllowed).toBe(true);
    // Allowed in main's list only: a pinned chat does not borrow it.
    h.updateSettings(
      {
        auto_reply_chats: [ANNA],
        streams: { work: stream({ chats: [ANNA] }) } as any,
      },
      { allowAutoReply: true },
    );
    expect(h.publish(text(ANNA, "3", "x"))?.autoReplyAllowed).toBe(false);
  });

  it("refuses to change streams on behalf of the assistant", () => {
    const h = hub();
    expect(() =>
      h.updateSettings(
        { streams: { work: stream({ auto_reply_chats: [ANNA] }) } as any },
        { allowAutoReply: false },
      ),
    ).toThrow(/admin UI/);
    expect(h.getSettings().streams).toEqual({});
  });

  it("knows its streams", () => {
    const h = hub();
    h.updateSettings(
      { streams: { work: stream() } as any },
      { allowAutoReply: true },
    );
    expect(h.hasStream("main")).toBe(true);
    expect(h.hasStream("all")).toBe(true);
    expect(h.hasStream("work")).toBe(true);
    expect(h.hasStream("nope")).toBe(false);
    expect(h.hasStream("constructor")).toBe(false);
  });
});

describe("/api/events with streams", () => {
  async function readUntil(url: string, publish: () => void, needle: string) {
    const controller = new AbortController();
    try {
      const res = await fetch(url, { signal: controller.signal });
      const reader = res.body!.getReader();
      const decoder = new TextDecoder();
      let body = "";
      setTimeout(publish, 50);
      while (!body.includes(needle)) {
        const { value } = await reader.read();
        body += decoder.decode(value);
      }
      return body;
    } finally {
      controller.abort();
    }
  }

  it("serves a named stream, refuses an unknown one", async () => {
    const h = hub();
    h.updateSettings(
      { streams: { work: stream({ chats: [ANNA] }) } as any },
      { allowAutoReply: true },
    );
    const app = express();
    registerEventRoutes(app, h);
    const server = app.listen(0);
    const port = (server.address() as AddressInfo).port;
    const base = `http://127.0.0.1:${port}/api/events`;
    try {
      const unknown = await fetch(`${base}?stream=nope`);
      expect(unknown.status).toBe(404);

      const work = await readUntil(
        `${base}?stream=work`,
        () => {
          h.publish(text(BOB, "TO-MAIN", "main only"));
          h.publish(text(ANNA, "TO-WORK", "work only"));
        },
        "TO-WORK",
      );
      expect(work).toContain('"stream":"work"');
      expect(work).not.toContain("TO-MAIN");

      const all = await readUntil(
        `${base}?stream=all`,
        () => h.publish(text(BOB, "ANY", "any")),
        "ANY",
      );
      expect(all).toContain('"stream":"main"');

      const settings = await fetch(
        `http://127.0.0.1:${port}/api/notifications/settings`,
      );
      const body = await settings.json();
      expect(body.streams.work.chats).toEqual([ANNA]);
      expect(body.chat_names[ANNA]).toBe("Chat");
    } finally {
      server.close();
    }
  });
});
