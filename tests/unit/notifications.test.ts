import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import express from "express";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  DEFAULT_NOTIFICATION_SETTINGS,
  NotificationHub,
  normalizeNotificationSettings,
  shouldNotify,
} from "../../src/services/notifications.js";
import { registerEventRoutes } from "../../src/http/events.js";

const ME_PN = "447700900999@s.whatsapp.net";
const ME_LID = "265806952828985@lid";
const ANNA = "447700900111@s.whatsapp.net";
const GROUP = "120363000000000000@g.us";
let dir: string;

function hub({ enabled = true } = {}) {
  const h = new NotificationHub({
    settingsPath: join(dir, "notifications.json"),
    ownIds: () => [ME_PN, ME_LID],
    relatedJids: (jid) => [jid],
    canonicalJid: (jid) => jid,
    chatName: (jid) => (jid === GROUP ? "Dolphins" : "Anna"),
    contactName: (jid) => (jid.startsWith("1111") ? "Dmitry" : "Anna"),
  });
  if (enabled && !h.getSettings().enabled) {
    h.updateSettings({ enabled: true }, { allowAutoReply: true });
  }
  return h;
}

const text = (chat: string, id: string, body: string, extra: object = {}) => ({
  key: {
    remoteJid: chat,
    id,
    fromMe: false,
    ...(chat.endsWith("@g.us") ? { participant: "111122223333@lid" } : {}),
  },
  messageTimestamp: 1_800_000_000,
  message: { conversation: body },
  ...extra,
});

const mention = (who: string) => ({
  key: {
    remoteJid: GROUP,
    id: "M",
    fromMe: false,
    participant: "111122223333@lid",
  },
  messageTimestamp: 1_800_000_000,
  message: {
    extendedTextMessage: {
      text: "@265806952828985 coming?",
      contextInfo: { mentionedJid: [who] },
    },
  },
});

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "wa-notify-"));
});
afterEach(() => rmSync(dir, { recursive: true, force: true }));

describe("shouldNotify", () => {
  const s = { ...DEFAULT_NOTIFICATION_SETTINGS, enabled: true };
  const direct = {
    chatId: ANNA,
    chatAliases: [ANNA],
    isGroup: false,
    mentionsMe: false,
  };
  const group = {
    chatId: GROUP,
    chatAliases: [GROUP],
    isGroup: true,
    mentionsMe: false,
  };

  it("by default notifies direct chats and group mentions only", () => {
    expect(shouldNotify(direct, s)).toBe(true);
    expect(shouldNotify(group, s)).toBe(false);
    expect(shouldNotify({ ...group, mentionsMe: true }, s)).toBe(true);
  });

  it("follows the group rule", () => {
    expect(shouldNotify(group, { ...s, groups: "all" })).toBe(true);
    expect(
      shouldNotify({ ...group, mentionsMe: true }, { ...s, groups: "none" }),
    ).toBe(false);
  });

  it("always notifies chosen chats, and only them with scope selected", () => {
    const chosen = { ...s, chats: [GROUP] };
    expect(shouldNotify(group, chosen)).toBe(true);
    const only = { ...s, scope: "selected" as const, chats: [GROUP] };
    expect(shouldNotify(group, only)).toBe(true);
    expect(shouldNotify(direct, only)).toBe(false);
  });

  it("matches a chosen chat by any alias", () => {
    expect(
      shouldNotify(
        { ...direct, chatAliases: [ANNA, "999@lid"] },
        { ...s, scope: "selected", chats: ["999@lid"] },
      ),
    ).toBe(true);
  });

  it("is off in a fresh install", () => {
    expect(DEFAULT_NOTIFICATION_SETTINGS.enabled).toBe(false);
    expect(shouldNotify(direct, DEFAULT_NOTIFICATION_SETTINGS)).toBe(false);
    expect(hub({ enabled: false }).publish(text(ANNA, "Z", "hi"))).toBeNull();
  });

  it("sends nothing when disabled", () => {
    expect(shouldNotify(direct, { ...s, enabled: false })).toBe(false);
  });
});

describe("normalizeNotificationSettings", () => {
  it("falls back to defaults and cleans chat lists", () => {
    expect(
      normalizeNotificationSettings({
        scope: "weird",
        groups: 3,
        chats: [" a@g.us ", "a@g.us", 5, ""],
      }),
    ).toEqual({ ...DEFAULT_NOTIFICATION_SETTINGS, chats: ["a@g.us"] });
  });
});

describe("NotificationHub", () => {
  it("turns an incoming direct message into an event", () => {
    const h = hub();
    expect(h.publish(text(ANNA, "A1", "Are you free tonight?"))).toMatchObject({
      seq: 1,
      messageId: `${ANNA}:A1`,
      chatId: ANNA,
      chatName: "Anna",
      isGroup: false,
      senderName: "Anna",
      text: "Are you free tonight?",
      mentionsMe: false,
      autoReplyAllowed: false,
    });
  });

  it("notices a group @mention of our LID", () => {
    const h = hub();
    expect(h.publish(text(GROUP, "G1", "hi all"))).toBeNull();
    expect(h.publish(mention("111111111111@lid"))).toBeNull();
    expect(h.publish(mention(ME_LID))).toMatchObject({
      isGroup: true,
      chatName: "Dolphins",
      senderName: "Dmitry",
      mentionsMe: true,
    });
  });

  it("ignores own messages, status, votes and reactions", () => {
    const h = hub();
    expect(
      h.publish({
        ...text(ANNA, "X", "mine"),
        key: { remoteJid: ANNA, id: "X", fromMe: true },
      }),
    ).toBeNull();
    expect(h.publish(text("status@broadcast", "S", "story"))).toBeNull();
    expect(
      h.publish({
        key: { remoteJid: ANNA, id: "R", fromMe: false },
        message: { reactionMessage: { text: "👍" } },
      }),
    ).toBeNull();
    expect(
      h.publish({
        key: { remoteJid: ANNA, id: "V", fromMe: false },
        message: { pollUpdateMessage: {} },
      }),
    ).toBeNull();
  });

  it("marks chats where auto-reply is allowed", () => {
    const h = hub();
    h.updateSettings({ auto_reply_chats: [ANNA] }, { allowAutoReply: true });
    expect(h.publish(text(ANNA, "A2", "ping"))?.autoReplyAllowed).toBe(true);
  });

  it("refuses auto-reply changes from the assistant, but allows filters", () => {
    const h = hub();
    expect(() =>
      h.updateSettings({ auto_reply_chats: [ANNA] }, { allowAutoReply: false }),
    ).toThrow(/admin UI/);
    expect(
      h.updateSettings({ groups: "all" }, { allowAutoReply: false }).groups,
    ).toBe("all");
  });

  it("saves settings and loads them again", () => {
    hub().updateSettings(
      { scope: "selected", chats: [GROUP] },
      { allowAutoReply: true },
    );
    const saved = JSON.parse(
      readFileSync(join(dir, "notifications.json"), "utf8"),
    );
    expect(saved).toMatchObject({ scope: "selected", chats: [GROUP] });
    expect(hub().getSettings()).toMatchObject({
      scope: "selected",
      chats: [GROUP],
    });
  });

  it("replays events after a given seq and notifies subscribers", () => {
    const h = hub();
    const seen: number[] = [];
    const off = h.subscribe((e) => seen.push(e.seq));
    h.publish(text(ANNA, "1", "a"));
    h.publish(text(ANNA, "2", "b"));
    off();
    h.publish(text(ANNA, "3", "c"));
    expect(seen).toEqual([1, 2]);
    expect(h.since(1).map((e) => e.seq)).toEqual([2, 3]);
  });
});

describe("/api/events", () => {
  it("streams new messages as server-sent events", async () => {
    const h = hub();
    const app = express();
    registerEventRoutes(app, h);
    const server = app.listen(0);
    const port = (server.address() as AddressInfo).port;
    const controller = new AbortController();
    try {
      h.publish(text(ANNA, "OLD", "before"));
      const res = await fetch(`http://127.0.0.1:${port}/api/events`, {
        headers: { "Last-Event-ID": "0" },
        signal: controller.signal,
      });
      expect(res.headers.get("content-type")).toContain("text/event-stream");
      const reader = res.body!.getReader();
      const decoder = new TextDecoder();
      let body = "";
      setTimeout(() => h.publish(text(ANNA, "NEW", "after")), 50);
      while (!body.includes('"NEW') && !body.includes(":NEW")) {
        const { value } = await reader.read();
        body += decoder.decode(value);
      }
      expect(body).toContain("id: 1\nevent: message");
      expect(body).toContain('"text":"before"');
      expect(body).toContain('"text":"after"');

      const settings = await fetch(
        `http://127.0.0.1:${port}/api/notifications/settings`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ groups: "none" }),
        },
      );
      expect((await settings.json()).groups).toBe("none");
    } finally {
      controller.abort();
      server.close();
    }
  });
});

describe("notification tools", () => {
  it("change filters but never the auto-reply list", async () => {
    const { Client } = await import(
      "@modelcontextprotocol/sdk/client/index.js"
    );
    const { InMemoryTransport } = await import(
      "@modelcontextprotocol/sdk/inMemory.js"
    );
    const { McpServer } = await import(
      "@modelcontextprotocol/sdk/server/mcp.js"
    );
    const { registerNotificationTools } = await import(
      "../../src/tools/notifications.js"
    );
    const h = hub();
    h.updateSettings({ auto_reply_chats: [ANNA] }, { allowAutoReply: true });
    const server = new McpServer({ name: "t", version: "1" });
    registerNotificationTools(server, { notifications: h } as any);
    const client = new Client({ name: "c", version: "1" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    await Promise.all([server.connect(a), client.connect(b)]);

    await client.callTool({
      name: "update_notification_settings",
      arguments: { add_chats: [GROUP], groups: "none" },
    });
    // An extra key is not part of the schema and must not get through.
    await client.callTool({
      name: "update_notification_settings",
      arguments: { auto_reply_chats: [GROUP, "x@s.whatsapp.net"] } as any,
    });
    expect(h.getSettings()).toMatchObject({
      chats: [GROUP],
      groups: "none",
      auto_reply_chats: [ANNA],
    });

    await client.callTool({
      name: "update_notification_settings",
      arguments: { remove_chats: [GROUP] },
    });
    expect(h.getSettings().chats).toEqual([]);

    const shown = await client.callTool({
      name: "get_notification_settings",
      arguments: {},
    });
    expect((shown.content as any)[0].text).toContain(ANNA);

    await client.close();
    await server.close();
  });
});
