import { afterEach, beforeEach, describe, expect, it } from "vitest";
import fs from "fs";
import os from "os";
import path from "path";
import {
  MessageStore,
  type StoredIdempotencyRecord,
} from "../../src/storage/message-store.js";

let tmpDir: string;
let store: MessageStore;

beforeEach(() => {
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "wa-mcp-test-"));
  store = new MessageStore(path.join(tmpDir, "store.sqlite"));
});

afterEach(() => {
  store?.close();
  if (tmpDir) fs.rmSync(tmpDir, { recursive: true, force: true });
});

describe("MessageStore migrations", () => {
  it("creates schema with empty stats", () => {
    expect(store.stats()).toEqual({
      chats: 0,
      messages: 0,
      media: 0,
      contacts: 0,
    });
  });
});

describe("MessageStore poll schema upgrade", () => {
  it("adds selectable_count to a polls table created by an older version", async () => {
    const Database = (await import("better-sqlite3")).default;
    const oldPath = path.join(tmpDir, "old.sqlite");
    const old = new Database(oldPath);
    old.exec(`CREATE TABLE polls (
      chat_jid TEXT NOT NULL, poll_id TEXT NOT NULL, message_id TEXT,
      question TEXT, options_json TEXT, anonymous INTEGER, revision_ms INTEGER,
      PRIMARY KEY (chat_jid, poll_id))`);
    old
      .prepare(
        "INSERT INTO polls VALUES ('g@g.us', 'P1', 'g@g.us:P1', 'Q?', '[]', 0, 1)",
      )
      .run();
    old.close();

    const upgraded = new MessageStore(oldPath);
    try {
      const poll = upgraded.readPoll(["g@g.us"], "P1");
      expect(poll).toMatchObject({ question: "Q?", selectable_count: null });
      // a second open must not try to add the column again
      new MessageStore(oldPath).close();
    } finally {
      upgraded.close();
    }
  });
});

describe("MessageStore chats", () => {
  it("upserts and lists chats", () => {
    store.upsertChat({
      id: "x@s.whatsapp.net",
      name: "Alice",
      is_group: 0,
      unread_count: 0,
      timestamp: 100,
    });
    const chats = store.listChats(10);
    expect(chats).toHaveLength(1);
    expect(chats[0].id).toBe("x@s.whatsapp.net");
    expect(chats[0].name).toBe("Alice");
  });

  it("preserves the higher timestamp on conflict", () => {
    store.upsertChat({
      id: "x@s.whatsapp.net",
      name: "Alice",
      is_group: 0,
      unread_count: 0,
      timestamp: 200,
    });
    store.upsertChat({
      id: "x@s.whatsapp.net",
      name: "Alice",
      is_group: 0,
      unread_count: 0,
      timestamp: 100,
    });
    expect(store.getChatById("x@s.whatsapp.net")?.timestamp).toBe(200);
  });

  it("lists unread and marked-unread chats, newest first, without status", () => {
    const chat = (id: string, unread: number, ts: number) =>
      store.upsertChat({
        id,
        name: id,
        is_group: 0,
        unread_count: unread,
        timestamp: ts,
      });
    chat("read@s.whatsapp.net", 0, 500);
    chat("two@s.whatsapp.net", 2, 300);
    chat("marked@lid", -1, 400);
    chat("status@broadcast", 7, 900);
    expect(store.listUnreadChats(10).map((c) => c.id)).toEqual([
      "marked@lid",
      "two@s.whatsapp.net",
    ]);
  });
});

describe("MessageStore messages", () => {
  const sample = {
    id: "x@s.whatsapp.net:AAA",
    chat_jid: "x@s.whatsapp.net",
    from: "x@s.whatsapp.net",
    to: "me",
    timestamp: 1700000000,
    from_me: 0,
    body: "hello world",
    has_media: 0,
    type: "conversation",
  };

  it("upsert + getMessageById roundtrip preserves body and timestamp", () => {
    store.upsertMessage(sample);
    const got = store.getMessageById(sample.id);
    expect(got?.body).toBe("hello world");
    expect(got?.timestamp).toBe(1700000000);
    expect(got?.type).toBe("conversation");
  });

  it("does not overwrite existing content on duplicate id", () => {
    store.upsertMessage(sample);
    store.upsertMessage({ ...sample, body: "changed" });
    expect(store.getMessageById(sample.id)?.body).toBe("hello world");
  });

  it("upgrades stub body/type when a later upsert has real content", () => {
    store.upsertMessage({ ...sample, body: "", type: "unknown" });
    store.upsertMessage({
      ...sample,
      body: "hello world",
      type: "conversation",
    });
    const msg = store.getMessageById(sample.id);
    expect(msg?.body).toBe("hello world");
    expect(msg?.type).toBe("conversation");
  });

  it("upgrades stub has_media when a later upsert has media", () => {
    store.upsertMessage({ ...sample, body: "", type: "unknown", has_media: 0 });
    store.upsertMessage({ ...sample, body: "", type: "unknown", has_media: 1 });
    expect(store.getMessageById(sample.id)?.has_media).toBe(1);
  });

  it("does not overwrite real content with empty body from a later upsert", () => {
    store.upsertMessage({
      ...sample,
      body: "real content",
      type: "conversation",
    });
    store.upsertMessage({ ...sample, body: "", type: "unknown" });
    const msg = store.getMessageById(sample.id);
    expect(msg?.body).toBe("real content");
    expect(msg?.type).toBe("conversation");
  });

  it("updateMessageContent returns the number of changed rows", () => {
    store.upsertMessage(sample);
    expect(
      store.updateMessageContent(sample.id, "edited", 0, "conversation"),
    ).toBe(1);
    expect(store.updateMessageContent("missing", "x", 0, "conversation")).toBe(
      0,
    );
    expect(store.getMessageById(sample.id)?.body).toBe("edited");
  });

  it("searchMessages finds substring matches", () => {
    store.upsertMessage(sample);
    store.upsertMessage({ ...sample, id: "x:BBB", body: "no match here" });
    const hits = store.searchMessages("hello", 10);
    expect(hits.map((m) => m.id)).toEqual(["x@s.whatsapp.net:AAA"]);
  });

  it("listMessages orders by timestamp DESC and limits", () => {
    for (let i = 0; i < 3; i++) {
      store.upsertMessage({ ...sample, id: `x:${i}`, timestamp: i });
    }
    const result = store.listMessages("x@s.whatsapp.net", 2);
    expect(result.map((m) => m.id)).toEqual(["x:2", "x:1"]);
  });

  it("exposes from/to (aliased over sender/recipient columns)", () => {
    store.upsertMessage(sample);
    const row = store.getMessageById(sample.id);
    expect(row?.from).toBe("x@s.whatsapp.net");
    expect(row?.to).toBe("me");
  });

  describe("backfillLegacySender", () => {
    it("rewrites only legacy 'me' sender rows that are outgoing", () => {
      // outgoing with legacy "me" sender → should be rewritten
      store.upsertMessage({
        ...sample,
        id: "me:OUT",
        from: "me",
        from_me: 1,
      });
      // incoming with literal "me" sender (stale) → from_me=0, leave alone
      store.upsertMessage({
        ...sample,
        id: "me:IN",
        from: "me",
        from_me: 0,
      });
      // outgoing already fixed → leave alone
      store.upsertMessage({
        ...sample,
        id: "me:FIXED",
        from: "447@s.whatsapp.net",
        from_me: 1,
      });
      const changed = store.backfillLegacySender("447@s.whatsapp.net");
      expect(changed).toBe(1);
      expect(store.getMessageById("me:OUT")?.from).toBe("447@s.whatsapp.net");
      expect(store.getMessageById("me:IN")?.from).toBe("me");
      expect(store.getMessageById("me:FIXED")?.from).toBe("447@s.whatsapp.net");
    });

    it("is a no-op on the second call (idempotent)", () => {
      store.upsertMessage({ ...sample, id: "me:OUT", from: "me", from_me: 1 });
      expect(store.backfillLegacySender("447@s.whatsapp.net")).toBe(1);
      expect(store.backfillLegacySender("447@s.whatsapp.net")).toBe(0);
    });

    it("returns 0 when ownJid is empty", () => {
      store.upsertMessage({ ...sample, id: "me:OUT", from: "me", from_me: 1 });
      expect(store.backfillLegacySender("")).toBe(0);
      expect(store.getMessageById("me:OUT")?.from).toBe("me");
    });
  });
});

describe("MessageStore contacts and LID mapping", () => {
  it("upsertContact uses COALESCE to preserve fields when new value is null", () => {
    store.upsertContact({
      jid: "x@s.whatsapp.net",
      name: "Alice",
      pushname: null,
      number: "447700900111",
      is_group: 0,
      is_my_contact: 1,
      updated_at: 100,
    });
    store.upsertContact({
      jid: "x@s.whatsapp.net",
      name: null,
      pushname: "Ally",
      number: null,
      is_group: null,
      is_my_contact: null,
      updated_at: 200,
    });
    const got = store.getContactById("x@s.whatsapp.net");
    expect(got?.name).toBe("Alice");
    expect(got?.pushname).toBe("Ally");
    expect(got?.number).toBe("447700900111");
    expect(got?.updated_at).toBe(200);
  });

  it("resolves LID mappings by JID and by raw number", () => {
    store.upsertLidMapping({
      lid_jid: "abc@lid",
      pn_jid: "447700900111@s.whatsapp.net",
      pn_number: "447700900111",
      updated_at: 1,
    });
    expect(store.getLidForPn("447700900111@s.whatsapp.net")).toBe("abc@lid");
    expect(store.getLidForPn("447700900111")).toBe("abc@lid");
    expect(store.getPnForLid("abc@lid")).toEqual({
      pnJid: "447700900111@s.whatsapp.net",
      pnNumber: "447700900111",
    });
    expect(store.getLidForPn("unknown")).toBeNull();
  });
});

describe("MessageStore idempotency", () => {
  const record: StoredIdempotencyRecord = {
    key: "abc",
    operation: "send_message",
    scope_jid: "x@s.whatsapp.net",
    request_fingerprint: "fp1",
    response_json: '{"ok":true}',
    message_id: "x@s.whatsapp.net:M1",
    created_at: 1000,
    expires_at: 2000,
  };

  it("roundtrips through upsert + get", () => {
    store.upsertIdempotencyRecord(record);
    const got = store.getIdempotencyRecord("abc");
    expect(got).toEqual(record);
  });

  it("deleteExpiredIdempotencyRecords returns the number deleted", () => {
    store.upsertIdempotencyRecord(record);
    store.upsertIdempotencyRecord({
      ...record,
      key: "def",
      expires_at: 5000,
    });
    expect(store.deleteExpiredIdempotencyRecords(3000)).toBe(1);
    expect(store.getIdempotencyRecord("abc")).toBeNull();
    expect(store.getIdempotencyRecord("def")).not.toBeNull();
  });
});

describe("MessageStore admin chat view", () => {
  const row = (id: string, type: string, body = "", has_media = 0) => ({
    id,
    chat_jid: "1@g.us",
    from: "a",
    to: "1@g.us",
    timestamp: Number(id),
    from_me: 0,
    body,
    has_media,
    type,
  });

  it("leaves out protocol rows with nothing to show", () => {
    store.upsertChat({
      id: "1@g.us",
      name: "Group",
      is_group: 1,
      unread_count: 0,
      timestamp: 9,
    });
    store.upsertMessage(row("1", "pollCreationMessage", "Lunch?"));
    store.upsertMessage(row("2", "imageMessage", "", 1));
    // Older rows were typed by their first field and still carry text.
    store.upsertMessage(row("3", "senderKeyDistributionMessage", "hello"));
    store.upsertMessage(row("4", "pollUpdateMessage"));
    store.upsertMessage(row("5", "protocolMessage"));

    expect(store.listMessagesPage("1@g.us").map((m) => m.id)).toEqual([
      "3",
      "2",
      "1",
    ]);
    expect(store.countMessages("1@g.us")).toBe(3);
    expect(store.listChatsForAdmin()[0].last_message).toBe("hello");
  });
});

describe("MessageStore admin view of one person under two addresses", () => {
  const PN = "447000000001@s.whatsapp.net";
  const LID = "111222333@lid";
  let store: MessageStore;
  let dir: string;

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "linked-"));
    store = new MessageStore(path.join(dir, "store.sqlite"));
    const chat = (id: string, timestamp: number, unread_count: number) =>
      store.upsertChat({
        id,
        name: id,
        is_group: 0,
        unread_count,
        timestamp,
      });
    const message = (id: string, chat_jid: string, timestamp: number) =>
      store.upsertMessage({
        id,
        chat_jid,
        from: chat_jid,
        to: chat_jid,
        timestamp,
        from_me: 0,
        body: id,
        has_media: 0,
        type: "conversation",
      });
    chat(PN, 10, 0);
    chat(LID, 20, 3);
    message("older", PN, 10);
    message("newer", LID, 20);
    store.upsertLidMapping({
      lid_jid: LID,
      pn_jid: PN,
      pn_number: "447000000001",
      updated_at: 1,
    });
  });

  afterEach(() => {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("lists them once, with the latest message of either", () => {
    expect(store.listChatsForAdmin()).toEqual([
      expect.objectContaining({
        id: PN,
        display_name: "447000000001",
        unread_count: 3,
        timestamp: 20,
        last_message: "newer",
      }),
    ]);
    expect(store.countChatsForAdmin()).toBe(1);
    expect(store.countChatsForAdmin("4470")).toBe(1);
  });

  it("pages and exports the whole conversation from either address", () => {
    for (const jid of [PN, LID]) {
      expect(store.listMessagesPage(jid).map((m) => m.id)).toEqual([
        "newer",
        "older",
      ]);
      expect(store.listMessagesPage(jid, 1, 1).map((m) => m.id)).toEqual([
        "older",
      ]);
      expect(store.countMessages(jid)).toBe(2);
      expect(store.listMessagesAll(jid).map((m) => m.id)).toEqual([
        "older",
        "newer",
      ]);
    }
  });
});
