import { describe, it, expect, vi } from "vitest";
import {
  nextUnreadCount,
  StorageWriter,
} from "../../src/services/storage-writer.js";
import type { StoreService } from "../../src/providers/store/store-service.js";
import type {
  StoredChat,
  StoredContact,
  StoredGroupMeta,
  StoredGroupParticipant,
  StoredMessage,
} from "../../src/storage/message-store.js";

interface MockStore {
  service: StoreService;
  upsertMessage: ReturnType<typeof vi.fn<(m: StoredMessage) => void>>;
  updateMessageContent: ReturnType<
    typeof vi.fn<(...args: unknown[]) => number>
  >;
  upsertChat: ReturnType<typeof vi.fn<(c: StoredChat) => void>>;
  getChatById: ReturnType<typeof vi.fn<(jid: string) => StoredChat | null>>;
  upsertContact: ReturnType<typeof vi.fn<(c: StoredContact) => void>>;
  upsertGroupMeta: ReturnType<typeof vi.fn<(m: StoredGroupMeta) => void>>;
  replaceGroupParticipants: ReturnType<
    typeof vi.fn<(jid: string, p: StoredGroupParticipant[]) => void>
  >;
}

function mockStore(): MockStore {
  const upsertMessage = vi.fn<(m: StoredMessage) => void>();
  const updateMessageContent = vi.fn<(...args: unknown[]) => number>();
  const chats = new Map<string, StoredChat>();
  const upsertChat = vi.fn<(c: StoredChat) => void>((c) => {
    chats.set(c.id, c);
  });
  const getChatById = vi.fn<(jid: string) => StoredChat | null>(
    (jid) => chats.get(jid) ?? null,
  );
  const upsertContact = vi.fn<(c: StoredContact) => void>();
  const upsertGroupMeta = vi.fn<(m: StoredGroupMeta) => void>();
  const replaceGroupParticipants =
    vi.fn<(jid: string, p: StoredGroupParticipant[]) => void>();
  return {
    service: {
      upsertMessage,
      updateMessageContent,
      upsertChat,
      getChatById,
      upsertContact,
      upsertGroupMeta,
      replaceGroupParticipants,
    } as unknown as StoreService,
    upsertMessage,
    updateMessageContent,
    upsertChat,
    getChatById,
    upsertContact,
    upsertGroupMeta,
    replaceGroupParticipants,
  };
}

function buildWriter(
  store: StoreService | null,
  ownJid: string | null = null,
): StorageWriter {
  return new StorageWriter({ storeService: store, getOwnJid: () => ownJid });
}

describe("StorageWriter.upsertMessage", () => {
  it("is a no-op when storeService is null", () => {
    const writer = buildWriter(null);
    expect(() =>
      writer.upsertMessage({
        key: { remoteJid: "x@s", id: "A" },
        message: { conversation: "hi" },
      }),
    ).not.toThrow();
  });

  it("substitutes the bot's own JID for outgoing messages", () => {
    const store = mockStore();
    const writer = buildWriter(store.service, "447@s.whatsapp.net");
    writer.upsertMessage({
      key: { remoteJid: "x@s.whatsapp.net", id: "A", fromMe: true },
      message: { conversation: "hi" },
      messageTimestamp: 100,
    });
    expect(store.upsertMessage).toHaveBeenCalledTimes(1);
    const arg = store.upsertMessage.mock.calls[0][0];
    expect(arg.from).toBe("447@s.whatsapp.net");
    expect(arg.from_me).toBe(1);
    expect(arg.body).toBe("hi");
    expect(arg.timestamp).toBe(100_000);
  });

  it("keeps the participant for incoming group messages", () => {
    const store = mockStore();
    const writer = buildWriter(store.service, "447@s.whatsapp.net");
    writer.upsertMessage({
      key: {
        remoteJid: "group@g.us",
        id: "A",
        fromMe: false,
        participant: "alice@s.whatsapp.net",
      },
      message: { conversation: "yo" },
    });
    const arg = store.upsertMessage.mock.calls[0][0];
    expect(arg.from).toBe("alice@s.whatsapp.net");
    expect(arg.from_me).toBe(0);
  });
});

describe("StorageWriter.updateMessageContent", () => {
  it("returns early when storeService is null", () => {
    const writer = buildWriter(null);
    expect(() =>
      writer.updateMessageContent({ key: { remoteJid: "x", id: "y" } }),
    ).not.toThrow();
  });

  it("does not upsert when an existing row was updated", () => {
    const store = mockStore();
    store.updateMessageContent.mockReturnValue(1);
    const writer = buildWriter(store.service);
    writer.updateMessageContent({
      key: { remoteJid: "x@s", id: "A" },
      message: { conversation: "edited" },
    });
    expect(store.updateMessageContent).toHaveBeenCalledTimes(1);
    expect(store.upsertMessage).not.toHaveBeenCalled();
  });

  it("falls back to upsert when no existing row was updated", () => {
    const store = mockStore();
    store.updateMessageContent.mockReturnValue(0);
    const writer = buildWriter(store.service);
    writer.updateMessageContent({
      key: { remoteJid: "x@s", id: "A" },
      message: { conversation: "fresh" },
    });
    expect(store.upsertMessage).toHaveBeenCalledTimes(1);
  });
});

describe("StorageWriter.upsertChat", () => {
  it("requires an id and skips otherwise", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({});
    expect(store.upsertChat).not.toHaveBeenCalled();
  });

  it("converts seconds timestamp to milliseconds and flags groups", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({
      id: "g@g.us",
      subject: "Group",
      conversationTimestamp: 1700,
      unreadCount: 4,
    });
    const arg = store.upsertChat.mock.calls[0][0];
    expect(arg.id).toBe("g@g.us");
    expect(arg.name).toBe("Group");
    expect(arg.is_group).toBe(1);
    expect(arg.timestamp).toBe(1_700_000);
    expect(arg.unread_count).toBe(4);
  });

  it("supports Long-like timestamps via toNumber()", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({
      id: "x@s.whatsapp.net",
      conversationTimestamp: { toNumber: () => 1234 },
    });
    expect(store.upsertChat.mock.calls[0][0].timestamp).toBe(1_234_000);
  });
});

describe("StorageWriter.upsertChat unread counts and names", () => {
  const G = "g@g.us";
  const last = (store: MockStore) => store.upsertChat.mock.lastCall![0];

  it("keeps the stored name when an update has none", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({ id: G, subject: "Dolphins" });
    writer.upsertChat({ id: G, conversationTimestamp: 1800 });
    expect(last(store).name).toBe("Dolphins");
  });

  it("replaces a JID placeholder name when a real one arrives", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({ id: G });
    expect(last(store).name).toBe(G);
    writer.upsertChat({ id: G, name: "Dolphins" });
    expect(last(store).name).toBe("Dolphins");
  });

  it("follows a real sequence of chats.update events", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({ id: G, subject: "Dolphins", unreadCount: 0 });
    // two incoming messages
    writer.upsertChat({ id: G, unreadCount: 1 }, "delta");
    writer.upsertChat({ id: G, unreadCount: 1 }, "delta");
    expect(last(store).unread_count).toBe(2);
    // a message upsert carries no count and must not reset it
    writer.upsertChat({ id: G, conversationTimestamp: 1900 });
    expect(last(store).unread_count).toBe(2);
    // read on the phone
    writer.upsertChat({ id: G, unreadCount: 0 }, "delta");
    expect(last(store).unread_count).toBe(0);
    // marked unread by hand, then a new message
    writer.upsertChat({ id: G, unreadCount: -1 }, "delta");
    expect(last(store).unread_count).toBe(-1);
    writer.upsertChat({ id: G, unreadCount: 1 }, "delta");
    expect(last(store).unread_count).toBe(1);
    expect(last(store).name).toBe("Dolphins");
  });

  it("treats history sync counts as absolute", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({ id: G, unreadCount: 3 });
    writer.upsertChat({ id: G, unreadCount: 5 });
    expect(last(store).unread_count).toBe(5);
  });

  it("markChatRead resets the count of a known chat only", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertChat({ id: G, unreadCount: 4 });
    writer.markChatRead(G);
    expect(last(store).unread_count).toBe(0);
    const calls = store.upsertChat.mock.calls.length;
    writer.markChatRead("unknown@g.us");
    expect(store.upsertChat.mock.calls.length).toBe(calls);
  });
});

describe("nextUnreadCount", () => {
  it("ignores missing and non-numeric values", () => {
    expect(nextUnreadCount(3, undefined, "delta")).toBe(3);
    expect(nextUnreadCount(3, null, "absolute")).toBe(3);
    expect(nextUnreadCount(3, "x", "delta")).toBe(3);
  });
});

describe("StorageWriter.upsertContact", () => {
  it("is a no-op for null contact", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertContact(null);
    expect(store.upsertContact).not.toHaveBeenCalled();
  });

  it("maps id-derived number when phoneNumber is missing", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.upsertContact({
      id: "447700900111@s.whatsapp.net",
      name: "Alice",
    });
    const arg = store.upsertContact.mock.calls[0][0];
    expect(arg.jid).toBe("447700900111@s.whatsapp.net");
    expect(arg.name).toBe("Alice");
    expect(arg.number).toBe("447700900111");
    expect(arg.is_group).toBe(0);
  });
});

describe("StorageWriter.persistGroupMetadata", () => {
  it("writes meta and participants in one call", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.persistGroupMetadata({
      id: "g@g.us",
      subject: "Team",
      owner: "owner@s.whatsapp.net",
      size: 3,
      creation: 100,
      participants: [
        { id: "a@s.whatsapp.net", admin: "admin" },
        { id: "b@s.whatsapp.net", admin: null },
      ],
    });
    expect(store.upsertGroupMeta).toHaveBeenCalledTimes(1);
    expect(store.upsertGroupMeta.mock.calls[0][0]).toMatchObject({
      jid: "g@g.us",
      subject: "Team",
      owner: "owner@s.whatsapp.net",
      size: 3,
    });
    expect(store.replaceGroupParticipants).toHaveBeenCalledWith(
      "g@g.us",
      expect.arrayContaining([
        expect.objectContaining({ participant_jid: "a@s.whatsapp.net" }),
        expect.objectContaining({ participant_jid: "b@s.whatsapp.net" }),
      ]),
    );
  });

  it("skips participants when the list is empty", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.persistGroupMetadata({ id: "g@g.us", subject: "Empty" });
    expect(store.upsertGroupMeta).toHaveBeenCalledTimes(1);
    expect(store.replaceGroupParticipants).not.toHaveBeenCalled();
  });

  it("ignores null metadata or metadata without id", () => {
    const store = mockStore();
    const writer = buildWriter(store.service);
    writer.persistGroupMetadata(null);
    writer.persistGroupMetadata({ subject: "no-id" });
    expect(store.upsertGroupMeta).not.toHaveBeenCalled();
  });
});

describe("StorageWriter.mergeGroupMetadataUpdate", () => {
  const stored: StoredGroupMeta = {
    jid: "g@g.us",
    subject: "Old name",
    owner: "owner@s.whatsapp.net",
    subject_owner: null,
    size: 4,
    creation: 100,
    desc: "about",
    updated_at: 1,
  };

  function withStored(meta: StoredGroupMeta | null) {
    const store = mockStore();
    (store.service as any).getGroupMeta = vi.fn(() => meta);
    return { store, writer: buildWriter(store.service) };
  }

  it("keeps the stored subject when the update changes another field", () => {
    const { store, writer } = withStored(stored);
    writer.mergeGroupMetadataUpdate({ id: "g@g.us", announce: true });
    expect(store.upsertGroupMeta.mock.calls[0][0]).toMatchObject({
      jid: "g@g.us",
      subject: "Old name",
      owner: "owner@s.whatsapp.net",
      size: 4,
      desc: "about",
    });
    expect(store.replaceGroupParticipants).not.toHaveBeenCalled();
  });

  it("applies a renamed subject", () => {
    const { store, writer } = withStored(stored);
    writer.mergeGroupMetadataUpdate({
      id: "g@g.us",
      subject: "New name",
      size: undefined,
    });
    expect(store.upsertGroupMeta.mock.calls[0][0]).toMatchObject({
      subject: "New name",
      size: 4,
    });
  });

  it("stores a group it has not seen before", () => {
    const { store, writer } = withStored(null);
    writer.mergeGroupMetadataUpdate({ id: "n@g.us", subject: "Fresh" });
    expect(store.upsertGroupMeta.mock.calls[0][0]).toMatchObject({
      jid: "n@g.us",
      subject: "Fresh",
    });
  });

  it("ignores updates without an id", () => {
    const { store, writer } = withStored(stored);
    writer.mergeGroupMetadataUpdate({ subject: "x" });
    expect(store.upsertGroupMeta).not.toHaveBeenCalled();
  });
});

describe("StorageWriter.upsertMessage sender names", () => {
  function nameStore(existing: StoredContact | null = null) {
    const upsertContact = vi.fn<(c: StoredContact) => void>();
    const service = {
      upsertMessage: vi.fn(),
      upsertMessageQuote: vi.fn(),
      upsertMediaSource: vi.fn(),
      getContactById: vi.fn(() => existing),
      upsertContact,
    } as unknown as StoreService;
    return { service, upsertContact };
  }

  const incoming = (over: Record<string, unknown> = {}) => ({
    key: {
      remoteJid: "grp@g.us",
      id: "A",
      fromMe: false,
      participant: "123@lid",
    },
    pushName: "Alice",
    message: { conversation: "hi" },
    ...over,
  });

  it("stores the sender name of a message that arrived from history", () => {
    const { service, upsertContact } = nameStore();
    buildWriter(service).upsertMessage(incoming(), "history");
    expect(upsertContact).toHaveBeenCalledTimes(1);
    const arg = upsertContact.mock.calls[0][0];
    expect(arg.jid).toBe("123@lid");
    expect(arg.pushname).toBe("Alice");
    expect(arg.name).toBe("Alice");
  });

  it("uses the chat for a direct message", () => {
    const { service, upsertContact } = nameStore();
    buildWriter(service).upsertMessage(
      incoming({
        key: { remoteJid: "447@s.whatsapp.net", id: "B", fromMe: false },
      }),
    );
    expect(upsertContact.mock.calls[0][0].jid).toBe("447@s.whatsapp.net");
  });

  it("keeps a saved name when adding the profile name", () => {
    const { service, upsertContact } = nameStore({
      jid: "123@lid",
      name: "Alice (saved)",
      pushname: null,
      number: null,
      is_group: 0,
      is_my_contact: 1,
      updated_at: 1,
    });
    buildWriter(service).upsertMessage(incoming());
    const arg = upsertContact.mock.calls[0][0];
    expect(arg.name).toBeNull();
    expect(arg.pushname).toBe("Alice");
    expect(arg.is_my_contact).toBe(1);
  });

  it("does not write again when the name is already stored", () => {
    const { service, upsertContact } = nameStore({
      jid: "123@lid",
      name: "Alice",
      pushname: "Alice",
      number: null,
      is_group: 0,
      is_my_contact: 0,
      updated_at: 1,
    });
    buildWriter(service).upsertMessage(incoming());
    expect(upsertContact).not.toHaveBeenCalled();
  });

  it("updates a changed profile name", () => {
    const { service, upsertContact } = nameStore({
      jid: "123@lid",
      name: "Old",
      pushname: "Old",
      number: null,
      is_group: 0,
      is_my_contact: 0,
      updated_at: 1,
    });
    buildWriter(service).upsertMessage(incoming());
    expect(upsertContact.mock.calls[0][0].pushname).toBe("Alice");
  });

  it("ignores own messages, empty names and group or broadcast senders", () => {
    const { service, upsertContact } = nameStore();
    const writer = buildWriter(service);
    writer.upsertMessage(
      incoming({ key: { remoteJid: "g@g.us", id: "1", fromMe: true } }),
    );
    writer.upsertMessage(incoming({ pushName: "  " }));
    writer.upsertMessage(incoming({ pushName: undefined }));
    writer.upsertMessage(
      incoming({ key: { remoteJid: "g@g.us", id: "2", fromMe: false } }),
    );
    writer.upsertMessage(
      incoming({
        key: { remoteJid: "status@broadcast", id: "3", fromMe: false },
      }),
    );
    expect(upsertContact).not.toHaveBeenCalled();
  });
});

describe("StorageWriter.learnName", () => {
  function nameStore(existing: StoredContact | null = null) {
    const upsertContact = vi.fn<(c: StoredContact) => void>();
    const service = {
      getContactById: vi.fn(() => existing),
      upsertContact,
    } as unknown as StoreService;
    return { service, upsertContact };
  }

  it("stores the name of a group notification author", () => {
    const { service, upsertContact } = nameStore();
    buildWriter(service).learnName("77@lid", "Alice", "group-notification");
    expect(upsertContact).toHaveBeenCalledTimes(1);
    expect(upsertContact.mock.calls[0][0]).toMatchObject({
      jid: "77@lid",
      pushname: "Alice",
    });
  });

  it("skips the bot's own JID", () => {
    const { service, upsertContact } = nameStore();
    buildWriter(service, "447@s.whatsapp.net").learnName(
      "447:12@s.whatsapp.net",
      "Me",
      "group-notification",
    );
    expect(upsertContact).not.toHaveBeenCalled();
  });

  it("skips groups, broadcasts and empty names", () => {
    const { service, upsertContact } = nameStore();
    const writer = buildWriter(service);
    writer.learnName("g@g.us", "x", "s");
    writer.learnName("status@broadcast", "x", "s");
    writer.learnName("77@lid", "   ", "s");
    expect(upsertContact).not.toHaveBeenCalled();
  });
});
