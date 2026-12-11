import { describe, expect, it } from "vitest";
import { generateWAMessageFromContent, proto } from "baileys";
import {
  buildQuotedFromStored,
  checkDeletable,
  checkEditable,
  parseMessageRef,
} from "../../src/core/quoted-message.js";
import type { StoredMessage } from "../../src/storage/message-store.js";

const GROUP = "120363000000000000@g.us";
const DM = "447700900123@s.whatsapp.net";
const ME = "447700900999@s.whatsapp.net";

function stored(overrides: Partial<StoredMessage>): StoredMessage {
  return {
    id: `${GROUP}:3EB0ABCDEF`,
    chat_jid: GROUP,
    from: "447700900555@s.whatsapp.net",
    to: GROUP,
    timestamp: 1765400000000,
    from_me: 0,
    body: "See you at 7?",
    has_media: 0,
    type: "conversation",
    ...overrides,
  };
}

describe("parseMessageRef", () => {
  it("splits a full message id into chat and key id", () => {
    expect(parseMessageRef(`${GROUP}:3EB0ABCDEF`, DM)).toEqual({
      chatJid: GROUP,
      keyId: "3EB0ABCDEF",
    });
  });

  it("splits on the last colon so device suffixes stay in the JID", () => {
    expect(parseMessageRef("447700900123:12@s.whatsapp.net:ABC", DM)).toEqual({
      chatJid: "447700900123:12@s.whatsapp.net",
      keyId: "ABC",
    });
  });

  it("takes a bare key id to belong to the recipient chat", () => {
    expect(parseMessageRef("  3EB0ABCDEF ", DM)).toEqual({
      chatJid: DM,
      keyId: "3EB0ABCDEF",
    });
  });

  it("rejects empty and malformed values", () => {
    expect(parseMessageRef("", DM)).toBeNull();
    expect(parseMessageRef("   ", DM)).toBeNull();
    expect(parseMessageRef(`${GROUP}:`, DM)).toBeNull();
    expect(parseMessageRef(":ABC", DM)).toBeNull();
  });
});

describe("buildQuotedFromStored", () => {
  it("quotes a group text message from another participant", () => {
    expect(buildQuotedFromStored(stored({}))).toEqual({
      key: {
        remoteJid: GROUP,
        id: "3EB0ABCDEF",
        fromMe: false,
        participant: "447700900555@s.whatsapp.net",
      },
      message: { conversation: "See you at 7?" },
      messageTimestamp: 1765400000,
    });
  });

  it("omits the participant for own messages and direct chats", () => {
    const own = buildQuotedFromStored(stored({ from_me: 1, from: ME }));
    expect(own.key).toEqual({
      remoteJid: GROUP,
      id: "3EB0ABCDEF",
      fromMe: true,
    });

    const direct = buildQuotedFromStored(
      stored({ id: `${DM}:XYZ`, chat_jid: DM, to: DM, from: DM }),
    );
    expect(direct.key).toEqual({ remoteJid: DM, id: "XYZ", fromMe: false });
  });

  it("keeps the media type so the quote shows as a photo with its caption", () => {
    expect(
      buildQuotedFromStored(stored({ type: "imageMessage", body: "Menu" }))
        .message,
    ).toEqual({ imageMessage: { caption: "Menu" } });
    expect(
      buildQuotedFromStored(stored({ type: "documentMessage", body: "" }))
        .message,
    ).toEqual({ documentMessage: {} });
    expect(
      buildQuotedFromStored(stored({ type: "audioMessage", body: "" })).message,
    ).toEqual({ audioMessage: {} });
  });
});

describe("Baileys quoted reply", () => {
  it("builds contextInfo from a stored group message", () => {
    const quoted = buildQuotedFromStored(stored({}));
    const reply = generateWAMessageFromContent(
      GROUP,
      { extendedTextMessage: { text: "Yes, 7 works" } },
      { userJid: ME, quoted },
    );
    const ctx = reply.message?.extendedTextMessage?.contextInfo;
    expect(ctx?.stanzaId).toBe("3EB0ABCDEF");
    expect(ctx?.participant).toBe("447700900555@s.whatsapp.net");
    expect(ctx?.quotedMessage?.conversation).toBe("See you at 7?");
    expect(ctx?.remoteJid).toBeFalsy();

    // Survives a protobuf round trip, as it would on the wire.
    const wire = proto.Message.decode(
      proto.Message.encode(reply.message!).finish(),
    );
    expect(wire.extendedTextMessage?.contextInfo?.stanzaId).toBe("3EB0ABCDEF");
  });

  it("uses our own JID as participant when quoting our own message", () => {
    const quoted = buildQuotedFromStored(stored({ from_me: 1, from: ME }));
    const reply = generateWAMessageFromContent(
      GROUP,
      { extendedTextMessage: { text: "Correction: 8" } },
      { userJid: ME, quoted },
    );
    expect(reply.message?.extendedTextMessage?.contextInfo?.participant).toBe(
      ME,
    );
  });
});

describe("checkEditable", () => {
  const now = 1_800_000_000_000;
  const own = (message: any, ageMs: number) => ({
    key: { remoteJid: GROUP, id: "X", fromMe: true },
    message,
    messageTimestamp: Math.floor((now - ageMs) / 1000),
  });

  it("allows our own recent text messages", () => {
    expect(checkEditable(own({ conversation: "hi" }, 60_000), now)).toEqual({
      ok: true,
    });
    expect(
      checkEditable(
        own(
          { messageContextInfo: {}, extendedTextMessage: { text: "hi" } },
          14 * 60_000,
        ),
        now,
      ),
    ).toEqual({ ok: true });
  });

  it("refuses other people's messages", () => {
    const msg = { ...own({ conversation: "hi" }, 0), key: { fromMe: false } };
    expect(checkEditable(msg, now)).toMatchObject({
      ok: false,
      reason: expect.stringMatching(/own messages/),
    });
  });

  it("refuses non-text messages such as polls and photos", () => {
    expect(
      checkEditable(own({ imageMessage: { caption: "x" } }, 0), now),
    ).toMatchObject({
      ok: false,
      reason: expect.stringMatching(/imageMessage/),
    });
  });

  it("refuses edits after 15 minutes", () => {
    expect(
      checkEditable(own({ conversation: "hi" }, 16 * 60_000), now),
    ).toMatchObject({ ok: false, reason: expect.stringMatching(/15 minutes/) });
  });

  it("works with a message rebuilt from the database", () => {
    const rebuilt = buildQuotedFromStored(
      stored({ from_me: 1, from: ME, timestamp: now - 60_000 }),
    );
    expect(checkEditable(rebuilt, now)).toEqual({ ok: true });
  });
});

describe("checkDeletable", () => {
  const now = 1_800_000_000_000;
  const msg = (fromMe: boolean, ageMs: number) => ({
    key: { remoteJid: GROUP, id: "X", fromMe },
    message: { pollCreationMessageV3: { name: "q" } },
    messageTimestamp: Math.floor((now - ageMs) / 1000),
  });

  it("allows our own messages of any type within the window", () => {
    expect(checkDeletable(msg(true, 60 * 60_000), now)).toEqual({ ok: true });
    expect(checkDeletable(msg(true, 59 * 60 * 60_000), now)).toEqual({
      ok: true,
    });
  });

  it("refuses other people's messages", () => {
    expect(checkDeletable(msg(false, 0), now)).toMatchObject({
      ok: false,
      reason: expect.stringMatching(/own messages/),
    });
  });

  it("refuses messages older than the delete window", () => {
    expect(checkDeletable(msg(true, 61 * 60 * 60_000), now)).toMatchObject({
      ok: false,
      reason: expect.stringMatching(/2\.5 days/),
    });
  });
});
