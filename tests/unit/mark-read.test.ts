import { describe, expect, it } from "vitest";
import { chatModificationToAppPatch } from "baileys";
import {
  buildQuotedFromStored,
  messageTimestampSeconds,
  pickRecentMessages,
} from "../../src/core/quoted-message.js";

const GROUP = "120363000000000000@g.us";

function msg(id: string, ts: number, extra: Record<string, unknown> = {}) {
  return {
    key: { remoteJid: GROUP, id, fromMe: false, participant: "1@lid" },
    messageTimestamp: ts,
    ...extra,
  };
}

describe("messageTimestampSeconds", () => {
  it("reads numbers, Long-like values and strings", () => {
    expect(messageTimestampSeconds({ messageTimestamp: 1700000000 })).toBe(
      1700000000,
    );
    expect(
      messageTimestampSeconds({
        messageTimestamp: { toNumber: () => 1700000001 },
      }),
    ).toBe(1700000001);
    expect(messageTimestampSeconds({ messageTimestamp: "1700000002" })).toBe(
      1700000002,
    );
    expect(messageTimestampSeconds({})).toBe(0);
  });
});

describe("pickRecentMessages", () => {
  it("keeps the newest, drops duplicates and returns them oldest first", () => {
    const picked = pickRecentMessages(
      [msg("A", 10), msg("C", 30), msg("B", 20), msg("C", 30), msg("D", 40)],
      3,
    );
    expect(picked.map((m) => m.key.id)).toEqual(["B", "C", "D"]);
  });

  it("skips entries without a full key", () => {
    const picked = pickRecentMessages(
      [msg("A", 10), { key: { id: "X" }, messageTimestamp: 99 }, {}],
      5,
    );
    expect(picked.map((m) => m.key.id)).toEqual(["A"]);
  });
});

describe("markRead app-state patch", () => {
  it("accepts a message rebuilt from the database as the last message", () => {
    const last = buildQuotedFromStored({
      id: `${GROUP}:3EB0ABCDEF`,
      chat_jid: GROUP,
      from: "236974854172792@lid",
      to: GROUP,
      timestamp: 1796982658000,
      from_me: 0,
      body: "hi",
      has_media: 0,
      type: "conversation",
    });
    const patch = chatModificationToAppPatch(
      {
        markRead: true,
        lastMessages: [
          {
            key: { ...last.key },
            messageTimestamp: messageTimestampSeconds(last),
          },
        ],
      },
      GROUP,
    );
    expect(patch.index).toEqual(["markChatAsRead", GROUP]);
    const action = patch.syncAction.markChatAsReadAction;
    expect(action?.read).toBe(true);
    expect(Number(action?.messageRange?.lastMessageTimestamp)).toBe(1796982658);
    expect(action?.messageRange?.messages?.[0]?.key?.participant).toBe(
      "236974854172792@lid",
    );
  });

  it("rejects a group message from someone else without a participant", () => {
    expect(() =>
      chatModificationToAppPatch(
        {
          markRead: true,
          lastMessages: [
            {
              key: { remoteJid: GROUP, id: "X", fromMe: false },
              messageTimestamp: 1,
            },
          ],
        },
        GROUP,
      ),
    ).toThrow(/participant/);
  });
});
