import { describe, expect, it } from "vitest";
import { proto } from "baileys";
import { normalizeReactionEmoji } from "../../src/core/reaction.js";

describe("normalizeReactionEmoji", () => {
  it("accepts single emoji, including composed ones", () => {
    for (const emoji of ["👍", "❤️", "😂", "👍🏽", "👨‍👩‍👧", "🇬🇧", "1️⃣", "🙏"]) {
      expect(normalizeReactionEmoji(emoji)).toBe(emoji);
    }
  });

  it("trims surrounding whitespace", () => {
    expect(normalizeReactionEmoji(" 🔥 ")).toBe("🔥");
  });

  it("treats an empty value as removing the reaction", () => {
    expect(normalizeReactionEmoji("")).toBe("");
    expect(normalizeReactionEmoji("  ")).toBe("");
  });

  it("rejects text, several emoji and plain symbols", () => {
    for (const bad of ["ok", "like", "👍👍", "👍 ok", "+", "1", "а"]) {
      expect(() => normalizeReactionEmoji(bad)).toThrow(/single emoji/);
    }
  });
});

describe("reaction message", () => {
  it("encodes the target key so WhatsApp can attach the reaction", () => {
    const key = {
      remoteJid: "120363000000000000@g.us",
      id: "3EB0ABCDEF",
      fromMe: false,
      participant: "236974854172792@lid",
    };
    const wire = proto.Message.decode(
      proto.Message.encode({
        reactionMessage: { key, text: "👍", senderTimestampMs: 1 },
      }).finish(),
    );
    expect(wire.reactionMessage?.text).toBe("👍");
    expect(wire.reactionMessage?.key).toMatchObject(key);
  });
});
