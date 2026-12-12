import { describe, expect, it } from "vitest";
import { extractQuote } from "../../src/core/message-quote.js";
import { summariseReactions } from "../../src/core/reaction-summary.js";

describe("extractQuote", () => {
  const reply = (quotedMessage: object) => ({
    extendedTextMessage: {
      text: "yes",
      contextInfo: { stanzaId: "Q1", participant: "5@lid", quotedMessage },
    },
  });

  it("takes the quoted text and author", () => {
    expect(extractQuote(reply({ conversation: "coming?" }))).toEqual({
      quotedId: "Q1",
      author: "5@lid",
      text: "coming?",
    });
  });

  it("names what has no text", () => {
    expect(extractQuote(reply({ imageMessage: {} }))?.text).toBe("📷 Photo");
    expect(
      extractQuote(reply({ pollCreationMessageV3: { name: "Where?" } }))?.text,
    ).toBe("Where?");
  });

  it("works inside disappearing messages and ignores plain ones", () => {
    const wrapped = {
      ephemeralMessage: { message: reply({ conversation: "a" }) },
    };
    expect(extractQuote(wrapped)?.text).toBe("a");
    expect(extractQuote({ conversation: "hi" })).toBeNull();
  });
});

describe("summariseReactions", () => {
  const event = (who: string, text: string, fromMe = false) =>
    JSON.stringify({
      reaction: { text, key: { participant: who, fromMe } },
    });

  it("keeps each person's last reaction and drops removed ones", () => {
    expect(
      summariseReactions([
        event("a", "👍"),
        event("b", "👍"),
        event("a", "❤️"),
        event("c", "😂"),
        event("c", ""),
        event("x", "👍", true),
        "not json",
      ]),
    ).toEqual([
      { emoji: "👍", by: ["b", "me"] },
      { emoji: "❤️", by: ["a"] },
    ]);
  });
});
