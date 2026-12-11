import { describe, expect, it } from "vitest";
import { generateWAMessageContent } from "baileys";
import {
  applyMentionTokens,
  resolveMentions,
} from "../../src/core/mentions.js";

const participants = [
  {
    id: "236974854172792@lid",
    phoneNumber: "447523912246@s.whatsapp.net",
    name: "Dmitry",
  },
  {
    id: "139054012199072@lid",
    phoneNumber: "447761492029@s.whatsapp.net",
    name: "Svetlana",
  },
  { id: "168251132797122@lid", phoneNumber: null, name: "Katya" },
];

describe("resolveMentions", () => {
  it("matches by LID, phone JID, phone number and name", () => {
    const r = resolveMentions(participants, [
      "236974854172792@lid",
      "447761492029@s.whatsapp.net",
      "+44 7523 912246",
      "katya",
    ]);
    expect(r.map((m) => m.jid)).toEqual([
      "236974854172792@lid",
      "139054012199072@lid",
      "168251132797122@lid",
    ]);
    expect(r[0].token).toBe("@236974854172792");
  });

  it("accepts a leading @ and drops duplicates", () => {
    const r = resolveMentions(participants, ["@Dmitry", "dmitry"]);
    expect(r).toHaveLength(1);
  });

  it("rejects unknown and ambiguous mentions", () => {
    expect(() => resolveMentions(participants, ["Boris"])).toThrow(
      /No group participant/,
    );
    const twins = [
      { id: "1@lid", name: "Anna" },
      { id: "2@lid", name: "anna" },
    ];
    expect(() => resolveMentions(twins, ["Anna"])).toThrow(/several/);
  });

  it("does not match short digit strings", () => {
    expect(() => resolveMentions(participants, ["2246"])).toThrow();
  });
});

describe("applyMentionTokens", () => {
  const [dmitry, svetlana] = resolveMentions(participants, [
    "Dmitry",
    "Svetlana",
  ]);

  it("replaces @Name written in the text", () => {
    expect(
      applyMentionTokens("@Dmitry, are you coming? @svetlana too", [
        dmitry,
        svetlana,
      ]),
    ).toBe("@236974854172792, are you coming? @139054012199072 too");
  });

  it("adds missing mentions at the start", () => {
    expect(applyMentionTokens("Meeting at 7", [dmitry, svetlana])).toBe(
      "@236974854172792 @139054012199072 Meeting at 7",
    );
  });

  it("keeps tokens already in the text and does not touch longer words", () => {
    expect(applyMentionTokens("hi @236974854172792", [dmitry])).toBe(
      "hi @236974854172792",
    );
    expect(applyMentionTokens("@Dmitryevich said", [dmitry])).toBe(
      "@236974854172792 @Dmitryevich said",
    );
  });
});

describe("Baileys mention message", () => {
  it("puts the mentioned JIDs into contextInfo", async () => {
    const content = await generateWAMessageContent(
      { text: "@236974854172792 hi", mentions: ["236974854172792@lid"] },
      { upload: (async () => ({})) as any },
    );
    expect(content.extendedTextMessage?.contextInfo?.mentionedJid).toEqual([
      "236974854172792@lid",
    ]);
  });
});
