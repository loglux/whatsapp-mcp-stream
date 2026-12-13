import { describe, expect, it } from "vitest";
import { encodeMediaSource, findMedia } from "../../src/core/media-content.js";
import { rebuildSentMessage } from "../../src/core/retry-message.js";

const row = (id: string, type: string, body = "", from_me = 1) => ({
  id,
  chat_jid: "1@s.whatsapp.net",
  from: "a",
  to: "b",
  timestamp: 1,
  from_me,
  body,
  has_media: 0,
  type,
});

const media = encodeMediaSource({
  key: { remoteJid: "1@s.whatsapp.net", id: "m", fromMe: true },
  message: { imageMessage: { caption: "look", directPath: "/x" } },
})!;

const rows = new Map(
  [
    row("text", "extendedTextMessage", "hello"),
    row("theirs", "conversation", "secret", 0),
    row("poll", "pollCreationMessage", "Where?"),
    row("photo", "imageMessage", "look"),
  ].map((r) => [r.id, r]),
);
const store = {
  getMessageById: (id: string) => rows.get(id) ?? null,
  getMediaSource: (id: string) => (id === "photo" ? media : null),
};

describe("rebuildSentMessage", () => {
  it("rebuilds own text and media", () => {
    expect(rebuildSentMessage(store, ["text"])).toEqual({
      conversation: "hello",
    });
    const photo = rebuildSentMessage(store, ["photo"]);
    expect(findMedia(photo)?.content.caption).toBe("look");
  });

  it("tries each chat alias", () => {
    expect(rebuildSentMessage(store, ["nope", "text"])).toBeDefined();
  });

  it("gives nothing for others' messages, polls and unknown ids", () => {
    for (const id of ["theirs", "poll", "nope"]) {
      expect(rebuildSentMessage(store, [id])).toBeUndefined();
    }
  });
});
