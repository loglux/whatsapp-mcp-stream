import { describe, expect, it } from "vitest";
import {
  combineUnread,
  pickUnreadMessages,
} from "../../src/core/unread-digest.js";
import type { StoredMessage } from "../../src/storage/message-store.js";

const G = "120363000000000000@g.us";

function m(
  id: string,
  ts: number,
  extra: Partial<StoredMessage> = {},
): StoredMessage {
  return {
    id: `${G}:${id}`,
    chat_jid: G,
    from: "1@lid",
    to: G,
    timestamp: ts,
    from_me: 0,
    body: id,
    has_media: 0,
    type: "conversation",
    ...extra,
  };
}

describe("combineUnread", () => {
  it("keeps the largest positive count of the aliases", () => {
    expect(combineUnread([2, 0, 3])).toBe(3);
  });
  it("prefers a real count over marked unread", () => {
    expect(combineUnread([-1, 2])).toBe(2);
  });
  it("reports marked unread when that is all there is", () => {
    expect(combineUnread([0, -1])).toBe(-1);
  });
  it("is zero when nothing is unread", () => {
    expect(combineUnread([0, 0])).toBe(0);
    expect(combineUnread([])).toBe(0);
  });
});

describe("pickUnreadMessages", () => {
  const messages = [
    m("A", 1000),
    m("B", 2000),
    m("mine", 2500, { from_me: 1 }),
    m("vote", 2600, { type: "pollUpdateMessage" }),
    m("C", 3000),
    m("C", 3000),
    m("D", 4000),
  ];

  it("takes as many incoming messages as are unread, oldest first", () => {
    expect(pickUnreadMessages(messages, 2, 5).map((x) => x.body)).toEqual([
      "C",
      "D",
    ]);
  });

  it("caps at messages per chat", () => {
    expect(pickUnreadMessages(messages, 10, 3).map((x) => x.body)).toEqual([
      "B",
      "C",
      "D",
    ]);
  });

  it("shows the latest few for a chat marked unread", () => {
    expect(pickUnreadMessages(messages, -1, 2).map((x) => x.body)).toEqual([
      "C",
      "D",
    ]);
  });

  it("skips own messages and system messages", () => {
    const bodies = pickUnreadMessages(messages, 10, 10).map((x) => x.body);
    expect(bodies).not.toContain("mine");
    expect(bodies).not.toContain("vote");
  });
});
