import { describe, expect, it, vi } from "vitest";
import type { BinaryNode } from "baileys";
import {
  attachGroupNotificationNames,
  groupNotificationAuthorName,
} from "../../src/services/group-notification-names.js";

const notification = (attrs: Record<string, string>): BinaryNode => ({
  tag: "notification",
  attrs: { from: "123@g.us", type: "w:gp2", ...attrs },
  content: [],
});

describe("groupNotificationAuthorName", () => {
  it("returns the author and the name of a group notification", () => {
    expect(
      groupNotificationAuthorName(
        notification({ participant: "77@lid", notify: "Alice" }),
      ),
    ).toEqual({ jid: "77@lid", name: "Alice" });
  });

  it("trims the name", () => {
    expect(
      groupNotificationAuthorName(
        notification({ participant: "77@lid", notify: "  Alice " }),
      )?.name,
    ).toBe("Alice");
  });

  it("ignores other notification types", () => {
    expect(
      groupNotificationAuthorName(
        notification({ type: "contacts", participant: "77@lid", notify: "A" }),
      ),
    ).toBeNull();
  });

  it("needs both the author and the name", () => {
    expect(
      groupNotificationAuthorName(notification({ notify: "Alice" })),
    ).toBeNull();
    expect(
      groupNotificationAuthorName(notification({ participant: "77@lid" })),
    ).toBeNull();
    expect(
      groupNotificationAuthorName(
        notification({ participant: "77@lid", notify: "  " }),
      ),
    ).toBeNull();
  });

  it("ignores a group or broadcast as author and non-notifications", () => {
    expect(
      groupNotificationAuthorName(
        notification({ participant: "5@g.us", notify: "x" }),
      ),
    ).toBeNull();
    expect(
      groupNotificationAuthorName({
        tag: "message",
        attrs: { type: "w:gp2", participant: "77@lid", notify: "x" },
      }),
    ).toBeNull();
    expect(groupNotificationAuthorName(null)).toBeNull();
  });
});

describe("attachGroupNotificationNames", () => {
  it("listens for group notifications and reports each author name", () => {
    let handler: ((n: BinaryNode) => void) | undefined;
    const on = vi.fn((event: string, fn: (n: BinaryNode) => void) => {
      expect(event).toBe("CB:notification,type:w:gp2");
      handler = fn;
    });
    const learn = vi.fn();
    attachGroupNotificationNames({ on }, learn);
    handler!(notification({ participant: "77@lid", notify: "Alice" }));
    handler!(notification({ participant: "88@lid" }));
    expect(learn).toHaveBeenCalledTimes(1);
    expect(learn).toHaveBeenCalledWith("77@lid", "Alice");
  });
});
