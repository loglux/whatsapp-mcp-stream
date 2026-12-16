import { describe, expect, it, vi } from "vitest";
import type { BinaryNode } from "baileys";
import {
  attachCallerNames,
  attachGroupNotificationNames,
  callerName,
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

const call = (attrs: Record<string, string>): BinaryNode => ({
  tag: "call",
  attrs: { from: "166@lid", ...attrs },
  content: [],
});

describe("callerName", () => {
  it("returns the caller and the name from a call packet", () => {
    expect(callerName(call({ notify: "Techwelt IT" }))).toEqual({
      jid: "166@lid",
      name: "Techwelt IT",
    });
  });

  it("trims the name", () => {
    expect(callerName(call({ notify: "  Bob " }))?.name).toBe("Bob");
  });

  it("needs a name and a caller", () => {
    expect(callerName(call({}))).toBeNull();
    expect(callerName(call({ notify: " " }))).toBeNull();
    expect(callerName(call({ notify: "Bob", from: "" }))).toBeNull();
  });

  it("ignores groups, broadcasts, other tags and empty input", () => {
    expect(callerName(call({ notify: "Bob", from: "1@g.us" }))).toBeNull();
    expect(
      callerName(call({ notify: "Bob", from: "status@broadcast" })),
    ).toBeNull();
    expect(
      callerName({ tag: "message", attrs: { from: "1@lid", notify: "Bob" } }),
    ).toBeNull();
    expect(callerName(undefined)).toBeNull();
  });
});

describe("attachCallerNames", () => {
  it("listens for call packets and reports each caller name", () => {
    let handler: ((n: BinaryNode) => void) | undefined;
    const on = vi.fn((event: string, fn: (n: BinaryNode) => void) => {
      expect(event).toBe("CB:call");
      handler = fn;
    });
    const learn = vi.fn();
    attachCallerNames({ on }, learn);
    handler!(call({ notify: "Techwelt IT" }));
    handler!(call({}));
    expect(learn).toHaveBeenCalledTimes(1);
    expect(learn).toHaveBeenCalledWith("166@lid", "Techwelt IT");
  });
});
