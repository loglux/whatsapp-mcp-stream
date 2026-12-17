import { describe, expect, it, vi } from "vitest";
import type { BinaryNode } from "baileys";
import {
  attachCallerNames,
  callerName,
} from "../../src/services/caller-names.js";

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
