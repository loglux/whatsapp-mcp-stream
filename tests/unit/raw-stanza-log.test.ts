import { describe, expect, it } from "vitest";
import type { BinaryNode } from "baileys";
import {
  formatStanzaLine,
  rawStanzaLogEnabled,
  rawStanzaLogPath,
  shouldLogStanza,
} from "../../src/services/raw-stanza-log.js";

const node = (
  tag: string,
  attrs: Record<string, string> = {},
  content?: BinaryNode[] | Uint8Array,
): BinaryNode => ({ tag, attrs, content });

describe("shouldLogStanza", () => {
  it("records group notifications", () => {
    expect(
      shouldLogStanza(
        node("notification", { type: "w:gp2" }, [node("create")]),
      ),
    ).toBe(true);
  });

  it("records iq results that carry groups or participants", () => {
    const iq = node("iq", { type: "result" }, [
      node("group", {}, [node("participant", { jid: "1@lid" })]),
    ]);
    expect(shouldLogStanza(iq)).toBe(true);
  });

  it("ignores unrelated iq results", () => {
    expect(
      shouldLogStanza(node("iq", { type: "result" }, [node("ping")])),
    ).toBe(false);
  });

  it("never records message packets, even with a notify name", () => {
    expect(shouldLogStanza(node("message", { notify: "Someone" }))).toBe(false);
  });

  it("skips receipts, acks, presence, chat state, statuses and calls", () => {
    for (const tag of [
      "receipt",
      "ack",
      "presence",
      "chatstate",
      "status",
      "call",
    ]) {
      expect(shouldLogStanza(node(tag, { notify: "x" }))).toBe(false);
    }
  });

  it("records other packets that carry a notify name, at any depth", () => {
    expect(
      shouldLogStanza(node("other", {}, [node("offer", { notify: "A" })])),
    ).toBe(true);
    expect(shouldLogStanza(node("other", {}, [node("offer")]))).toBe(false);
  });

  it("does not fail on binary content", () => {
    expect(shouldLogStanza(node("iq", {}, new Uint8Array([1, 2, 3])))).toBe(
      false,
    );
  });
});

describe("formatStanzaLine", () => {
  it("returns one JSON line with the xml text", () => {
    const line = formatStanzaLine(
      node("notification", { type: "w:gp2" }, [
        node("add", {}, [node("participant", { jid: "1@lid" })]),
      ]),
      1000,
    );
    expect(line).not.toBeNull();
    expect(line!.endsWith("\n")).toBe(true);
    const parsed = JSON.parse(line!);
    expect(parsed.ts).toBe(1000);
    expect(parsed.tag).toBe("notification");
    expect(parsed.xml).toContain("participant");
  });

  it("returns null for packets that are not recorded", () => {
    expect(formatStanzaLine(node("message"))).toBeNull();
  });

  it("cuts very long packets", () => {
    const big = node("notification", { type: "x", data: "a".repeat(50_000) });
    const parsed = JSON.parse(formatStanzaLine(big)!);
    expect(parsed.xml.length).toBeLessThan(21_000);
    expect(parsed.xml).toContain("[cut");
  });
});

describe("settings", () => {
  it("is off unless WA_RAW_STANZA_LOG=1", () => {
    expect(rawStanzaLogEnabled({})).toBe(false);
    expect(rawStanzaLogEnabled({ WA_RAW_STANZA_LOG: "0" })).toBe(false);
    expect(rawStanzaLogEnabled({ WA_RAW_STANZA_LOG: "1" })).toBe(true);
  });

  it("has a default path and accepts an override", () => {
    expect(rawStanzaLogPath({})).toBe("/app/logs/wa-stanzas.log");
    expect(rawStanzaLogPath({ WA_RAW_STANZA_PATH: "/x/y.log" })).toBe(
      "/x/y.log",
    );
  });
});
