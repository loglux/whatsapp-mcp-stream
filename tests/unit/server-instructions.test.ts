import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { SERVER_INSTRUCTIONS } from "../../src/core/server-instructions.js";

const srcDir = join(import.meta.dirname, "../../src");

function registeredToolNames(): Set<string> {
  const files = [
    join(srcDir, "server.ts"),
    ...readdirSync(join(srcDir, "tools")).map((f) => join(srcDir, "tools", f)),
  ];
  const names = new Set<string>();
  for (const file of files) {
    const text = readFileSync(file, "utf8");
    for (const m of text.matchAll(
      /server\.(?:tool|registerTool)\(\s*"([a-z_]+)"/g,
    )) {
      names.add(m[1]);
    }
  }
  return names;
}

describe("SERVER_INSTRUCTIONS", () => {
  it("only names tools that are registered", () => {
    const registered = registeredToolNames();
    expect(registered.size).toBeGreaterThan(30);
    const mentioned = new Set(
      [
        ...SERVER_INSTRUCTIONS.replace(/<[^>]*>/g, "").matchAll(
          /\b([a-z]+(?:_[a-z]+)+)\b/g,
        ),
      ].map((m) => m[1]),
    );
    // Parameter names that are not tools.
    for (const param of [
      "reply_to",
      "chat_id",
      "idempotency_key",
      "send_at",
      "auto_reply_chats",
    ]) {
      mentioned.delete(param);
    }
    const unknown = [...mentioned].filter((name) => !registered.has(name));
    expect(unknown).toEqual([]);
  });

  it("covers the ID format and the irreversible delete", () => {
    expect(SERVER_INSTRUCTIONS).toContain("<chat_jid>:<message_key_id>");
    expect(SERVER_INSTRUCTIONS).toMatch(/delete_message cannot be undone/);
  });
});

describe("TOOL_EXECUTION_METADATA", () => {
  it("has annotations for every registered tool", () => {
    const server = readFileSync(join(srcDir, "server.ts"), "utf8");
    const table = server.slice(
      server.indexOf("const TOOL_EXECUTION_METADATA"),
      server.indexOf("};", server.indexOf("const TOOL_EXECUTION_METADATA")),
    );
    const annotated = new Set(
      [...table.matchAll(/^ {2}([a-z_]+): \{/gm)].map((m) => m[1]),
    );
    const missing = [...registeredToolNames()].filter(
      (name) => !annotated.has(name),
    );
    expect(missing).toEqual([]);
  });
});
