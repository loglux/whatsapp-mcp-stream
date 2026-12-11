import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { describe, expect, it } from "vitest";
import {
  catchUpPrompt,
  confirmStep,
  eventPrompt,
  registerPrompts,
  reminderPrompt,
  replyPrompt,
} from "../../src/resources/prompts.js";
import { DOC_RESOURCES } from "../../src/resources/docs.js";

const srcDir = join(import.meta.dirname, "../../src");

function registeredToolNames(): Set<string> {
  const files = [
    join(srcDir, "server.ts"),
    ...readdirSync(join(srcDir, "tools")).map((f) => join(srcDir, "tools", f)),
  ];
  const names = new Set<string>();
  for (const file of files) {
    for (const m of readFileSync(file, "utf8").matchAll(
      /server\.(?:tool|registerTool)\(\s*"([a-z_]+)"/g,
    )) {
      names.add(m[1]);
    }
  }
  return names;
}

const texts = [
  catchUpPrompt("10"),
  replyPrompt("Dolphins", "yes, I'll come"),
  eventPrompt({
    chat: "Dolphins",
    title: "Car boot sale",
    when: "Saturday 9-12",
    where: "163 Hillhall Road",
  }),
  reminderPrompt({
    chat: "Dolphins",
    when: "Friday 10:00",
    text: "bring the tickets",
    mention: "Dmitry",
  }),
];

describe("prompts", () => {
  it("only name tools and resources that exist", () => {
    const tools = registeredToolNames();
    const params = new Set(["reply_to", "max_chats", "send_at"]);
    const uris = new Set(DOC_RESOURCES.map((d) => d.uri));
    for (const text of texts) {
      const named = [...text.matchAll(/\b([a-z]+(?:_[a-z]+)+)\b/g)]
        .map((m) => m[1])
        .filter((n) => !params.has(n));
      expect(named.filter((n) => !tools.has(n))).toEqual([]);
      const linked = text.match(/docs:\/\/[a-z/-]+/g) ?? [];
      expect(linked.filter((u) => !uris.has(u))).toEqual([]);
    }
  });

  it("ask about drafts by default and follow the confirm setting", () => {
    // default (auto): the user's own text goes out, drafts are shown once
    for (const text of texts) {
      expect(text).toContain(confirmStep(undefined));
    }
    expect(confirmStep(undefined)).toMatch(
      /exact text, send it without asking/,
    );
    expect(confirmStep("auto")).toBe(confirmStep(undefined));
    expect(confirmStep("always")).toMatch(/Before sending, show me/);
    expect(confirmStep("never")).toMatch(/Send without asking/);
    expect(replyPrompt("Dolphins", "ok", "never")).toContain(
      confirmStep("never"),
    );
  });

  it("are listed and filled in over MCP", async () => {
    const server = new McpServer({ name: "test", version: "1.0.0" });
    registerPrompts(server);
    const client = new Client({ name: "test-client", version: "1.0.0" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    await Promise.all([server.connect(a), client.connect(b)]);

    const { prompts } = await client.listPrompts();
    expect(prompts.map((p) => p.name)).toEqual([
      "catch_up",
      "reply_in_chat",
      "invite_to_event",
      "schedule_reminder",
    ]);
    const reminder = prompts.find((p) => p.name === "schedule_reminder");
    expect(reminder?.arguments?.map((a) => [a.name, a.required])).toEqual([
      ["chat", true],
      ["when", true],
      ["text", true],
      ["mention", false],
      ["confirm", false],
    ]);

    const result = await client.getPrompt({
      name: "invite_to_event",
      arguments: {
        chat: "Dolphins",
        title: "Car boot sale",
        when: "Saturday 9-12",
        confirm: "always",
      },
    });
    const text = (result.messages[0].content as { text: string }).text;
    expect(text).toContain('Invite the WhatsApp chat "Dolphins"');
    expect(text).toContain("send_event");
    expect(text).not.toContain(", at ");
    expect(text).toContain(confirmStep("always"));

    await client.close();
    await server.close();
  });
});
