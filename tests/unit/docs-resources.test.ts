import { readdirSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { describe, expect, it } from "vitest";
import {
  DOC_RESOURCES,
  docsDir,
  registerDocResources,
} from "../../src/resources/docs.js";
import { SERVER_INSTRUCTIONS } from "../../src/core/server-instructions.js";

function markdownFiles(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const full = join(dir, name);
    if (statSync(full).isDirectory()) return markdownFiles(full);
    return name.endsWith(".md") ? [relative(docsDir(), full)] : [];
  });
}

describe("documentation resources", () => {
  it("publishes every page in docs/ except the index, and nothing else", () => {
    const files = markdownFiles(docsDir())
      .filter((f) => f !== "README.md")
      .sort();
    expect(DOC_RESOURCES.map((d) => d.file).sort()).toEqual(files);
  });

  it("only points the model at resources that exist", () => {
    const uris = new Set(DOC_RESOURCES.map((d) => d.uri));
    const mentioned = SERVER_INSTRUCTIONS.match(/docs:\/\/[a-z/-]+/g) ?? [];
    expect(mentioned.length).toBeGreaterThan(0);
    expect(mentioned.filter((u) => !uris.has(u))).toEqual([]);
  });

  it("lists and reads the pages over MCP", async () => {
    const server = new McpServer({ name: "test", version: "1.0.0" });
    registerDocResources(server);
    const client = new Client({ name: "test-client", version: "1.0.0" });
    const [a, b] = InMemoryTransport.createLinkedPair();
    await Promise.all([server.connect(a), client.connect(b)]);

    const { resources } = await client.listResources();
    expect(resources.map((r) => r.uri)).toEqual(
      DOC_RESOURCES.map((d) => d.uri),
    );
    expect(resources[0]).toMatchObject({
      mimeType: "text/markdown",
      title: "Workflows",
    });

    const read = await client.readResource({ uri: "docs://tools/polls" });
    const text = (read.contents[0] as { text: string }).text;
    expect(text).toMatch(/^# Polls/);
    expect(text).toContain("ends_at");

    await client.close();
    await server.close();
  });
});
