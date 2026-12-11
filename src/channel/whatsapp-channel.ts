#!/usr/bin/env node
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { createChannelServer, runBridge } from "./bridge.js";

/**
 * Claude Code channel for the WhatsApp server: Claude Code starts this
 * process (stdio) and gets every new incoming message as a channel event.
 *
 *   WHATSAPP_EVENTS_URL   default http://localhost:3003/api/events;
 *                         several sources can be listed, separated by commas
 *
 * stdout carries the protocol, so logs go to stderr.
 */
const eventsUrls = (
  process.env.WHATSAPP_EVENTS_URL || "http://localhost:3003/api/events"
)
  .split(",")
  .map((u) => u.trim())
  .filter(Boolean);
const log = (line: string) =>
  process.stderr.write(`[whatsapp-channel] ${line}\n`);

const server = createChannelServer();
await server.connect(new StdioServerTransport());
log(`started, following ${eventsUrls.join(", ")}`);

const stop = new AbortController();
process.on("SIGINT", () => stop.abort());
process.on("SIGTERM", () => stop.abort());
process.stdin.on("close", () => stop.abort());

await Promise.all(
  eventsUrls.map((eventsUrl) =>
    runBridge({
      server,
      eventsUrl,
      log: (line) => log(`${eventsUrl}: ${line}`),
      signal: stop.signal,
    }),
  ),
);
await server.close();
