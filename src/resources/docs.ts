import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import type { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { log } from "../utils/logger.js";

/**
 * The user documentation in docs/, served to the model as MCP resources so
 * people and the assistant read the same text. Keep this list in step with
 * docs/ — tests/unit/docs-resources.test.ts checks both directions.
 */
export const DOC_RESOURCES: ReadonlyArray<{
  file: string;
  uri: string;
  title: string;
  description: string;
}> = [
  {
    file: "workflows.md",
    uri: "docs://workflows",
    title: "Workflows",
    description:
      "Common requests (catch up, find, poll, event, reminder, edit/delete, react, send files) and which tools to call, in order.",
  },
  {
    file: "tools/messages.md",
    uri: "docs://tools/messages",
    title: "Messages",
    description:
      "Reading, searching, unread digest, send_message with reply_to and mentions, reactions, edit, delete, mark_read: parameters and limits.",
  },
  {
    file: "tools/scheduling.md",
    uri: "docs://tools/scheduling",
    title: "Scheduled messages",
    description:
      "schedule_message, list and cancel; send_at format, statuses, missed and failed jobs.",
  },
  {
    file: "tools/polls.md",
    uri: "docs://tools/polls",
    title: "Polls",
    description:
      "send_poll settings (single/multiple, max_answers, anonymous, added options, ends_at) and get_poll_results.",
  },
  {
    file: "tools/events.md",
    uri: "docs://tools/events",
    title: "Events",
    description:
      "send_event (times with an offset, place, extra guests) and get_event_responses.",
  },
  {
    file: "tools/media.md",
    uri: "docs://tools/media",
    title: "Media",
    description:
      "send_media, stage_media, download_media, local files and the upload API.",
  },
  {
    file: "tools/chats-contacts.md",
    uri: "docs://tools/chats-contacts",
    title: "Chats and contacts",
    description:
      "Finding chats, groups and contacts by name or number, group info for mentions, group audit tools.",
  },
  {
    file: "tools/notifications.md",
    uri: "docs://tools/notifications",
    title: "Notifications",
    description:
      "The /api/events stream of new incoming messages, its filters, get/update_notification_settings, and the human-only auto-reply list.",
  },
  {
    file: "tools/account.md",
    uri: "docs://tools/account",
    title: "Account",
    description: "QR linking, auth status, logout and resync.",
  },
  {
    file: "channel.md",
    uri: "docs://channel",
    title: "Claude Code channel",
    description:
      "Running Claude Code as an always-on assistant that is woken by new WhatsApp messages: requirements, setup files, tmux, safety, troubleshooting.",
  },
  {
    file: "getting-started.md",
    uri: "docs://getting-started",
    title: "Getting started",
    description:
      "Running the server, linking WhatsApp, connecting an MCP client.",
  },
  {
    file: "configuration.md",
    uri: "docs://configuration",
    title: "Configuration",
    description: "Environment variables and admin UI settings.",
  },
  {
    file: "data-and-reliability.md",
    uri: "docs://data-and-reliability",
    title: "Data and reliability",
    description:
      "What is stored where, backups, recovery from disconnects, duplicate protection and idempotency keys.",
  },
  {
    file: "security.md",
    uri: "docs://security",
    title: "Security",
    description: "Authentication posture and safe use.",
  },
  {
    file: "troubleshooting.md",
    uri: "docs://troubleshooting",
    title: "Troubleshooting",
    description:
      "Known problems: QR, DNS on some NAS hosts, error 479, stale tool lists, unread counts.",
  },
];

/** docs/ next to dist/ (or src/ in tests); DOCS_DIR overrides it. */
export function docsDir(): string {
  if (process.env.DOCS_DIR) return process.env.DOCS_DIR;
  const here = path.dirname(fileURLToPath(import.meta.url));
  return path.resolve(here, "..", "..", "docs");
}

export function registerDocResources(server: McpServer): void {
  const dir = docsDir();
  if (!fs.existsSync(dir)) {
    log.warn({ dir }, "docs/ not found; documentation resources disabled");
    return;
  }
  for (const doc of DOC_RESOURCES) {
    server.registerResource(
      doc.uri.replace("docs://", "docs-").replace(/\//g, "-"),
      doc.uri,
      {
        title: doc.title,
        description: doc.description,
        mimeType: "text/markdown",
      },
      async (uri) => ({
        contents: [
          {
            uri: uri.href,
            mimeType: "text/markdown",
            text: fs.readFileSync(path.join(dir, doc.file), "utf8"),
          },
        ],
      }),
    );
  }
}
