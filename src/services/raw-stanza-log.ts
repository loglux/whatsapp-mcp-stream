import fs from "fs";
import { binaryNodeToString, type BinaryNode } from "baileys";
import { log } from "../utils/logger.js";
import { rotateFile, rotationLimitsFromEnv } from "../utils/log-rotation.js";

/**
 * Optional debugging aid: writes the raw WhatsApp packets (before Baileys
 * parses them) that are about groups, participants and notifications, plus any
 * other non-message packet that carries a `notify` (display name) attribute.
 *
 * Off by default (`WA_RAW_STANZA_LOG=1` turns it on). Message packets are never
 * written, so message text and media do not end up in this file. It exists to
 * answer "what did WhatsApp actually send?" when Baileys drops something, for
 * example the names of group members who have not written yet.
 */

const MAX_LINE_CHARS = 20_000;

/** Child tags of an `iq` result that make it worth recording. */
const IQ_INTERESTING_TAGS = new Set([
  "group",
  "groups",
  "participant",
  "participating",
  "usync",
  "contact",
  "profile",
]);

function hasInterestingDescendant(
  node: BinaryNode,
  tags: Set<string>,
): boolean {
  if (tags.has(node.tag)) return true;
  if (!Array.isArray(node.content)) return false;
  return node.content.some(
    (child) =>
      child !== null &&
      typeof child === "object" &&
      !(child instanceof Uint8Array) &&
      hasInterestingDescendant(child as BinaryNode, tags),
  );
}

function hasNotifyAttribute(node: BinaryNode): boolean {
  if (node.attrs && node.attrs.notify) return true;
  if (!Array.isArray(node.content)) return false;
  return node.content.some(
    (child) =>
      child !== null &&
      typeof child === "object" &&
      !(child instanceof Uint8Array) &&
      hasNotifyAttribute(child as BinaryNode),
  );
}

/** Decides whether a received packet should be written to the raw log. */
export function shouldLogStanza(node: BinaryNode): boolean {
  switch (node.tag) {
    case "message":
    case "receipt":
    case "ack":
    case "presence":
    case "chatstate":
    case "status":
    case "call":
      // Messages carry user content, statuses (stories) and calls are other
      // people's activity, the rest is high-volume noise.
      return false;
    case "notification":
      return true;
    case "iq":
      return hasInterestingDescendant(node, IQ_INTERESTING_TAGS);
    default:
      return hasNotifyAttribute(node);
  }
}

export function rawStanzaLogEnabled(
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  return (env.WA_RAW_STANZA_LOG || "").toLowerCase() === "1";
}

export function rawStanzaLogPath(env: NodeJS.ProcessEnv = process.env): string {
  return env.WA_RAW_STANZA_PATH || "/app/logs/wa-stanzas.log";
}

/** One JSON line for the file, or null when the packet is not recorded. */
export function formatStanzaLine(
  node: BinaryNode,
  now: number = Date.now(),
): string | null {
  if (!shouldLogStanza(node)) return null;
  let xml = binaryNodeToString(node);
  if (xml.length > MAX_LINE_CHARS) {
    xml = `${xml.slice(0, MAX_LINE_CHARS)}…[cut, ${xml.length} chars]`;
  }
  return `${JSON.stringify({ ts: now, tag: node.tag, xml })}\n`;
}

export class RawStanzaLog {
  private writer: fs.WriteStream | null = null;
  private bytes = 0;
  private readonly rotation = rotationLimitsFromEnv();

  constructor(private readonly filePath: string) {}

  /** Starts listening on the socket's websocket; call once per socket. */
  attach(ws: { on: (event: string, fn: (frame: unknown) => void) => void }) {
    this.open();
    ws.on("frame", (frame: unknown) => {
      if (!frame || frame instanceof Uint8Array) return;
      try {
        const line = formatStanzaLine(frame as BinaryNode);
        if (line) this.write(line);
      } catch (err) {
        log.warn({ err }, "Failed to record raw WhatsApp packet");
      }
    });
  }

  close(): void {
    try {
      this.writer?.end();
    } catch {
      // ignore
    }
    this.writer = null;
  }

  private open(): void {
    this.writer = fs.createWriteStream(this.filePath, { flags: "a" });
    this.writer.on("error", (err) =>
      log.warn({ err }, "Raw WhatsApp packet log write failed"),
    );
    try {
      this.bytes = fs.statSync(this.filePath).size;
    } catch {
      this.bytes = 0;
    }
  }

  private write(line: string): void {
    if (!this.writer) return;
    this.writer.write(line);
    this.bytes += Buffer.byteLength(line);
    if (this.bytes > this.rotation.maxBytes) {
      const previous = this.writer;
      rotateFile(this.filePath, this.rotation.maxFiles);
      this.open();
      previous.end();
    }
  }
}
