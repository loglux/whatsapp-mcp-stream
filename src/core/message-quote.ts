import { getContentType, normalizeMessageContent } from "baileys";
import { extractText } from "./mappers.js";

export interface MessageQuote {
  quotedId: string;
  author: string;
  text: string;
}

const LABELS: Record<string, string> = {
  imageMessage: "📷 Photo",
  videoMessage: "🎬 Video",
  audioMessage: "🎵 Audio",
  documentMessage: "📄 Document",
  stickerMessage: "🎭 Sticker",
  locationMessage: "📍 Location",
  contactMessage: "👤 Contact",
};

const MAX_LENGTH = 300;

/** What a reply quotes, as the sender's app embedded it, or null. */
export function extractQuote(message: any): MessageQuote | null {
  const inner: any = normalizeMessageContent(message);
  const type = inner && getContentType(inner);
  const context = type ? inner[type]?.contextInfo : null;
  if (!context?.stanzaId || !context.quotedMessage) return null;
  const quoted: any = normalizeMessageContent(context.quotedMessage) || {};
  const quotedType = getContentType(quoted) || "";
  const text =
    extractText(quoted) ||
    quoted.pollCreationMessage?.name ||
    quoted.pollCreationMessageV3?.name ||
    quoted.eventMessage?.name ||
    LABELS[quotedType] ||
    "Message";
  return {
    quotedId: context.stanzaId,
    author: context.participant || "",
    text: text.slice(0, MAX_LENGTH),
  };
}
