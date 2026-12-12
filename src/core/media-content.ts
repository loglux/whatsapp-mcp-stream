import { normalizeMessageContent, proto } from "baileys";

export type MediaKind = "image" | "video" | "audio" | "document" | "sticker";

export interface MediaContent {
  kind: MediaKind;
  content: any;
}

const FIELDS: Array<[keyof proto.IMessage, MediaKind]> = [
  ["imageMessage", "image"],
  ["videoMessage", "video"],
  ["audioMessage", "audio"],
  ["documentMessage", "document"],
  ["stickerMessage", "sticker"],
];

/** The downloadable part of a message, also inside disappearing and captioned wrappers. */
export function findMedia(message: any): MediaContent | null {
  const inner: any = normalizeMessageContent(message);
  for (const [field, kind] of FIELDS) {
    if (inner?.[field]) return { kind, content: inner[field] };
  }
  return null;
}

function isViewOnce(message: any, media: MediaContent): boolean {
  const wrapper = message?.ephemeralMessage?.message ?? message;
  return Boolean(
    media.content.viewOnce ||
      wrapper?.viewOnceMessage ||
      wrapper?.viewOnceMessageV2 ||
      wrapper?.viewOnceMessageV2Extension,
  );
}

/**
 * What has to be kept to download the file later, or null: WhatsApp's own
 * message record, cut down to the key and the media part. View-once media is
 * meant to disappear, so nothing is kept for it.
 */
export function encodeMediaSource(message: any): Uint8Array | null {
  const media = findMedia(message?.message);
  if (!media || !message?.key?.id || isViewOnce(message.message, media)) {
    return null;
  }
  const field = `${media.kind}Message`;
  return proto.WebMessageInfo.encode({
    key: message.key,
    message: { [field]: media.content },
  }).finish();
}

export function decodeMediaSource(bytes: Uint8Array): proto.IWebMessageInfo {
  return proto.WebMessageInfo.decode(bytes);
}
