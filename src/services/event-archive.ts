import type { WAMessage, WAMessageKey } from "baileys";
import { normalizeMessageContent } from "baileys";
import type { StoreService } from "../providers/store/store-service.js";
import type { ContactPresenter } from "./contact-presenter.js";
import { JidResolver } from "./jid-resolver.js";
import { MessageIndexStore } from "./message-index-store.js";

type OwnAccount = { id: string | null; lid?: string; name?: string };

/** WhatsApp EventResponseType values. */
export const EVENT_RESPONSE = { GOING: 1, NOT_GOING: 2, MAYBE: 3 } as const;
const RESPONSE_NAMES: Record<number, "going" | "not_going" | "maybe"> = {
  1: "going",
  2: "not_going",
  3: "maybe",
};

function num(value: unknown): number {
  const n =
    typeof value === "object" && value && "toNumber" in value
      ? (value as { toNumber: () => number }).toNumber()
      : Number(value);
  return Number.isFinite(n) ? n : 0;
}

/** Render a WhatsApp event location as one line. */
export function formatLocation(location: any): string | null {
  if (!location) return null;
  const parts = [location.name, location.address].filter(
    (p: unknown): p is string => typeof p === "string" && p.trim() !== "",
  );
  if (parts.length) return [...new Set(parts)].join(", ");
  const lat = num(location.degreesLatitude);
  const lon = num(location.degreesLongitude);
  return lat || lon ? `${lat},${lon}` : null;
}

/**
 * Stores WhatsApp events (eventMessage) and the responses to them, which
 * Baileys decrypts and emits as messages.update with `eventResponses`.
 * Each responder's latest answer wins.
 */
export class EventArchive {
  constructor(
    private readonly store: StoreService | null,
    private readonly jids: JidResolver,
    private readonly contacts: ContactPresenter,
    private readonly getOwnAccount: () => OwnAccount,
  ) {}

  ingestMessage(message: WAMessage): void {
    const event = normalizeMessageContent(message?.message)?.eventMessage;
    const key = message?.key;
    if (!event?.name || !key?.id || !this.store) return;
    const chat = this.chatOf(key);
    if (!chat) return;
    const messageId = MessageIndexStore.serializeKeyId(key);
    if (!this.store.getMessageById(messageId)) return;
    this.store.upsertEvent({
      chat_jid: chat,
      event_id: key.id,
      message_id: messageId,
      name: event.name,
      description: event.description || null,
      start_time: num(event.startTime) || null,
      end_time: num(event.endTime) || null,
      location: formatLocation(event.location),
      extra_guests_allowed: Number(Boolean(event.extraGuestsAllowed)),
      is_canceled: Number(Boolean(event.isCanceled)),
    });
  }

  ingestResponses(key: WAMessageKey, responses?: any[] | null): void {
    const chat = this.chatOf(key);
    if (!chat || !key?.id || !this.store || !responses?.length) return;
    for (const entry of responses) {
      const responseKey: WAMessageKey | undefined =
        entry?.eventResponseMessageKey;
      const response = entry?.response;
      const type = num(response?.response);
      if (!responseKey?.id || !RESPONSE_NAMES[type]) continue;
      this.jids.storeLidMappingFromKey(responseKey);
      const author = JidResolver.normalizeJid(
        (responseKey.fromMe
          ? this.getOwnAccount().id
          : responseKey.participant ||
            responseKey.participantAlt ||
            responseKey.remoteJid) ?? "",
      );
      if (!JidResolver.isPnJid(author) && !JidResolver.isLidJid(author))
        continue;
      this.store.upsertEventResponse({
        chat_jid: chat,
        event_id: key.id,
        responder_jid: author,
        response_id: responseKey.id,
        timestamp_ms:
          num(response?.timestampMs) || num(entry?.senderTimestampMs),
        response: type,
        extra_guests: Math.max(0, num(response?.extraGuestCount)),
      });
    }
  }

  getResponses(chatId: string, messageId: string) {
    if (!this.store?.isReady())
      throw new Error("WhatsApp archive is unavailable.");
    const scope = this.jids.getRelatedJids(chatId);
    const sep = messageId.lastIndexOf(":");
    if (
      sep !== -1 &&
      !scope.includes(JidResolver.normalizeJid(messageId.slice(0, sep)))
    )
      return null;
    const event = this.store.readEvent(scope, messageId.slice(sep + 1));
    if (!event) return null;
    const account = this.getOwnAccount();
    const ownIds = [account.id, account.lid]
      .filter((id): id is string => Boolean(id))
      .map((id) => this.jids.resolveCanonicalChatId(id));
    const groups = {
      going: [] as Array<{
        id: string;
        name: string | null;
        extraGuests: number;
        organizer?: true;
      }>,
      not_going: [] as Array<{ id: string; name: string | null }>,
      maybe: [] as Array<{ id: string; name: string | null }>,
    };
    const seen = new Set<string>();
    // Newest first, so the latest answer wins across LID/PN aliases.
    for (const row of event.responses) {
      const id = this.jids.resolveCanonicalChatId(row.responder_jid);
      if (seen.has(id)) continue;
      seen.add(id);
      const contact = this.contacts.getContactSummary(id);
      const name =
        contact?.name ||
        contact?.pushname ||
        (ownIds.includes(id) ? account.name || null : null);
      const kind = RESPONSE_NAMES[row.response];
      if (kind === "going") {
        groups.going.push({ id, name, extraGuests: row.extra_guests });
      } else if (kind) {
        groups[kind].push({ id, name });
      }
    }
    // WhatsApp counts the organizer as going without a response message,
    // until they answer otherwise.
    const stored = this.store.getMessageById(event.message_id);
    const organizerJid = stored?.from_me ? account.id : stored?.from;
    if (organizerJid) {
      const id = this.jids.resolveCanonicalChatId(organizerJid);
      if (!seen.has(id)) {
        const contact = this.contacts.getContactSummary(id);
        groups.going.unshift({
          id,
          name:
            contact?.name ||
            contact?.pushname ||
            (stored?.from_me ? account.name || null : null),
          extraGuests: 0,
          organizer: true,
        });
      }
    }
    const iso = (s: number | null) =>
      s ? new Date(s * 1000).toISOString() : null;
    return {
      chat_id: this.jids.resolveCanonicalChatId(chatId),
      message_id: event.message_id,
      name: event.name,
      description: event.description,
      start: iso(event.start_time),
      end: iso(event.end_time),
      location: event.location,
      canceled: Boolean(event.is_canceled),
      extraGuestsAllowed: Boolean(event.extra_guests_allowed),
      counts: {
        going: groups.going.length,
        extraGuests: groups.going.reduce((n, g) => n + g.extraGuests, 0),
        not_going: groups.not_going.length,
        maybe: groups.maybe.length,
      },
      responses: groups,
      coverage: "observed_responses_only",
    };
  }

  private chatOf(key: WAMessageKey): string {
    const jid = JidResolver.normalizeJid(
      key.remoteJid || key.remoteJidAlt || "",
    );
    return JidResolver.isPnJid(jid) ||
      JidResolver.isLidJid(jid) ||
      jid.endsWith("@g.us")
      ? jid
      : "";
  }
}
