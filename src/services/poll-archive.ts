import { createHash } from "node:crypto";
import {
  decryptMessageAddon,
  makeAddonParentLookup,
  normalizeMessageContent,
  type proto,
  type WAMessage,
  type WAMessageKey,
  type WASocket,
} from "baileys";
import { getPollCreation } from "../core/poll-message.js";
import type { StoreService } from "../providers/store/store-service.js";
import type { ContactPresenter } from "./contact-presenter.js";
import { JidResolver } from "./jid-resolver.js";
import { MessageIndexStore } from "./message-index-store.js";
import { log } from "../utils/logger.js";

type PollOption = { name: string; hash: string };
type PollVoter = { id: string; name: string | null };
type OwnAccount = { id: string | null; lid?: string; name?: string };

function timestamp(value: unknown): number {
  const ms = Number(value);
  return Number.isSafeInteger(ms) && ms > 0 ? ms : 0;
}

function optionHashOf(optionName: string, optionHash?: string | null): string {
  return optionHash && /^[a-f0-9]{64}$/i.test(optionHash)
    ? optionHash.toLowerCase()
    : createHash("sha256").update(optionName).digest("hex");
}

// Baileys decodes add-option plaintext as a proto.Message; accept the option
// either wrapped in pollAddOptionMessage or at the top level.
export function extractAddedOption(
  message: unknown,
): { optionName: string; optionHash?: string | null } | null {
  const m = message as {
    pollAddOptionMessage?: {
      addOption?: {
        optionName?: string | null;
        optionHash?: string | null;
      } | null;
    } | null;
    addOption?: {
      optionName?: string | null;
      optionHash?: string | null;
    } | null;
  } | null;
  const option = m?.pollAddOptionMessage?.addOption ?? m?.addOption;
  return option?.optionName
    ? { optionName: option.optionName, optionHash: option.optionHash }
    : null;
}

function fold(value: string): string {
  return value.trim().normalize("NFC").toLowerCase();
}

export class PollArchive {
  constructor(
    private readonly store: StoreService | null,
    private readonly jids: JidResolver,
    private readonly contacts: ContactPresenter,
    private readonly getOwnAccount: () => OwnAccount,
  ) {}

  ingestMessage(message: WAMessage): void {
    if (!message?.key) return;
    const poll = getPollCreation(message.message);
    if (poll) {
      this.ingestDefinition(
        message.key,
        poll,
        timestamp(message.messageTimestamp) * 1000,
      );
    }
    this.ingestVotes(message.key, message.pollUpdates);
  }

  ingestDefinition(
    key: WAMessageKey,
    poll: proto.Message.IPollCreationMessage,
    revisionMs: number,
  ): void {
    const chat = this.chatOf(key);
    if (!chat || !key.id || !poll.name || !this.store) return;
    const messageId = MessageIndexStore.serializeKeyId(key);
    const message = this.store.getMessageById(messageId);
    if (!message || Boolean(message.from_me) !== Boolean(key.fromMe)) return;
    const options = new Map<string, PollOption>();
    for (const { optionName, optionHash } of poll.options ?? []) {
      if (!optionName) continue;
      const hash = optionHashOf(optionName, optionHash);
      options.set(hash, { name: optionName, hash });
    }
    if (!options.size) return;
    this.store.upsertPoll({
      chat_jid: chat,
      poll_id: key.id,
      message_id: messageId,
      question: poll.name,
      options_json: JSON.stringify([...options.values()]),
      anonymous: Number(poll.hideParticipantName === true),
      revision_ms: revisionMs,
      selectable_count: poll.selectableOptionsCount ?? 0,
      end_time_ms: timestamp(poll.endTime) || null,
    });
  }

  ingestVotes(key: WAMessageKey, updates?: proto.IPollUpdate[] | null): void {
    const chat = this.chatOf(key);
    if (!chat || !key.id || !this.store || !updates?.length) return;
    for (const {
      pollUpdateMessageKey,
      vote,
      senderTimestampMs,
      serverTimestampMs,
    } of updates) {
      const update: WAMessageKey | null | undefined = pollUpdateMessageKey;
      if (!update?.id || !vote) continue;
      const updateChat = this.chatOf(update);
      const relatedChats = this.jids.getRelatedJids(chat);
      if (updateChat && !relatedChats.includes(updateChat)) {
        const alternate = JidResolver.normalizeJid(update.remoteJidAlt || "");
        if (
          updateChat.endsWith("@g.us") ||
          alternate.endsWith("@g.us") ||
          !relatedChats.includes(alternate)
        )
          continue;
      }
      this.jids.storeLidMappingFromKey(update);
      // History sync can omit a vote's chat key when the vote is embedded
      // in its poll. Author information still has to identify a person.
      const author = JidResolver.normalizeJid(
        (update.fromMe
          ? this.getOwnAccount().id
          : update.participant || update.participantAlt || updateChat) ?? "",
      );
      if (!JidResolver.isPnJid(author) && !JidResolver.isLidJid(author))
        continue;
      const selected = vote.selectedOptions ?? [];
      if (selected.some((hash) => hash.byteLength !== 32)) continue;
      this.store.upsertPollVote({
        chat_jid: chat,
        poll_id: key.id,
        voter_jid: author,
        event_id: update.id,
        timestamp_ms:
          timestamp(senderTimestampMs) || timestamp(serverTimestampMs),
        selections_json: JSON.stringify([
          ...new Set(selected.map((hash) => Buffer.from(hash).toString("hex"))),
        ]),
      });
    }
  }

  async recoverBufferedVotes(
    messages: WAMessage[],
    socket: WASocket,
    getMessage: (key: WAMessageKey) => Promise<proto.IMessage | undefined>,
  ): Promise<void> {
    const me = socket.authState?.creds.me;
    if (!this.store || !me?.id) return;
    const getParent = makeAddonParentLookup(getMessage);
    for (const message of messages) {
      const encrypted = normalizeMessageContent(
        message.message,
      )?.pollUpdateMessage;
      if (!encrypted?.vote || !message.key?.id) continue;
      // Baileys 7.2 can coalesce multiple pollUpdates for the same parent.
      // Recover the missing events from the untouched individual upserts
      // using its public decryptor and the same authenticated session.
      const decoded = await decryptMessageAddon(message, {
        me,
        getParent,
        getStoredParent: (key) => socket.messageSecretStore.get(key),
        lidMapping: socket.signalRepository.lidMapping,
      });
      if (!decoded.ok || decoded.kind !== "pollVote") continue;
      this.ingestVotes(decoded.targetKey, [
        {
          vote: decoded.message,
          pollUpdateMessageKey: message.key,
          senderTimestampMs: encrypted.senderTimestampMs,
        },
      ]);
    }
  }

  ingestAddedOption(
    pollKey: WAMessageKey,
    option: { optionName: string; optionHash?: string | null },
    addedBy: string | null,
    addedAtMs: number,
  ): void {
    const chat = this.chatOf(pollKey);
    if (!chat || !pollKey.id || !this.store) return;
    this.store.addPollOption({
      chat_jid: chat,
      poll_id: pollKey.id,
      option_hash: optionHashOf(option.optionName, option.optionHash),
      option_name: option.optionName,
      added_by: addedBy,
      added_at_ms: addedAtMs,
    });
  }

  // Baileys decrypts "poll add option" addons but emits no event for them.
  async recoverAddedOptions(
    messages: WAMessage[],
    socket: WASocket,
    getMessage: (key: WAMessageKey) => Promise<proto.IMessage | undefined>,
  ): Promise<void> {
    const me = socket.authState?.creds.me;
    if (!this.store || !me?.id) return;
    const getParent = makeAddonParentLookup(getMessage);
    for (const message of messages) {
      const secret = normalizeMessageContent(
        message.message,
      )?.secretEncryptedMessage;
      if (!secret || !message.key?.id) continue;
      const decoded = await decryptMessageAddon(message, {
        me,
        getParent,
        getStoredParent: (key) => socket.messageSecretStore.get(key),
        lidMapping: socket.signalRepository.lidMapping,
      });
      if (!decoded.ok || decoded.kind !== "pollAddOption") continue;
      const option = extractAddedOption(decoded.message);
      log.info(
        {
          pollId: decoded.targetKey?.id,
          decodedKeys: Object.keys(decoded.message ?? {}),
          optionFound: Boolean(option),
        },
        "Poll option added",
      );
      if (!option) continue;
      const author = JidResolver.normalizeJid(
        message.key.participant ||
          message.key.participantAlt ||
          message.key.remoteJid ||
          "",
      );
      this.ingestAddedOption(
        decoded.targetKey,
        option,
        author || null,
        timestamp(Number(message.messageTimestamp) * 1000) || Date.now(),
      );
    }
  }

  getResults(chatId: string, messageId: string, voter?: string) {
    if (!this.store?.isReady())
      throw new Error("WhatsApp archive is unavailable.");
    const scope = this.jids.getRelatedJids(chatId);
    const separator = messageId.lastIndexOf(":");
    const messageChat = messageId.slice(0, separator);
    if (
      separator !== -1 &&
      !scope.includes(JidResolver.normalizeJid(messageChat))
    )
      return null;
    const poll = this.store.readPoll(scope, messageId.slice(separator + 1));
    if (!poll) return null;
    const options = (JSON.parse(poll.options_json) as PollOption[]).map(
      ({ name, hash }) => ({
        name,
        hash,
        added: false,
        voters: [] as PollVoter[],
      }),
    );
    const known = new Set(options.map((option) => option.hash));
    for (const added of poll.addedOptions ?? []) {
      if (known.has(added.option_hash)) continue;
      known.add(added.option_hash);
      options.push({
        name: added.option_name,
        hash: added.option_hash,
        added: true,
        voters: [],
      });
    }
    const optionsByHash = new Map(
      options.map((option) => [option.hash, option]),
    );
    const seen = new Set<string>();
    const matches = [];
    const account = poll.anonymous ? null : this.getOwnAccount();
    const ownName = account?.name?.trim();
    const ownIds = [account?.id, account?.lid]
      .filter((id): id is string => Boolean(id))
      .map((id) => this.jids.resolveCanonicalChatId(id));
    let distinctVoters = 0;
    let unmatchedSelections = 0;
    // The apps enforce selectableOptionsCount; a modified client could still
    // send more selections, so such votes are reported but not counted.
    const maxAnswers = Number(poll.selectable_count) || 0;
    // Apps stop voting at endTime; a later vote (e.g. from a modified
    // client) is reported but not counted.
    const endTimeMs = Number(poll.end_time_ms) || 0;
    let rejectedVotes = 0;
    // Both JID forms can have been stored before a mapping was known.
    // Rows are newest first so the latest selection wins across aliases.
    for (const row of poll.votes) {
      const id = this.jids.resolveCanonicalChatId(row.voter_jid);
      if (seen.has(id)) continue;
      seen.add(id);
      const selected = JSON.parse(row.selections_json) as string[];
      const afterEnd = endTimeMs > 0 && Number(row.timestamp_ms) > endTimeMs;
      const overLimit =
        afterEnd || (maxAnswers > 0 && selected.length > maxAnswers);
      if (overLimit) rejectedVotes++;
      else if (selected.length) distinctVoters++;
      const contact = poll.anonymous
        ? null
        : this.contacts.getContactSummary(id);
      const ownDisplayName = ownIds.includes(id) ? ownName : undefined;
      const name = contact?.name || contact?.pushname || ownDisplayName || null;
      const entry = { id, name };
      const choices = [];
      for (const hash of selected) {
        const option = optionsByHash.get(hash);
        if (option) {
          if (!overLimit) option.voters.push(entry);
          choices.push(option.name);
        } else if (!overLimit) {
          unmatchedSelections++;
        }
      }
      if (
        voter &&
        !poll.anonymous &&
        [
          ...this.jids.getRelatedJids(id),
          row.voter_jid,
          contact?.name,
          contact?.pushname,
          ownDisplayName,
        ].some((candidate) => candidate && fold(candidate) === fold(voter))
      )
        matches.push({
          ...entry,
          status: afterEnd
            ? "after_end"
            : overLimit
              ? "over_limit"
              : selected.length
                ? "observed"
                : "withdrawn",
          selections: choices,
          unmatchedSelections: selected.length - choices.length,
        });
    }
    return {
      chat_id: this.jids.resolveCanonicalChatId(chatId),
      message_id: poll.message_id,
      question: poll.question,
      anonymous: poll.anonymous,
      options: options.map(({ name, added, voters }) => ({
        name,
        ...(added ? { added: true } : {}),
        count: voters.length,
        ...(poll.anonymous ? {} : { voters }),
      })),
      maxAnswers: maxAnswers > 0 ? maxAnswers : null,
      endsAt: endTimeMs ? new Date(endTimeMs).toISOString() : null,
      closed: endTimeMs > 0 && Date.now() >= endTimeMs,
      distinctVoters,
      unmatchedSelections,
      rejectedVotes,
      coverage: "observed_votes_only",
      completeHistoryVerified: false,
      ...(voter
        ? {
            voter: poll.anonymous
              ? { status: "anonymous" }
              : {
                  status:
                    matches.length === 1
                      ? "matched"
                      : matches.length
                        ? "ambiguous"
                        : "no_observed_vote",
                  matches,
                },
          }
        : {}),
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
