import type { proto } from "baileys";

export interface ExtendedPollSpec {
  question: string;
  options: string[];
  allowMultipleAnswers: boolean;
  anonymous?: boolean;
  allowAddOption?: boolean;
}

/**
 * Builds a poll with settings Baileys' `sendMessage({ poll })` cannot express.
 * WhatsApp sends polls with hidden voter names (and end times / added options)
 * as `pollCreationMessageV6`; the message secret encrypts the votes and must
 * travel in `messageContextInfo`, as Baileys does for regular polls.
 */
export function buildExtendedPollMessage(
  spec: ExtendedPollSpec,
  messageSecret: Uint8Array,
): proto.IMessage {
  return {
    messageContextInfo: { messageSecret },
    pollCreationMessageV6: {
      name: spec.question,
      options: spec.options.map((optionName) => ({ optionName })),
      // 0 lets voters pick any number of options, 1 only one (same as Baileys).
      selectableOptionsCount: spec.allowMultipleAnswers ? 0 : 1,
      ...(spec.anonymous ? { hideParticipantName: true } : {}),
      ...(spec.allowAddOption ? { allowAddOption: true } : {}),
    },
  };
}

export function needsExtendedPoll(spec: ExtendedPollSpec): boolean {
  return Boolean(spec.anonymous || spec.allowAddOption);
}
