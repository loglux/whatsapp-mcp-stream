import type { proto } from "baileys";

export interface ExtendedPollSpec {
  question: string;
  options: string[];
  allowMultipleAnswers: boolean;
  /** At most N selections; overrides allowMultipleAnswers when set. */
  maxAnswers?: number;
  anonymous?: boolean;
  allowAddOption?: boolean;
  /** When the poll closes. WhatsApp expects milliseconds in endTime. */
  endsAt?: Date;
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
      selectableOptionsCount: selectableCount(spec),
      ...(spec.anonymous ? { hideParticipantName: true } : {}),
      ...(spec.allowAddOption ? { allowAddOption: true } : {}),
      ...(spec.endsAt ? { endTime: spec.endsAt.getTime() } : {}),
    },
  };
}

// WhatsApp's selectableOptionsCount: 0 = any number, N = at most N.
export function selectableCount(spec: ExtendedPollSpec): number {
  if (spec.maxAnswers) return spec.maxAnswers;
  return spec.allowMultipleAnswers ? 0 : 1;
}

export function needsExtendedPoll(spec: ExtendedPollSpec): boolean {
  return Boolean(spec.anonymous || spec.allowAddOption || spec.endsAt);
}
