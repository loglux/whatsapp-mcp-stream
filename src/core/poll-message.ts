import { normalizeMessageContent, type proto } from "baileys";

export function getPollCreation(message?: proto.IMessage | null) {
  const content = normalizeMessageContent(message);
  const poll =
    content?.pollCreationMessage ??
    content?.pollCreationMessageV2 ??
    content?.pollCreationMessageV3 ??
    content?.pollCreationMessageV5 ??
    content?.pollCreationMessageV6;
  return poll?.name && poll.options?.length ? poll : null;
}
