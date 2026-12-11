import { describe, expect, it } from "vitest";
import { proto } from "baileys";
import {
  buildExtendedPollMessage,
  needsExtendedPoll,
  selectableCount,
} from "../../src/core/poll-builder.js";
import { getPollCreation } from "../../src/core/poll-message.js";
import { extractAddedOption } from "../../src/services/poll-archive.js";

const secret = new Uint8Array(32).fill(7);
const base = {
  question: "Where do we meet?",
  options: ["Cinema", "Pub"],
  allowMultipleAnswers: false,
};

describe("buildExtendedPollMessage", () => {
  it("builds an anonymous pollCreationMessageV6 with the message secret", () => {
    const message = buildExtendedPollMessage(
      { ...base, anonymous: true },
      secret,
    );
    expect(message.messageContextInfo?.messageSecret).toBe(secret);
    expect(message.pollCreationMessageV6).toEqual({
      name: "Where do we meet?",
      options: [{ optionName: "Cinema" }, { optionName: "Pub" }],
      selectableOptionsCount: 1,
      hideParticipantName: true,
    });
  });

  it("maps multiple answers to selectableOptionsCount 0", () => {
    const message = buildExtendedPollMessage(
      { ...base, allowMultipleAnswers: true, anonymous: true },
      secret,
    );
    expect(message.pollCreationMessageV6?.selectableOptionsCount).toBe(0);
  });

  it("survives a protobuf round trip and is recognised as a poll", () => {
    const message = buildExtendedPollMessage(
      { ...base, anonymous: true },
      secret,
    );
    const decoded = proto.Message.decode(
      proto.Message.encode(message).finish(),
    );
    expect(decoded.pollCreationMessageV6?.hideParticipantName).toBe(true);
    expect(Array.from(decoded.messageContextInfo!.messageSecret!)).toEqual(
      Array.from(secret),
    );
    const poll = getPollCreation(decoded);
    expect(poll?.name).toBe("Where do we meet?");
    expect(poll?.options?.map((o) => o.optionName)).toEqual(["Cinema", "Pub"]);
  });
});

describe("maxAnswers", () => {
  it("maps max answers to selectableOptionsCount", () => {
    expect(selectableCount({ ...base, allowMultipleAnswers: true })).toBe(0);
    expect(selectableCount({ ...base, allowMultipleAnswers: false })).toBe(1);
    expect(
      selectableCount({ ...base, allowMultipleAnswers: true, maxAnswers: 2 }),
    ).toBe(2);
    expect(
      buildExtendedPollMessage(
        { ...base, maxAnswers: 2, anonymous: true },
        secret,
      ).pollCreationMessageV6?.selectableOptionsCount,
    ).toBe(2);
  });
});

describe("allowAddOption", () => {
  it("sets allowAddOption and needs the extended poll path", () => {
    const spec = { ...base, allowAddOption: true };
    expect(
      buildExtendedPollMessage(spec, secret).pollCreationMessageV6,
    ).toMatchObject({ allowAddOption: true });
    expect(
      buildExtendedPollMessage(spec, secret).pollCreationMessageV6,
    ).not.toHaveProperty("hideParticipantName");
    expect(needsExtendedPoll(spec)).toBe(true);
  });
});

describe("extractAddedOption", () => {
  it("reads the option wrapped in pollAddOptionMessage or at the top level", () => {
    expect(
      extractAddedOption({
        pollAddOptionMessage: { addOption: { optionName: "Bowling" } },
      }),
    ).toEqual({ optionName: "Bowling", optionHash: undefined });
    expect(
      extractAddedOption({
        addOption: { optionName: "Bowling", optionHash: "ab" },
      }),
    ).toEqual({ optionName: "Bowling", optionHash: "ab" });
    expect(extractAddedOption({ conversation: "hi" })).toBeNull();
    expect(extractAddedOption(null)).toBeNull();
  });
});

describe("needsExtendedPoll", () => {
  it("is only needed for settings sendMessage cannot express", () => {
    expect(needsExtendedPoll(base)).toBe(false);
    expect(needsExtendedPoll({ ...base, anonymous: false })).toBe(false);
    expect(needsExtendedPoll({ ...base, anonymous: true })).toBe(true);
  });
});

describe("poll end time", () => {
  it("sends endTime in milliseconds, as the WhatsApp apps read it", () => {
    const endsAt = new Date("2026-12-11T14:40:00Z");
    const message = buildExtendedPollMessage(
      { ...base, endsAt },
      new Uint8Array(32),
    );
    expect(Number(message.pollCreationMessageV6?.endTime)).toBe(
      endsAt.getTime(),
    );
    expect(needsExtendedPoll({ ...base, endsAt })).toBe(true);
  });
});
